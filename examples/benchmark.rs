//! Local-only synthetic benchmark. Includes submission, processing, and terminal persistence.
use flux_engine::{
    builtin,
    http::{HttpConfig, serve},
    *,
};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
};
fn spec(i: usize) -> JobSpec {
    JobSpec {
        kind: "stats".into(),
        payload: json!([i as i64, 2, 3, 4, 5, 6, 7, 8]),
        shard_key: format!("key-{}", i % 2048),
        idempotency_key: None,
        max_attempts: 1,
    }
}
fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    if v.is_empty() {
        return 0.0;
    }
    v[((v.len() as f64 * p).ceil() as usize)
        .saturating_sub(1)
        .min(v.len() - 1)]
}
struct Stats {
    ack: Vec<f64>,
    ids: Vec<u64>,
    requests: u64,
}
async fn direct(client: Client, total: usize, batch: usize, producers: usize) -> Stats {
    let mut handles = vec![];
    for worker in 0..producers {
        let c = client.clone();
        handles.push(tokio::spawn(async move {
            let mut st = Stats {
                ack: vec![],
                ids: vec![],
                requests: 0,
            };
            let start = total * worker / producers;
            let end = total * (worker + 1) / producers;
            for from in (start..end).step_by(batch) {
                let jobs = (from..(from + batch).min(end)).map(spec).collect();
                let before = Instant::now();
                let r = c.submit_many(jobs).await.expect("direct submission");
                st.ack.push(before.elapsed().as_secs_f64() * 1000.0);
                st.requests += 1;
                for item in r {
                    st.ids.push(item.expect("accepted").id);
                }
            }
            st
        }));
    }
    combine(handles).await
}
async fn combine(handles: Vec<tokio::task::JoinHandle<Stats>>) -> Stats {
    let mut st = Stats {
        ack: vec![],
        ids: vec![],
        requests: 0,
    };
    for h in handles {
        let a = h.await.unwrap();
        st.ack.extend(a.ack);
        st.ids.extend(a.ids);
        st.requests += a.requests;
    }
    st
}
async fn read_http(socket: &mut BufReader<TcpStream>) -> (Value, bool) {
    let mut line = String::new();
    socket.read_line(&mut line).await.unwrap();
    assert!(line.starts_with("HTTP/1.1 202"), "{line}");
    let mut len = None;
    let mut close = false;
    loop {
        line.clear();
        socket.read_line(&mut line).await.unwrap();
        assert!(!line.is_empty());
        if line == "\r\n" {
            break;
        }
        if let Some(v) = line.strip_prefix("Content-Length: ") {
            len = Some(v.trim().parse::<usize>().unwrap());
        }
        if line.eq_ignore_ascii_case("Connection: close\r\n") {
            close = true;
        }
    }
    let mut body = vec![0; len.unwrap()];
    socket.read_exact(&mut body).await.unwrap();
    (serde_json::from_slice(&body).unwrap(), close)
}
async fn http_load(
    addr: std::net::SocketAddr,
    token: String,
    total: usize,
    batch: usize,
    producers: usize,
) -> Stats {
    let mut handles = vec![];
    for worker in 0..producers {
        let token = token.clone();
        handles.push(tokio::spawn(async move{
            let mut st=Stats{ack:vec![],ids:vec![],requests:0};let start=total*worker/producers;let end=total*(worker+1)/producers;
            let mut socket:Option<BufReader<TcpStream>>=None;
            for from in (start..end).step_by(batch){
                let jobs:Vec<_>=(from..(from+batch).min(end)).map(spec).collect();
                let is_batch=batch>1;
                let payload=if is_batch{serde_json::to_vec(&jobs).unwrap()}else{serde_json::to_vec(&jobs[0]).unwrap()};
                let path=if is_batch{"/v1/jobs/batch"}else{"/v1/jobs"};
                let before=Instant::now();
                if socket.is_none(){let s=TcpStream::connect(addr).await.unwrap();s.set_nodelay(true).unwrap();socket=Some(BufReader::new(s));}
                let s=socket.as_mut().unwrap();
                let header=format!("POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",payload.len());
                s.get_mut().write_all(header.as_bytes()).await.unwrap();s.get_mut().write_all(&payload).await.unwrap();
                let (v,close)=read_http(s).await;
                st.ack.push(before.elapsed().as_secs_f64()*1000.0);st.requests+=1;
                if is_batch{for item in v.as_array().unwrap(){st.ids.push(item["Ok"]["id"].as_u64().unwrap_or_else(||panic!("item rejected: {item}")));}}
                else{st.ids.push(v["id"].as_u64().unwrap());}
                if close{socket=None;}
            }st
        }));
    }
    combine(handles).await
}
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let mode = args.get(1).map(String::as_str).unwrap_or("memory");
    let total = args
        .get(2)
        .map(|v| v.parse().unwrap())
        .unwrap_or(20000usize);
    let batch = args.get(3).map(|v| v.parse().unwrap()).unwrap_or(64usize);
    let producers = args.get(4).map(|v| v.parse().unwrap()).unwrap_or(8usize);
    let workers = args.get(5).map(|v| v.parse().unwrap()).unwrap_or(8usize);
    assert!(
        (1..=200000).contains(&total)
            && (1..=128).contains(&batch)
            && (1..=64).contains(&producers)
    );
    let is_http = mode.starts_with("http");
    let durable = mode.ends_with("durable");
    assert!(matches!(
        mode,
        "memory" | "durable" | "http-memory" | "http-durable"
    ));
    let path = if durable {
        Some(PathBuf::from("target/bench-data").join(format!(
                "{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            )))
    } else {
        None
    };
    let cfg = Config {
        data_dir: path.clone(),
        max_active: total.max(128),
        max_records: total.max(128) + 128,
        max_payload_bytes: 1024,
        max_result_bytes: 1024,
        cpu_workers: workers,
        io_workers: 2,
        command_capacity: 256,
        ..Config::default()
    };
    let engine = Engine::start(cfg, builtin::registry()).unwrap();
    let c = engine.client();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let report=rt.block_on(async{
        let stop=Arc::new(AtomicBool::new(false));let token="benchmark-local-only-synthetic-token";
        let listener=if is_http{Some(tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap())}else{None};
        let (addr,handle)=match listener{Some(l)=>{let addr=l.local_addr().unwrap();let h=tokio::spawn(serve(l,c.clone(),HttpConfig::new(token).unwrap(),stop.clone()));(Some(addr),Some(h))},None=>(None,None)};
        let start=Instant::now();
        let mut s=if let Some(addr)=addr{http_load(addr,token.into(),total,batch,producers).await}else{direct(c.clone(),total,batch,producers).await};
        let admitted=start.elapsed();
        let m=loop{
            match c.metrics().await{
                Ok(m) if m.active==0=>break m,
                Ok(_)=>{},Err(e) if e.code==ErrorCode::Overloaded=>{},Err(e)=>panic!("{e}"),
            }
            assert!(start.elapsed()<Duration::from_secs(180),"benchmark timeout");
            tokio::time::sleep(Duration::from_millis(2)).await;
        };
        let done=start.elapsed();assert_eq!(m.completed,total as u64);assert_eq!(m.failed,0);assert_eq!(s.ids.len(),total);
        // Uniform ID sample, retrieved after timed interval, so polling isn't counted as processing.
        s.ids.sort_unstable();let mut e2e=vec![];
        for id in s.ids.iter().step_by((total/512).max(1)){
            let j=c.job(*id).await.unwrap();assert_eq!(j.status,Status::Succeeded);
            e2e.push(j.updated_ms.saturating_sub(j.submitted_ms) as f64);
        }
        stop.store(true,Ordering::Relaxed);if let Some(h)=handle{h.await.unwrap().unwrap();}
        json!({"mode":mode,"jobs":total,"batch":batch,"producers":producers,"cpu_workers":workers,"requests":s.requests,
            "accepted_seconds":admitted.as_secs_f64(),"completed_seconds":done.as_secs_f64(),
            "completed_jobs_per_sec":total as f64/done.as_secs_f64(),"admission_requests_per_sec":s.requests as f64/admitted.as_secs_f64(),
            "ack_p50_ms":pct(&mut s.ack,0.50),"ack_p95_ms":pct(&mut s.ack,0.95),"ack_p99_ms":pct(&mut s.ack,0.99),
            "job_latency_samples":e2e.len(),"sample_job_p50_ms":pct(&mut e2e,0.50),"sample_job_p95_ms":pct(&mut e2e,0.95),"sample_job_p99_ms":pct(&mut e2e,0.99),
            "failed":m.failed,"wal_commits":m.wal_commits,"wal_bytes":m.wal_bytes,"dispatch_batches":m.dispatch_batches,"max_dispatch_batch":m.max_dispatch_batch,
            "storage_path":path})
    });
    engine.shutdown().unwrap();
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
