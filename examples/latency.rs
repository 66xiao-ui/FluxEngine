//! Closed-loop result latency benchmark (no polling). Run on desired disk working directory.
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
fn summary(v: &mut [f64]) -> Value {
    json!({"samples":v.len(),"p50":pct(v,0.5),"p95":pct(v,0.95),"p99":pct(v,0.99)})
}
async fn request(
    sock: &mut Option<BufReader<TcpStream>>,
    addr: std::net::SocketAddr,
    token: &str,
    method: &str,
    path: &str,
    body: &[u8],
) -> Value {
    if sock.is_none() {
        let s = TcpStream::connect(addr).await.unwrap();
        s.set_nodelay(true).unwrap();
        *sock = Some(BufReader::new(s));
    }
    let s = sock.as_mut().unwrap();
    let head = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
        body.len()
    );
    s.get_mut().write_all(head.as_bytes()).await.unwrap();
    s.get_mut().write_all(body).await.unwrap();
    let mut line = String::new();
    s.read_line(&mut line).await.unwrap();
    assert!(
        line.starts_with("HTTP/1.1 200") || line.starts_with("HTTP/1.1 202"),
        "{line}"
    );
    let mut len = None;
    let mut close = false;
    loop {
        line.clear();
        s.read_line(&mut line).await.unwrap();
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
    let mut b = vec![0; len.unwrap()];
    s.read_exact(&mut b).await.unwrap();
    let data = serde_json::from_slice(&b).unwrap();
    if close {
        *sock = None;
    }
    data
}
fn main() {
    let a: Vec<String> = std::env::args().collect();
    let mode = a[1].as_str();
    let total: usize = a[2].parse().unwrap();
    let concurrency: usize = a[3].parse().unwrap();
    assert!((1..=20000).contains(&total) && (1..=128).contains(&concurrency));
    assert!(matches!(
        mode,
        "embed-memory"
            | "embed-durable"
            | "http-run-memory"
            | "http-run-durable"
            | "http-wait-memory"
            | "http-wait-durable"
    ));
    let durable = mode.ends_with("durable");
    let http = mode.starts_with("http");
    let path = durable.then(|| {
        PathBuf::from("target/bench-data").join(format!(
            "latency-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    });
    let e = Engine::start(
        Config {
            data_dir: path,
            max_records: total + 256,
            max_active: total + 128,
            cpu_workers: 8,
            io_workers: 2,
            max_payload_bytes: 1024,
            max_result_bytes: 1024,
            ..Config::default()
        },
        builtin::registry(),
    )
    .unwrap();
    let c = e.client();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let report=rt.block_on(async{
        let stop=Arc::new(AtomicBool::new(false));let token="latency-local-synthetic-only-token";
        let (addr,server)=if http{let l=tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();let addr=l.local_addr().unwrap();(Some(addr),Some(tokio::spawn(serve(l,c.clone(),HttpConfig::new(token).unwrap(),stop.clone()))))}else{(None,None)};
        let start=Instant::now();let mut hs=vec![];
        for w in 0..concurrency{
            let c=c.clone();let run=mode.starts_with("http-run");
            hs.push(tokio::spawn(async move{
                let mut acks=vec![];let mut completed=vec![];let mut internal=vec![];let mut socket=None;
                for i in total*w/concurrency..total*(w+1)/concurrency{
                    let before=Instant::now();let job;
                    if let Some(addr)=addr{
                        let bytes=serde_json::to_vec(&spec(i)).unwrap();
                        if run{
                            let v=request(&mut socket,addr,token,"POST","/v1/jobs/run",&bytes).await;job=serde_json::from_value::<Job>(v["job"].clone()).unwrap_or_else(|_|panic!("run nonterminal: {v}"));
                        }else{
                            let v=request(&mut socket,addr,token,"POST","/v1/jobs",&bytes).await;acks.push(before.elapsed().as_secs_f64()*1000.0);
                            let id=v["id"].as_u64().unwrap();let v=request(&mut socket,addr,token,"GET",&format!("/v1/jobs/{id}/wait"),&[]).await;job=serde_json::from_value::<Job>(v).unwrap();
                        }
                    }else{
                        let receipt=c.submit(spec(i)).await.unwrap();acks.push(before.elapsed().as_secs_f64()*1000.0);
                        job=c.wait(receipt.id,Duration::from_secs(10)).await.unwrap().unwrap();
                    }
                    completed.push(before.elapsed().as_secs_f64()*1000.0);internal.push(job.updated_ms.saturating_sub(job.submitted_ms) as f64);
                    assert_eq!(job.status,Status::Succeeded);
                }(acks,completed,internal)
            }));
        }
        let mut acks=vec![];let mut done=vec![];let mut internal=vec![];
        for h in hs{let (a,b,c)=h.await.unwrap();acks.extend(a);done.extend(b);internal.extend(c);}
        let elapsed=start.elapsed();let m=c.metrics().await.unwrap();assert_eq!(m.completed,total as u64);assert_eq!(m.failed,0);
        stop.store(true,Ordering::Relaxed);if let Some(h)=server{h.await.unwrap().unwrap();}
        json!({"mode":mode,"jobs":total,"concurrency":concurrency,"seconds":elapsed.as_secs_f64(),"jobs_per_sec":total as f64/elapsed.as_secs_f64(),"ack_ms":summary(&mut acks),"client_result_ms":summary(&mut done),"server_terminal_ms_wallclock":summary(&mut internal),"wal_commits":m.wal_commits,"failures":m.failed})
    });
    e.shutdown().unwrap();
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
