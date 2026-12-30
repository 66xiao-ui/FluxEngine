#![recursion_limit = "256"]
//! Open-loop logical burst: all N jobs exist at t=0; bounded gateway pump, independent completion waits.
use flux_engine::{builtin, *};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[cfg(windows)]
mod os {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> isize;
        fn GetProcessTimes(
            process: isize,
            created: *mut u64,
            exited: *mut u64,
            kernel: *mut u64,
            user: *mut u64,
        ) -> i32;
        fn GetProcessIoCounters(process: isize, out: *mut [u64; 6]) -> i32;
        fn SetProcessAffinityMask(process: isize, mask: usize) -> i32;
        fn GetProcessAffinityMask(
            process: isize,
            process_mask: *mut usize,
            system_mask: *mut usize,
        ) -> i32;
    }
    #[repr(C)]
    #[derive(Default)]
    struct Counters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }
    #[link(name = "psapi")]
    unsafe extern "system" {
        fn GetProcessMemoryInfo(process: isize, counters: *mut Counters, size: u32) -> i32;
    }
    pub fn cpu_io() -> (f64, u64) {
        let (mut create, mut exit, mut kernel, mut user) = (0, 0, 0, 0);
        let mut counters = [0; 6];
        unsafe {
            let h = GetCurrentProcess();
            assert_ne!(
                GetProcessTimes(h, &mut create, &mut exit, &mut kernel, &mut user),
                0
            );
            assert_ne!(GetProcessIoCounters(h, &mut counters), 0);
        }
        ((kernel + user) as f64 / 10_000_000.0, counters[4])
    }
    pub fn affinity(mask: usize) -> usize {
        let mut actual = 0usize;
        let mut system = 0usize;
        unsafe {
            let p = GetCurrentProcess();
            assert_ne!(SetProcessAffinityMask(p, mask), 0);
            assert_ne!(GetProcessAffinityMask(p, &mut actual, &mut system), 0);
        }
        assert_eq!(actual, mask);
        actual
    }
    pub fn rss() -> usize {
        let mut c = Counters {
            cb: std::mem::size_of::<Counters>() as u32,
            ..Default::default()
        };
        unsafe {
            assert_ne!(GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb), 0);
        }
        c.peak_working_set_size
    }
}
#[cfg(not(windows))]
mod os {
    pub fn cpu_io() -> (f64, u64) {
        (0.0, 0)
    }
    pub fn affinity(_mask: usize) -> usize {
        0
    }
    pub fn rss() -> usize {
        0
    }
}
fn spec(i: usize) -> JobSpec {
    JobSpec {
        kind: "stats".into(),
        payload: json!([i as i64, 2, 3, 4, 5, 6, 7, 8]),
        shard_key: format!("user-{}", i % 2048),
        idempotency_key: Some(format!("burst-user-{i}")),
        max_attempts: 1,
    }
}
fn pct(v: &[f64], p: f64) -> f64 {
    v[((v.len() as f64 * p).ceil() as usize)
        .saturating_sub(1)
        .min(v.len() - 1)]
}
fn summary(v: &mut [f64]) -> Value {
    v.sort_by(f64::total_cmp);
    json!({"samples":v.len(),"min":v.first().copied().unwrap_or_default(),"p50":pct(v,0.5),"p95":pct(v,0.95),"p99":pct(v,0.99),"max":v.last().copied().unwrap_or_default()})
}
fn ms(t: Instant) -> f64 {
    t.elapsed().as_secs_f64() * 1000.0
}
#[derive(Default)]
struct Stats {
    arrival_ack: Vec<f64>,
    arrival_done: Vec<f64>,
    gateway_wait: Vec<f64>,
    submit_ack: Vec<f64>,
    service: Vec<f64>,
    checksum: u128,
}
impl Stats {
    fn merge(&mut self, mut other: Self) {
        self.arrival_ack.append(&mut other.arrival_ack);
        self.arrival_done.append(&mut other.arrival_done);
        self.gateway_wait.append(&mut other.gateway_wait);
        self.submit_ack.append(&mut other.submit_ack);
        self.service.append(&mut other.service);
        self.checksum += other.checksum;
    }
}
fn main() {
    let a: Vec<_> = std::env::args().collect();
    let tier = a[1].as_str();
    let mode = a[2].as_str();
    let total: usize = a.get(3).map(|x| x.parse().unwrap()).unwrap_or(200000);
    let (mut mask, mut workers, default_producers, ram_gib) = match tier {
        "2c2g" => (0x5, 2, 2, 2),
        "2c4g" => (0x5, 2, 3, 4),
        "4c8g" => (0x55, 4, 4, 8),
        "8c16g" => (0xff, 8, 8, 16),
        _ => panic!("unknown tier"),
    };
    let producers: usize = a
        .get(4)
        .map(|x| x.parse().unwrap())
        .unwrap_or(default_producers);
    let batch: usize = a.get(5).map(|x| x.parse().unwrap()).unwrap_or(64);
    let prefetch: usize = a.get(6).map(|x| x.parse().unwrap()).unwrap_or(32);
    assert!(
        (1..=1_000_000).contains(&total)
            && (1..=16).contains(&producers)
            && (1..=512).contains(&batch)
            && (1..=512).contains(&prefetch)
    );
    assert!(matches!(mode, "memory" | "durable"));
    let fused = a.get(12).is_none_or(|x| x != "legacy");
    if let Ok(v) = std::env::var("FLUX_BENCH_AFFINITY") {
        mask = usize::from_str_radix(v.trim_start_matches("0x"), 16).expect("hex mask");
        workers = mask.count_ones() as usize;
        assert!((1..=8).contains(&workers));
    }
    let cpu_message_batch = a.get(13).map(|v| v.parse().unwrap()).unwrap_or(1);
    let actual_mask = os::affinity(mask);
    // Materialize every logical arrival before t=0. This is the external gateway backlog, not engine accepted state.
    let generated = Instant::now();
    let partition = std::env::var("FLUX_BENCH_PARTITION").ok();
    let streaming = std::env::var("FLUX_BENCH_STREAM").ok().as_deref() == Some("1");
    let jobs = Arc::new(if streaming {
        Vec::new()
    } else {
        (0..total)
            .map(|i| {
                let mut j = spec(i);
                if let Some(ref p) = partition {
                    j.idempotency_key = Some(format!("{p}/burst-user-{i}"));
                }
                j
            })
            .collect::<Vec<_>>()
    });
    let generate_ms = ms(generated);
    let path = (mode == "durable").then(|| {
        PathBuf::from("target/burst-data").join(format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    });
    let window = producers * batch;
    let command_capacity = a.get(7).map(|x| x.parse::<usize>().unwrap()).unwrap_or(512);
    assert!((64..=2048).contains(&command_capacity));
    let max_batch = a
        .get(8)
        .map(|x| x.parse::<usize>().unwrap())
        .unwrap_or(batch.max(128));
    let wal_commit_events = a.get(9).map(|x| x.parse::<usize>().unwrap()).unwrap_or(512);
    let wal_frame_events = a
        .get(10)
        .map(|x| x.parse::<usize>().unwrap())
        .unwrap_or(128);
    let wal_fold_new = a
        .get(11)
        .map(|x| x.parse::<bool>().unwrap())
        .unwrap_or(true);
    assert!(max_batch >= batch);
    let cfg = Config {
        data_dir: path,
        max_active: window + 128,
        max_records: total.max(2048),
        compact_retained: std::env::var("FLUX_BENCH_COMPACT").ok().as_deref() != Some("0"),
        resident_budget_bytes: if total > 800_000 {
            6 * 1024 * 1024 * 1024
        } else {
            4 * 1024 * 1024 * 1024
        },
        max_payload_bytes: 512,
        max_result_bytes: 512,
        cpu_workers: workers,
        io_workers: 1,
        prefetch,
        cpu_message_batch,
        max_batch,
        max_dispatch_jobs: std::env::var("FLUX_BENCH_DISPATCH")
            .ok()
            .map(|v| v.parse().unwrap())
            .unwrap_or(0),
        wal_commit_events,
        wal_frame_events,
        wal_fold_new,
        max_waiters: window + 128,
        command_capacity,
        compact_after_bytes: 512 * 1024 * 1024,
        max_wal_bytes: 1024 * 1024 * 1024,
        ..Config::default()
    };
    let e = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = e.client();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers.min(4))
        .enable_all()
        .build()
        .unwrap();
    let cursor = Arc::new(AtomicUsize::new(0));
    let submit_overload = Arc::new(AtomicU64::new(0));
    let wait_overload = Arc::new(AtomicU64::new(0));
    let wait_timeouts = Arc::new(AtomicU64::new(0));
    if let Ok(gate) = std::env::var("FLUX_BENCH_GATE") {
        std::fs::write(format!("{gate}.ready-{}", std::process::id()), b"ready").unwrap();
        let deadline = Instant::now() + Duration::from_secs(90);
        while !std::path::Path::new(&gate).exists() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(1));
        }
    }
    let rate: u64 = std::env::var("FLUX_BENCH_JOBS_PER_SEC")
        .ok()
        .map(|x| x.parse().unwrap())
        .unwrap_or(0);
    let pacer = (rate > 0).then(|| AdmissionPacer::new(rate, batch).unwrap());
    let mut report=rt.block_on(async{
        let epoch=SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_micros() as u64;let counters=os::cpu_io();let arrival=Instant::now();let mut handles=vec![];
        for _ in 0..producers{
            let pacer=pacer.clone();let jobs=jobs.clone();let partition=partition.clone();let c=c.clone();let cursor=cursor.clone();let submit_overload=submit_overload.clone();let wait_overload=wait_overload.clone();let wait_timeouts=wait_timeouts.clone();
            handles.push(tokio::spawn(async move{
                let mut st=Stats::default();
                loop{
                    let from=cursor.fetch_add(batch,Ordering::Relaxed);if from>=total{break;}
                    let to=(from+batch).min(total);if let Some(g)=pacer.as_ref(){g.admit(to-from).await.unwrap();}let dispatch=Instant::now();let gateway_ms=ms(arrival);
                    let mut outstanding:Vec<usize>=(from..to).collect();let mut accepted=vec![];
                    while !outstanding.is_empty(){
                        let specs=outstanding.iter().map(|&i|if streaming{let mut j=spec(i);if let Some(ref p)=partition{j.idempotency_key=Some(format!("{p}/burst-user-{i}"));}j}else{jobs[i].clone()}).collect();
                        let replies=match c.submit_many(specs).await{
                            Ok(v)=>v,
                            Err(e) if e.code==ErrorCode::Overloaded=>{submit_overload.fetch_add(outstanding.len() as u64,Ordering::Relaxed);tokio::time::sleep(Duration::from_millis(1)).await;continue;}
                            Err(e)=>panic!("submit outcome error: {e}"),
                        };
                        let ack_arrival=ms(arrival);let ack_submit=ms(dispatch);let mut retry=vec![];
                        for(i,r)in outstanding.into_iter().zip(replies){
                            match r{Ok(receipt)=>{accepted.push((i,receipt.id));st.arrival_ack.push(ack_arrival);st.submit_ack.push(ack_submit);st.gateway_wait.push(gateway_ms);},
                                Err(e) if e.code==ErrorCode::Overloaded=>{submit_overload.fetch_add(1,Ordering::Relaxed);retry.push(i);},Err(e)=>panic!("job rejected: {e}")}
                        }
                        outstanding=retry;if !outstanding.is_empty(){tokio::time::sleep(Duration::from_millis(1)).await;}
                    }
                    // Every accepted item gets its own asynchronous waiter, but only within bounded gateway pump window.
                    // The result time is captured immediately on waiter wake, not after join collection.
                    if fused {
                        while !accepted.is_empty() {
                            let ids=accepted.iter().map(|(_,id)|*id).collect();
                            let mut rx=match c.watch_many(ids) {
                                Ok(rx)=>rx,
                                Err(e) if e.code==ErrorCode::Overloaded => {
                                    wait_overload.fetch_add(accepted.len() as u64,Ordering::Relaxed);
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                    continue;
                                }, Err(e)=>panic!("watch {e}")
                            };
                            let mut seen=vec![false;accepted.len()];
                            let mut retry=Vec::new();
                            while let Some(r)=tokio::time::timeout(Duration::from_secs(30),rx.recv()).await.unwrap() {
                                assert!(!seen[r.index]); seen[r.index]=true;
                                let (i,id)=accepted[r.index]; assert_eq!(r.id,id);
                                match r.outcome {
                                    Ok(j)=>{
                                        let end=ms(arrival); let service=ms(dispatch);
                                        assert_eq!(j.id,id);assert_eq!(j.status,Status::Succeeded);
                                        let sum=j.result.unwrap()["sum"].as_i64().unwrap(); assert_eq!(sum,i as i64+35);
                                        st.arrival_done.push(end);st.service.push(service);st.checksum+=sum as u128;
                                    }
                                    Err(e) if e.code==ErrorCode::Overloaded=>{retry.push((i,id));wait_overload.fetch_add(1,Ordering::Relaxed);}
                                    Err(e)=>panic!("watch slot {e}")
                                }
                            }
                            assert!(seen.iter().all(|f|*f));
                            accepted=retry;
                        }
                        continue;
                    }
                    let mut set=tokio::task::JoinSet::new();
                    for(i,id)in accepted{
                        let c=c.clone();let wait_overload=wait_overload.clone();let wait_timeouts=wait_timeouts.clone();
                        set.spawn(async move{
                            loop{
                                match c.wait(id,Duration::from_secs(30)).await{
                                    Ok(Some(j))=>{
                                        let result_at=ms(arrival);let local_duration=ms(dispatch);
                                        assert_eq!(j.status,Status::Succeeded);let v=j.result.unwrap()["sum"].as_i64().unwrap();assert_eq!(v,i as i64+35);
                                        return(result_at,local_duration,v as u128)
                                    }
                                    Ok(None)=>{wait_timeouts.fetch_add(1,Ordering::Relaxed);}
                                    Err(e) if e.code==ErrorCode::Overloaded=>{wait_overload.fetch_add(1,Ordering::Relaxed);tokio::time::sleep(Duration::from_millis(1)).await;}
                                    Err(e)=>panic!("wait error: {e}"),
                                }
                            }
                        });
                    }
                    while let Some(r)=set.join_next().await{let(end,service,sum)=r.unwrap();st.arrival_done.push(end);st.service.push(service);st.checksum+=sum;}
                }st
            }));
        }
        let mut stats=Stats::default();for h in handles{stats.merge(h.await.unwrap());}
        let elapsed=arrival.elapsed();let counters_end=os::cpu_io();
        if let Ok(file)=std::env::var("FLUX_BENCH_DONE"){std::fs::write(file,b"done").unwrap();}
        let m=c.metrics().await.unwrap();let expected=total as u128*(total as u128-1)/2+total as u128*35;
        assert_eq!(stats.checksum,expected);assert_eq!(stats.arrival_ack.len(),total);assert_eq!(stats.arrival_done.len(),total);assert_eq!(m.accepted,total as u64);assert_eq!(m.completed,total as u64);assert_eq!(m.failed,0);assert_eq!(m.active,0);
        json!({"version":"million-open-loop-v4","start_unix_us":epoch,"system_cpu_measurement_supported":cfg!(windows),"process_cpu_user_kernel_seconds":counters_end.0-counters.0,"process_logical_io_write_bytes":counters_end.1-counters.1,"logical_cpu_budget_pct_mean":100.0*(counters_end.0-counters.0)/(elapsed.as_secs_f64()*workers as f64),"optional_gateway_pacer_jobs_per_second":rate,"batch_watch":fused,"cpu_message_batch":cpu_message_batch,"worker_messages":m.worker_messages,"max_worker_message_jobs":m.max_worker_message_jobs,"tier":tier,"mode":mode,"jobs":total,"logical_arrival_at_once":total,"materialize_before_arrival_ms":generate_ms,"cpu_affinity_mask":format!("0x{actual_mask:x}"),"logical_cpus_affinity":actual_mask.count_ones(),"target_ram_gib_label_not_enforced":ram_gib,"cpu_workers":workers,"producer_count":producers,"batch":batch,"prefetch":prefetch,"gateway_initial_backlog":total,"gateway_inflight_batch_limit":window,"engine_command_capacity":command_capacity,"max_batch":max_batch,"wal_commit_events_cfg":wal_commit_events,"wal_frame_events_cfg":wal_frame_events,"wal_fold_new":wal_fold_new,"engine_config_active_limit":window+128,"engine_peak_active":m.peak_active,"engine_retained":m.retained,"engine_archived":m.archived_records,"engine_archive_bytes":m.archive_bytes,"streaming_loadgen":streaming,"engine_peak_leased":m.peak_leased,"engine_peak_waiters":m.peak_waiting,"total_seconds":elapsed.as_secs_f64(),"completed_jobs_per_sec":total as f64/elapsed.as_secs_f64(),"arrival_to_engine_ack_ms":summary(&mut stats.arrival_ack),"arrival_to_result_read_ms":summary(&mut stats.arrival_done),"arrival_to_gateway_dispatch_ms":summary(&mut stats.gateway_wait),"gateway_dispatch_to_ack_ms":summary(&mut stats.submit_ack),"gateway_dispatch_to_result_ms":summary(&mut stats.service),"submit_overload_attempts":submit_overload.load(Ordering::Relaxed),"wait_overload_attempts":wait_overload.load(Ordering::Relaxed),"wait_timeouts":wait_timeouts.load(Ordering::Relaxed),"engine_rejected":m.rejected,"job_failed":m.failed,"eventual_completed":m.completed,"checksum":expected as u64,"peak_working_set_engine_plus_load_generator_mib":os::rss() as f64/1048576.0,"wal_bytes":m.wal_bytes,"wal_compactions":m.compactions,"max_dispatch_batch":m.max_dispatch_batch,"wal_commits":m.wal_commits,"wal_events_written":m.wal_events_written,"wal_folded_events":m.wal_folded_events,"wal_group_max":m.wal_group_max,"wal_encode_seconds":m.wal_encode_ns as f64/1e9,"wal_write_seconds":m.wal_write_ns as f64/1e9,"wal_sync_seconds":m.wal_sync_ns as f64/1e9})
    });
    e.shutdown().unwrap();
    if std::env::var("FLUX_BENCH_VERIFY_REOPEN").ok().as_deref() == Some("1") {
        assert_eq!(mode, "durable");
        let start = Instant::now();
        let reopened = Engine::start(cfg, builtin::registry()).unwrap();
        let reopen_seconds = start.elapsed().as_secs_f64();
        let client = reopened.client();
        let verified=rt.block_on(async {
            let m=client.metrics().await.unwrap();assert_eq!(m.retained,total);
            assert_eq!(m.active,0);
            let mut checked=0;
            for k in 0..10 {
                let id=1+((total-1)*k/9) as u64;
                let j=client.job(id).await.unwrap();assert_eq!(j.id,id);
                assert_eq!(j.status,Status::Succeeded);
                let expected=j.spec.payload[0].as_i64().unwrap()+35;
                assert_eq!(j.result.as_ref().unwrap()["sum"].as_i64(),Some(expected));
                let again=client.submit(j.spec.clone()).await.unwrap();assert_eq!(again.id,id);assert!(again.deduplicated);
                checked+=1;
            }
            json!({"reopen_seconds":reopen_seconds,"retained":m.retained,"archived":m.archived_records,"sample_jobs_verified":checked,"sample_replayed_idempotency_verified":checked,"peak_working_set_engine_plus_load_generator_mib":os::rss() as f64/1048576.0})
        });
        reopened.shutdown().unwrap();
        report["reopen_check"] = verified;
    }
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
