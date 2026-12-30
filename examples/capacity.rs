//! 200k total jobs, bounded closed-loop batches, process CPU affinity and peak RSS on Windows.
use flux_engine::{builtin, *};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
#[cfg(windows)]
mod os {
    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetCurrentProcess() -> isize;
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
    pub fn affinity(mask: usize) -> usize {
        // Only the benchmark process is constrained; never change machine CPU settings.
        let mut actual = 0usize;
        let mut system = 0usize;
        unsafe {
            let p = GetCurrentProcess();
            assert_ne!(
                SetProcessAffinityMask(p, mask),
                0,
                "SetProcessAffinityMask failed"
            );
            assert_ne!(GetProcessAffinityMask(p, &mut actual, &mut system), 0);
        }
        assert_eq!(actual, mask);
        actual
    }
    pub fn rss() -> usize {
        let mut c = Counters {
            cb: std::mem::size_of::<Counters>() as u32,
            ..Counters::default()
        };
        unsafe {
            assert_ne!(GetProcessMemoryInfo(GetCurrentProcess(), &mut c, c.cb), 0);
        }
        c.peak_working_set_size
    }
}
#[cfg(not(windows))]
mod os {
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
fn main() {
    let args: Vec<_> = std::env::args().collect();
    let tier = args[1].as_str();
    let mode = args[2].as_str();
    let total: usize = args.get(3).map(|s| s.parse().unwrap()).unwrap_or(200000);
    assert!((1..=200000).contains(&total));
    assert!(matches!(mode, "memory" | "durable"));
    let (mask, workers, default_producers, ram_gib) = match tier {
        "2c2g" => (0x5, 2, 2, 2),
        "2c4g" => (0x5, 2, 4, 4),
        "4c8g" => (0x55, 4, 8, 8),
        "8c16g" => (0xff, 8, 16, 16),
        _ => panic!("unknown tier"),
    };
    let actual_mask = os::affinity(mask);
    let prefetch = args
        .get(6)
        .map(|a| a.parse::<usize>().unwrap())
        .unwrap_or(8);
    assert!((1..=32).contains(&prefetch));
    let producers = args
        .get(4)
        .map(|a| a.parse::<usize>().unwrap())
        .unwrap_or(default_producers);
    let batch = args
        .get(5)
        .map(|a| a.parse::<usize>().unwrap())
        .unwrap_or(64);
    assert!((1..=32).contains(&producers) && (1..=128).contains(&batch));
    let path = (mode == "durable").then(|| {
        PathBuf::from("target/capacity-data").join(format!(
            "{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    });
    let cfg = Config {
        data_dir: path,
        max_active: producers * batch + 128,
        max_records: total.max(2048) + 128,
        max_batch: 128,
        max_payload_bytes: 512,
        max_result_bytes: 512,
        cpu_workers: workers,
        prefetch,
        io_workers: 1,
        command_capacity: 64,
        compact_after_bytes: 512 * 1024 * 1024,
        max_wal_bytes: 1024 * 1024 * 1024,
        ..Config::default()
    };
    let max_active = cfg.max_active;
    let max_records = cfg.max_records;
    let engine = Engine::start(cfg, builtin::registry()).unwrap();
    let c = engine.client();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers.min(4))
        .enable_all()
        .build()
        .unwrap();
    let report=rt.block_on(async{
        let mut hs=vec![];let start=Instant::now();
        for w in 0..producers{
            let c=c.clone();
            hs.push(tokio::spawn(async move{
                let mut ack=vec![];let mut end=vec![];let mut terminal=vec![];let mut digest=0u128;
                for from in (total*w/producers..total*(w+1)/producers).step_by(batch){
                    let stop=(from+batch).min(total*(w+1)/producers);let before=Instant::now();
                    let receipts=c.submit_many((from..stop).map(spec).collect()).await.unwrap();
                    ack.push(before.elapsed().as_secs_f64()*1000.0);
                    for (i,r) in (from..stop).zip(receipts){
                        let id=r.unwrap().id;let job=c.wait(id,Duration::from_secs(30)).await.unwrap().expect("result timed out");
                        assert_eq!(job.status,Status::Succeeded);
                        let value=job.result.unwrap()["sum"].as_i64().unwrap();assert_eq!(value,i as i64+35);
                        digest+=value as u128;end.push(before.elapsed().as_secs_f64()*1000.0);terminal.push(job.updated_ms.saturating_sub(job.submitted_ms) as f64);
                    }
                }(ack,end,terminal,digest)
            }));
        }
        let mut ack=vec![];let mut end=vec![];let mut terminal=vec![];let mut checksum=0u128;
        for h in hs{let(a,b,c,d)=h.await.unwrap();ack.extend(a);end.extend(b);terminal.extend(c);checksum+=d;}
        let elapsed=start.elapsed();let m=c.metrics().await.unwrap();assert_eq!(m.completed,total as u64);assert_eq!(m.failed,0);assert_eq!(m.active,0);assert_eq!(end.len(),total);
        let expected=total as u128*(total as u128-1)/2+total as u128*35;assert_eq!(checksum,expected);
        json!({"tier":tier,"mode":mode,"jobs":total,"cpu_affinity_mask":format!("0x{actual_mask:x}"),"logical_cpus_affinity":actual_mask.count_ones(),
          "target_ram_gib_label_not_enforced":ram_gib,"cpu_workers":workers,"prefetch":prefetch,"producer_count":producers,"batch":batch,
          "max_active_config":max_active,"max_records_config":max_records,"peak_active_measured":m.peak_active,"peak_leased_measured":m.peak_leased,
          "peak_waiters":m.peak_waiting,"seconds":elapsed.as_secs_f64(),"jobs_per_sec":total as f64/elapsed.as_secs_f64(),
          "ack_ms":summary(&mut ack),"client_result_from_batch_submit_ms":summary(&mut end),"server_terminal_ms_wallclock":summary(&mut terminal),
          "peak_working_set_mib":os::rss() as f64/1048576.0,"wal_bytes":m.wal_bytes,"wal_commits":m.wal_commits,
          "failed":m.failed,"rejected":m.rejected,"result_sum_checksum":checksum as u64,"result_sum_expected":expected as u64})
    });
    engine.shutdown().unwrap();
    println!("{}", serde_json::to_string_pretty(&report).unwrap());
}
