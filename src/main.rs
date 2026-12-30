use flux_engine::{
    Config, Engine, builtin,
    http::{HttpConfig, serve},
};
use std::{
    env,
    io::{self, BufRead},
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
fn number<T: std::str::FromStr>(name: &str, default: T) -> Result<T, Box<dyn std::error::Error>> {
    match env::var(name) {
        Ok(v) => v.parse().map_err(|_| format!("invalid {name}").into()),
        Err(env::VarError::NotPresent) => Ok(default),
        Err(e) => Err(e.into()),
    }
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    if env::args().any(|a| a == "--help") {
        println!(
            "flux-engine: configure FLUX_TOKEN (32+ ASCII chars) and optional FLUX_BIND, FLUX_MODE, FLUX_DATA, FLUX_CPU_WORKERS, FLUX_IO_WORKERS, FLUX_SHARDS, FLUX_MAX_ACTIVE, FLUX_MAX_RECORDS, FLUX_RETENTION_SEC, FLUX_CONNECTIONS. Type quit for graceful shutdown. See README.md."
        );
        return Ok(());
    }
    let token = env::var("FLUX_TOKEN").map_err(
        |_| "FLUX_TOKEN is required (generate a random secret >=32 printable ASCII characters)",
    )?;
    let bind: SocketAddr = env::var("FLUX_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8787".into())
        .parse()?;
    if !bind.ip().is_loopback() {
        return Err("direct non-loopback bind forbidden; put a TLS/authenticated gateway in front of the loopback service".into());
    }
    let mut cfg = Config::default();
    match env::var("FLUX_MODE")
        .unwrap_or_else(|_| "durable".into())
        .as_str()
    {
        "durable" => {
            cfg.data_dir = Some(PathBuf::from(
                env::var("FLUX_DATA").unwrap_or_else(|_| "data-ultra".into()),
            ))
        }
        "memory" => {}
        _ => return Err("FLUX_MODE must be durable or memory".into()),
    }
    cfg.cpu_workers = number("FLUX_CPU_WORKERS", cfg.cpu_workers)?;
    cfg.io_workers = number("FLUX_IO_WORKERS", cfg.io_workers)?;
    cfg.shards = number("FLUX_SHARDS", cfg.shards)?;
    cfg.prefetch = number("FLUX_PREFETCH", cfg.prefetch)?;
    cfg.cpu_message_batch = number("FLUX_CPU_MESSAGE_BATCH", cfg.cpu_message_batch)?;
    cfg.max_active = number("FLUX_MAX_ACTIVE", cfg.max_active)?;
    cfg.max_records = number("FLUX_MAX_RECORDS", cfg.max_records)?;
    cfg.resident_budget_bytes = number("FLUX_RESIDENT_BUDGET_BYTES", cfg.resident_budget_bytes)?;
    cfg.compact_retained = number("FLUX_COMPACT_RETAINED", cfg.compact_retained)?;
    cfg.max_batch = number("FLUX_MAX_BATCH", cfg.max_batch)?;
    cfg.max_dispatch_jobs = number("FLUX_MAX_DISPATCH_JOBS", cfg.max_dispatch_jobs)?;
    cfg.wal_commit_events = number("FLUX_WAL_COMMIT_EVENTS", cfg.wal_commit_events)?;
    cfg.wal_frame_events = number("FLUX_WAL_FRAME_EVENTS", cfg.wal_frame_events)?;
    cfg.wal_fold_new = number("FLUX_WAL_FOLD_NEW", cfg.wal_fold_new)?;
    cfg.command_capacity = number("FLUX_COMMAND_CAPACITY", cfg.command_capacity)?;
    cfg.max_waiters = number("FLUX_MAX_WAITERS", cfg.max_waiters)?;
    cfg.max_payload_bytes = number("FLUX_MAX_PAYLOAD_BYTES", cfg.max_payload_bytes)?;
    cfg.max_result_bytes = number("FLUX_MAX_RESULT_BYTES", cfg.max_result_bytes)?;
    cfg.retention = Duration::from_secs(number("FLUX_RETENTION_SEC", cfg.retention.as_secs())?);
    cfg.compact_after_bytes = number("FLUX_COMPACT_AFTER_BYTES", cfg.compact_after_bytes)?;
    cfg.max_wal_bytes = number("FLUX_MAX_WAL_BYTES", cfg.max_wal_bytes)?;
    let mut hc = HttpConfig::new(&token)?;
    let ingress_rate = number("FLUX_HTTP_JOBS_PER_SEC", 0u64)?;
    if ingress_rate > 0 {
        let burst = number("FLUX_HTTP_BURST_JOBS", cfg.max_batch)?;
        hc.set_ingress_limit(ingress_rate, burst)?;
    }
    hc.max_connections = number("FLUX_CONNECTIONS", hc.max_connections)?;
    hc.max_body = number("FLUX_HTTP_MAX_BODY", hc.max_body)?;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(number("FLUX_HTTP_THREADS", 4usize)?.clamp(1, 32))
        .enable_all()
        .build()?;
    let listener = rt.block_on(tokio::net::TcpListener::bind(bind))?;
    let actual = listener.local_addr()?;
    let engine = Engine::start(cfg.clone(), builtin::registry())?;
    let stop = Arc::new(AtomicBool::new(false));
    let s = stop.clone();
    std::thread::spawn(move || {
        for line in io::stdin().lock().lines().map_while(Result::ok) {
            if line.trim().eq_ignore_ascii_case("quit") {
                s.store(true, Ordering::Relaxed);
                break;
            }
        }
    });
    println!(
        "Flux Engine listening on http://{actual}; mode={}; cpu={} io={} shards={}. Type quit to stop.",
        if cfg.data_dir.is_some() {
            "durable"
        } else {
            "memory"
        },
        cfg.cpu_workers,
        cfg.io_workers,
        cfg.shards
    );
    let result = rt.block_on(serve(listener, engine.client(), hc, stop));
    let shutdown = engine.shutdown();
    result?;
    shutdown?;
    Ok(())
}
