use flux_engine::{
    builtin,
    http::{HttpConfig, serve},
    *,
};
use serde_json::{Value, json};
use std::{
    fs::{self, OpenOptions},
    io::{Read, Write},
    net::TcpStream,
    path::PathBuf,
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
static NEXT: AtomicU64 = AtomicU64::new(0);
fn dir(label: &str) -> PathBuf {
    let p = std::env::current_dir()
        .unwrap()
        .join("target")
        .join("flux-test-data")
        .join(format!(
            "{label}-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
    fs::create_dir_all(&p).unwrap();
    p
}
fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}
fn config() -> Config {
    Config {
        cpu_workers: 2,
        io_workers: 2,
        max_active: 256,
        max_records: 1024,
        command_capacity: 64,
        retry_base: Duration::from_millis(10),
        retry_max: Duration::from_millis(50),
        ..Config::default()
    }
}
fn spec(kind: &str, payload: Value, key: Option<&str>) -> JobSpec {
    JobSpec {
        kind: kind.into(),
        payload,
        shard_key: "".into(),
        idempotency_key: key.map(str::to_owned),
        max_attempts: 3,
    }
}
async fn terminal(c: &Client, id: u64) -> Job {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let j = c.job(id).await.unwrap();
        if j.status.terminal() {
            return j;
        }
        assert!(Instant::now() < deadline, "job timed out");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}
#[test]
fn idempotency_and_validation() {
    let e = Engine::start(config(), builtin::registry()).unwrap();
    let c = e.client();
    rt().block_on(async {
        let s = spec("stats", json!([1, 2, 3, -2]), Some("one"));
        let a = c.submit(s.clone()).await.unwrap();
        let b = c.submit(s).await.unwrap();
        assert_eq!(a.id, b.id);
        assert!(!a.deduplicated && b.deduplicated);
        assert_eq!(
            c.submit(spec("stats", json!([1]), Some("one")))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Conflict
        );
        let j = terminal(&c, a.id).await;
        assert_eq!(j.result.unwrap()["sum"], 4);
        assert_eq!(
            c.submit(spec("missing", json!(0), None))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Invalid
        );
        assert_eq!(
            c.submit(spec("echo", json!("a".repeat(20_000)), None))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Invalid
        );
        assert_eq!(c.job(999999).await.unwrap_err().code, ErrorCode::NotFound);
    });
    e.shutdown().unwrap()
}
#[test]
fn retry_panic_and_result_limit() {
    let mut r = builtin::registry();
    r.register("retry", Lane::Cpu, |ctx, v| {
        if ctx.attempt < 3 {
            Err(HandlerError::retry("transient"))
        } else {
            Ok(v)
        }
    })
    .unwrap();
    r.register("never", Lane::Cpu, |_, _| {
        Err(HandlerError::retry("transient"))
    })
    .unwrap();
    r.register("panic", Lane::Cpu, |_, _| panic!("synthetic test panic"))
        .unwrap();
    r.register("large", Lane::Cpu, |_, _| Ok(json!("a".repeat(20000))))
        .unwrap();
    let e = Engine::start(config(), r).unwrap();
    let c = e.client();
    rt().block_on(async {
        let r = c.submit(spec("retry", json!(1), None)).await.unwrap();
        let j = terminal(&c, r.id).await;
        assert_eq!(j.attempt, 3);
        assert_eq!(j.status, Status::Succeeded);
        let mut n = spec("never", json!(1), None);
        n.max_attempts = 2;
        let r = c.submit(n).await.unwrap();
        let j = terminal(&c, r.id).await;
        assert_eq!(j.attempt, 2);
        assert_eq!(j.status, Status::Failed);
        for kind in ["panic", "large"] {
            let r = c.submit(spec(kind, json!(0), None)).await.unwrap();
            let j = terminal(&c, r.id).await;
            assert_eq!(j.status, Status::Failed);
            assert_eq!(j.attempt, 1);
        }
        let m = c.metrics().await.unwrap();
        assert_eq!(m.retried, 3);
        assert_eq!(m.failed, 3);
        assert_eq!(m.completed, 1);
    });
    e.shutdown().unwrap()
}
#[test]
fn backpressure_cancel_and_lane_isolation() {
    let mut r = builtin::registry();
    let gate = Arc::new(AtomicBool::new(false));
    let g = gate.clone();
    r.register("hold", Lane::Io, move |_, v| {
        while !g.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(v)
    })
    .unwrap();
    let e = Engine::start(
        Config {
            cpu_workers: 1,
            io_workers: 1,
            prefetch: 1,
            max_active: 3,
            ..config()
        },
        r,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let a = c.submit(spec("hold", json!(1), None)).await.unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        while c.job(a.id).await.unwrap().status != Status::Running {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let b = c.submit(spec("hold", json!(2), None)).await.unwrap();
        let d = c.submit(spec("hold", json!(3), None)).await.unwrap();
        assert_eq!(
            c.submit(spec("echo", json!(4), None))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Overloaded
        );
        assert_eq!(c.cancel(a.id).await.unwrap_err().code, ErrorCode::Conflict);
        assert_eq!(c.cancel(b.id).await.unwrap().status, Status::Cancelled);
        let fast = c.submit(spec("echo", json!(9), None)).await.unwrap();
        assert_eq!(terminal(&c, fast.id).await.status, Status::Succeeded);
        assert_eq!(c.job(a.id).await.unwrap().status, Status::Running);
        gate.store(true, Ordering::Release);
        assert_eq!(terminal(&c, a.id).await.status, Status::Succeeded);
        assert_eq!(terminal(&c, d.id).await.status, Status::Succeeded);
    });
    e.shutdown().unwrap()
}
#[test]
fn retention_preserves_id_sequence() {
    let e = Engine::start(
        Config {
            max_active: 2,
            max_records: 2,
            retention: Duration::from_millis(120),
            ..config()
        },
        builtin::registry(),
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let a = c.submit(spec("echo", json!(1), Some("key"))).await.unwrap();
        terminal(&c, a.id).await;
        let b = c.submit(spec("echo", json!(2), None)).await.unwrap();
        terminal(&c, b.id).await;
        assert_eq!(
            c.submit(spec("echo", json!(3), None))
                .await
                .unwrap_err()
                .code,
            ErrorCode::Overloaded
        );
        tokio::time::sleep(Duration::from_millis(240)).await;
        let again = c.submit(spec("echo", json!(1), Some("key"))).await.unwrap();
        assert!(again.id > b.id);
        assert!(!again.deduplicated);
        assert_eq!(c.job(a.id).await.unwrap_err().code, ErrorCode::NotFound);
    });
    e.shutdown().unwrap();
}
#[test]
fn concurrent_producers_and_duplicate_race() {
    let e = Engine::start(
        Config {
            max_active: 1024,
            max_records: 2048,
            ..config()
        },
        builtin::registry(),
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let mut clients = vec![];
        for i in 0..8 {
            let c = c.clone();
            clients.push(tokio::spawn(async move {
                let duplicate = c
                    .submit(spec("echo", json!("same"), Some("shared")))
                    .await
                    .unwrap();
                let mut ids = vec![duplicate.id];
                for k in 0..10 {
                    let batch = (0..10)
                        .map(|j| spec("echo", json!([i, k, j]), None))
                        .collect();
                    for r in c.submit_many(batch).await.unwrap() {
                        ids.push(r.unwrap().id);
                    }
                }
                ids
            }));
        }
        let mut unique = std::collections::HashSet::new();
        let mut shared = None;
        for t in clients {
            let ids = t.await.unwrap();
            if let Some(s) = shared {
                assert_eq!(s, ids[0]);
            } else {
                shared = Some(ids[0]);
            }
            for id in ids.into_iter().skip(1) {
                assert!(unique.insert(id));
            }
        }
        for id in unique {
            assert_eq!(terminal(&c, id).await.status, Status::Succeeded);
        }
        let m = c.metrics().await.unwrap();
        assert_eq!(m.accepted, 801);
        assert_eq!(m.deduplicated, 7);
        assert_eq!(m.completed, 801);
    });
    e.shutdown().unwrap();
}
#[test]
fn durable_lock_compact_and_truncated_tail() {
    let p = dir("durable");
    let cfg = Config {
        data_dir: Some(p.clone()),
        compact_after_bytes: 1024,
        max_wal_bytes: 16 * 1024 * 1024,
        ..config()
    };
    let e = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    assert!(Engine::start(cfg.clone(), builtin::registry()).is_err());
    let c = e.client();
    let kept = rt().block_on(async {
        let mut ids = vec![];
        for i in 0..50 {
            ids.push(
                c.submit(spec("echo", json!(i), Some(&format!("k{i}"))))
                    .await
                    .unwrap()
                    .id,
            );
        }
        for id in &ids {
            terminal(&c, *id).await;
        }
        let m = c.metrics().await.unwrap();
        assert!(m.wal_commits > 0);
        assert!(m.compactions > 0, "no compaction: {m:?}");
        ids[0]
    });
    e.shutdown().unwrap();
    let path = p.join("engine.wal");
    let before = fs::metadata(&path).unwrap().len();
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"abc")
        .unwrap();
    let e = Engine::start(cfg, builtin::registry()).unwrap();
    let c = e.client();
    rt().block_on(async {
        let old = c.job(kept).await.unwrap();
        assert_eq!(old.status, Status::Succeeded);
        let dup = c.submit(spec("echo", json!(0), Some("k0"))).await.unwrap();
        assert_eq!(dup.id, kept);
        assert!(dup.deduplicated);
        assert_eq!(fs::metadata(&path).unwrap().len(), before);
    });
    e.shutdown().unwrap();
}
#[test]
fn corrupted_log_fails_closed() {
    let p = dir("corrupt");
    let cfg = Config {
        data_dir: Some(p.clone()),
        ..config()
    };
    let e = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = e.client();
    rt().block_on(async {
        let a = c.submit(spec("echo", json!(1), None)).await.unwrap();
        terminal(&c, a.id).await;
    });
    e.shutdown().unwrap();
    let path = p.join("engine.wal");
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert!(Engine::start(cfg, builtin::registry()).is_err());
    assert_eq!(fs::read(&path).unwrap(), bytes);
}
#[test]
fn crash_child_entry() {
    let Some(p) = std::env::var_os("FLUX_TEST_CRASH_CHILD") else {
        return;
    };
    let p = PathBuf::from(p);
    let marker = p.join("started");
    let mut r = builtin::registry();
    r.register("crash", Lane::Cpu, move |_, _| {
        fs::write(&marker, b"running").unwrap();
        std::thread::sleep(Duration::from_secs(60));
        Ok(json!("never"))
    })
    .unwrap();
    let e = Engine::start(
        Config {
            data_dir: Some(p.clone()),
            ..config()
        },
        r,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let mut s = spec("crash", json!({"test":true}), Some("crash-key"));
        s.max_attempts = std::env::var("FLUX_TEST_ATTEMPTS")
            .unwrap()
            .parse()
            .unwrap();
        c.submit(s).await.unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    e.shutdown().unwrap();
}
fn crash_recover(max_attempts: u32) -> Job {
    let p = dir("crash");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "crash_child_entry", "--nocapture"])
        .env("FLUX_TEST_CRASH_CHILD", &p)
        .env("FLUX_TEST_ATTEMPTS", max_attempts.to_string())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !p.join("started").exists() {
        if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("child did not enter running handler");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let mut r = builtin::registry();
    r.register("crash", Lane::Cpu, |ctx, _| {
        Ok(json!({"attempt":ctx.attempt}))
    })
    .unwrap();
    let e = Engine::start(
        Config {
            data_dir: Some(p),
            ..config()
        },
        r,
    )
    .unwrap();
    let c = e.client();
    let j = rt().block_on(async {
        let mut s = spec("crash", json!({"test":true}), Some("crash-key"));
        s.max_attempts = max_attempts;
        let a = c.submit(s).await.unwrap();
        assert!(a.deduplicated);
        assert_eq!(c.metrics().await.unwrap().recovered, 1);
        terminal(&c, a.id).await
    });
    e.shutdown().unwrap();
    j
}
#[test]
fn crash_recovery_retry_and_final_attempt() {
    let j = crash_recover(3);
    assert_eq!(j.status, Status::Succeeded);
    assert_eq!(j.attempt, 2);
    let j = crash_recover(1);
    assert_eq!(j.status, Status::Failed);
    assert_eq!(j.attempt, 1);
    assert!(j.error.unwrap().contains("outcome unknown"));
}
fn http_request(addr: std::net::SocketAddr, raw: &str) -> String {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    s.write_all(raw.as_bytes()).unwrap();
    let mut out = String::new();
    s.read_to_string(&mut out).unwrap();
    out
}
#[test]
fn http_real_entrypoint() {
    let e = Engine::start(config(), builtin::registry()).unwrap();
    let c = e.client();
    let rt = rt();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let token = "synthetic-test-token-not-a-real-credential";
    let handle = rt.spawn(serve(
        listener,
        c,
        HttpConfig::new(token).unwrap(),
        stop.clone(),
    ));
    let body = r#"{"kind":"stats","payload":[1,2,3],"idempotency_key":"http-test"}"#;
    let req = format!(
        "POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let response = http_request(addr, &req);
    assert!(response.starts_with("HTTP/1.1 202"), "{response}");
    let v: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
    let id = v["id"].as_u64().unwrap();
    let response = http_request(addr, &req);
    assert!(response.contains("\"deduplicated\":true"));
    let get = format!(
        "GET /v1/jobs/{id} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    loop {
        let s = http_request(addr, &get);
        if s.contains("\"status\":\"succeeded\"") {
            assert!(s.contains("\"sum\":6"));
            break;
        }
        assert!(Instant::now() < deadline, "{s}");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        http_request(
            addr,
            "GET /v1/metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .starts_with("HTTP/1.1 401")
    );
    assert!(
        http_request(
            addr,
            "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .starts_with("HTTP/1.1 200")
    );
    assert!(http_request(addr,"POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 400"));
    assert!(http_request(addr,"POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\nContent-Length: 2\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 400"));
    assert!(http_request(addr,"POST /v1/jobs HTTP/1.1\r\nHost: localhost\r\nContent-Length: 999999999\r\nConnection: close\r\n\r\n").starts_with("HTTP/1.1 413"));
    stop.store(true, Ordering::Relaxed);
    rt.block_on(handle).unwrap().unwrap();
    e.shutdown().unwrap();
}
#[test]
fn event_wait_success_timeout_cancel_and_bounded_waiters() {
    let mut r = builtin::registry();
    let gate = Arc::new(AtomicBool::new(false));
    let g = gate.clone();
    r.register("block", Lane::Io, move |_, v| {
        while !g.load(Ordering::Acquire) {
            std::thread::sleep(Duration::from_millis(1));
        }
        Ok(v)
    })
    .unwrap();
    let e = Engine::start(
        Config {
            max_waiters: 2,
            io_workers: 1,
            prefetch: 1,
            ..config()
        },
        r,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let a = c.submit(spec("block", json!(1), None)).await.unwrap();
        let b = c.submit(spec("block", json!(2), None)).await.unwrap();
        assert!(
            c.wait(a.id, Duration::from_millis(5))
                .await
                .unwrap()
                .is_none()
        );
        tokio::time::sleep(Duration::from_millis(125)).await;
        let mut tasks = vec![];
        for id in [a.id, b.id] {
            let c = c.clone();
            tasks.push(tokio::spawn(async move {
                c.wait(id, Duration::from_secs(3)).await.unwrap().unwrap()
            }));
        }
        let end = Instant::now() + Duration::from_secs(1);
        loop {
            if c.metrics().await.unwrap().waiting == 2 {
                break;
            }
            assert!(Instant::now() < end);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(
            c.wait(a.id, Duration::from_secs(1)).await.unwrap_err().code,
            ErrorCode::Overloaded
        );
        c.cancel(b.id).await.unwrap();
        gate.store(true, Ordering::Release);
        let one = tasks.remove(0).await.unwrap();
        let two = tasks.remove(0).await.unwrap();
        assert_eq!(one.status, Status::Succeeded);
        assert_eq!(two.status, Status::Cancelled);
        assert_eq!(
            c.wait(a.id, Duration::from_millis(20))
                .await
                .unwrap()
                .unwrap()
                .status,
            Status::Succeeded
        );
        assert_eq!(
            c.wait(9999, Duration::from_millis(20))
                .await
                .unwrap_err()
                .code,
            ErrorCode::NotFound
        );
        assert_eq!(c.metrics().await.unwrap().waiting, 0);
    });
    e.shutdown().unwrap();
}
#[test]
fn event_wait_durable_result_reopens() {
    let p = dir("durable-wait");
    let cfg = Config {
        data_dir: Some(p),
        ..config()
    };
    let e = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = e.client();
    let id = rt().block_on(async {
        let a = c
            .submit(spec(
                "sleep_echo",
                json!({"ms":20,"value":42}),
                Some("wait-durable"),
            ))
            .await
            .unwrap();
        let j = c.wait(a.id, Duration::from_secs(2)).await.unwrap().unwrap();
        assert_eq!(j.result, Some(json!(42)));
        a.id
    });
    e.shutdown().unwrap();
    let e = Engine::start(cfg, builtin::registry()).unwrap();
    let c = e.client();
    rt().block_on(async {
        assert_eq!(
            c.wait(id, Duration::from_millis(100))
                .await
                .unwrap()
                .unwrap()
                .result,
            Some(json!(42))
        );
    });
    e.shutdown().unwrap();
}
#[test]
fn http_run_and_wait_return_real_result() {
    let e = Engine::start(config(), builtin::registry()).unwrap();
    let c = e.client();
    let rt = rt();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let token = "synthetic-test-token-not-a-real-credential";
    let handle = rt.spawn(serve(
        listener,
        c,
        HttpConfig::new(token).unwrap(),
        stop.clone(),
    ));
    let body =
        r#"{"kind":"sleep_echo","payload":{"ms":20,"value":42},"idempotency_key":"http-run"}"#;
    let req = format!(
        "POST /v1/jobs/run HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let r = http_request(addr, &req);
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    let v: Value = serde_json::from_str(r.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(v["job"]["result"], 42);
    assert_eq!(v["job"]["status"], "succeeded");
    let id = v["receipt"]["id"].as_u64().unwrap();
    let wait = format!(
        "GET /v1/jobs/{id}/wait HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    let r = http_request(addr, &wait);
    assert!(
        r.starts_with("HTTP/1.1 200") && r.contains("\"result\":42"),
        "{r}"
    );
    stop.store(true, Ordering::Relaxed);
    rt.block_on(handle).unwrap().unwrap();
    e.shutdown().unwrap();
}
#[test]
fn run_times_out_with_receipt_instead_of_blocking_customer() {
    let mut r = builtin::registry();
    r.register("slow", Lane::Io, |_, v| {
        std::thread::sleep(Duration::from_millis(1400));
        Ok(v)
    })
    .unwrap();
    let e = Engine::start(config(), r).unwrap();
    let c = e.client();
    let rt = rt();
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let token = "synthetic-test-token-not-a-real-credential";
    let handle = rt.spawn(serve(
        listener,
        c,
        HttpConfig::new(token).unwrap(),
        stop.clone(),
    ));
    let body = r#"{"kind":"slow","payload":42,"idempotency_key":"slow-result"}"#;
    let req = format!(
        "POST /v1/jobs/run HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let before = Instant::now();
    let response = http_request(addr, &req);
    assert!(response.starts_with("HTTP/1.1 202"), "{response}");
    assert!(before.elapsed() < Duration::from_secs(2));
    let v: Value = serde_json::from_str(response.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(v["status"], "pending");
    let id = v["receipt"]["id"].as_u64().unwrap();
    let wait = format!(
        "GET /v1/jobs/{id}/wait HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
    );
    let r = http_request(addr, &wait);
    assert!(
        r.starts_with("HTTP/1.1 200") && r.contains("\"result\":42"),
        "{r}"
    );
    stop.store(true, Ordering::Relaxed);
    rt.block_on(handle).unwrap().unwrap();
    e.shutdown().unwrap();
}
#[test]
fn extreme_group_fold_and_reopen() {
    let p = dir("extreme-fold");
    let cfg = Config {
        data_dir: Some(p),
        cpu_workers: 2,
        prefetch: 64,
        max_batch: 256,
        wal_commit_events: 1024,
        wal_frame_events: 256,
        wal_fold_new: true,
        ..config()
    };
    let e = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = e.client();
    let ids = rt().block_on(async {
        let specs = (0..200)
            .map(|i| spec("stats", json!([i, 1]), Some(&format!("fold-{i}"))))
            .collect();
        let receipts = c.submit_many(specs).await.unwrap();
        let mut ids = vec![];
        for (i, r) in receipts.into_iter().enumerate() {
            let id = r.unwrap().id;
            let j = c.wait(id, Duration::from_secs(5)).await.unwrap().unwrap();
            assert_eq!(j.status, Status::Succeeded);
            assert_eq!(j.result.unwrap()["sum"], i + 1);
            ids.push(id);
        }
        let m = c.metrics().await.unwrap();
        assert!(m.wal_folded_events > 0, "{m:?}");
        assert!(m.wal_events_written < 600);
        assert!(m.wal_sync_ns > 0);
        assert!(m.wal_commits > 0);
        ids
    });
    e.shutdown().unwrap();
    let e = Engine::start(cfg, builtin::registry()).unwrap();
    let c = e.client();
    rt().block_on(async {
        for (i, id) in ids.into_iter().enumerate() {
            let r = c
                .submit(spec("stats", json!([i, 1]), Some(&format!("fold-{i}"))))
                .await
                .unwrap();
            assert_eq!(r.id, id);
            assert!(r.deduplicated);
            assert_eq!(c.job(id).await.unwrap().result.unwrap()["sum"], i + 1);
        }
    });
    e.shutdown().unwrap();
}
#[test]
fn extreme_many_leases_child() {
    let Some(p) = std::env::var_os("FLUX_TEST_EXTREME_CHILD") else {
        return;
    };
    let p = PathBuf::from(p);
    let mut r = builtin::registry();
    r.register("lease-crash", Lane::Cpu, |_, _| {
        std::thread::sleep(Duration::from_secs(60));
        Ok(json!(0))
    })
    .unwrap();
    let e = Engine::start(
        Config {
            data_dir: Some(p.clone()),
            cpu_workers: 1,
            prefetch: 128,
            max_batch: 256,
            wal_commit_events: 1024,
            wal_frame_events: 256,
            ..config()
        },
        r,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let s = (0..128)
            .map(|i| spec("lease-crash", json!(i), Some(&format!("lease-{i}"))))
            .collect();
        let ids = c.submit_many(s).await.unwrap();
        assert_eq!(ids.len(), 128);
        assert!(ids.iter().all(Result::is_ok));
        // The ACKs are durable, then check all leases have been recorded before signaling parent.
        let deadline = Instant::now() + Duration::from_secs(5);
        while c.metrics().await.unwrap().running_cpu != 128 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        fs::write(p.join("acked-all"), b"128").unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    e.shutdown().unwrap();
}
#[test]
fn extreme_folded_batch_crash_recovery() {
    let p = dir("extreme-crash");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "extreme_many_leases_child", "--nocapture"])
        .env("FLUX_TEST_EXTREME_CHILD", &p)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while !p.join("acked-all").exists() {
        if Instant::now() > deadline || child.try_wait().unwrap().is_some() {
            let _ = child.kill();
            let _ = child.wait();
            panic!("no durable ACK marker");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let mut r = builtin::registry();
    r.register("lease-crash", Lane::Cpu, |_, v| Ok(v)).unwrap();
    let e = Engine::start(
        Config {
            data_dir: Some(p),
            cpu_workers: 1,
            prefetch: 128,
            max_batch: 256,
            wal_commit_events: 1024,
            wal_frame_events: 256,
            ..config()
        },
        r,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        assert_eq!(c.metrics().await.unwrap().recovered, 128);
        for i in 0..128 {
            let r = c
                .submit(spec("lease-crash", json!(i), Some(&format!("lease-{i}"))))
                .await
                .unwrap();
            assert!(r.deduplicated);
            let j = c.wait(r.id, Duration::from_secs(5)).await.unwrap().unwrap();
            assert_eq!(j.status, Status::Succeeded);
            assert_eq!(j.attempt, 2);
            assert_eq!(j.result, Some(json!(i)));
        }
    });
    e.shutdown().unwrap();
}

#[test]
fn ultra_batched_stream_preserves_positions_and_replay() {
    let p = dir("ultra-stream");
    let cfg = Config {
        data_dir: Some(p),
        ..config()
    };
    let e = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = e.client();
    let mut ids = rt().block_on(async {
        assert!(c.watch_many(vec![]).is_err());
        assert!(c.watch_many(vec![0; 129]).is_err());
        let mut ids = Vec::new();
        let specs = (0..64)
            .map(|i| spec("stats", json!([i, 1]), Some(&format!("u{i}"))))
            .collect();
        for r in c.submit_many(specs).await.unwrap() {
            ids.push(r.unwrap().id);
        }
        ids.push(ids[4]);
        ids.push(u64::MAX);
        let mut seen = vec![false; ids.len()];
        let mut rx = c.watch_many(ids.clone()).unwrap();
        while let Some(r) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
            .await
            .unwrap()
        {
            assert!(!seen[r.index]);
            seen[r.index] = true;
            assert_eq!(r.id, ids[r.index]);
            if r.index == 65 {
                assert_eq!(r.outcome.unwrap_err().code, ErrorCode::NotFound);
            } else {
                let j = r.outcome.unwrap();
                assert_eq!(j.status, Status::Succeeded);
                assert_eq!(
                    j.result.unwrap()["sum"],
                    if r.index == 64 { 5 } else { r.index + 1 }
                );
            }
        }
        assert!(seen.iter().all(|v| *v));
        ids
    });
    e.shutdown().unwrap();
    ids.truncate(64);
    let e = Engine::start(cfg, builtin::registry()).unwrap();
    let c = e.client();
    rt().block_on(async {
        let mut rx = c.watch_many(ids).unwrap();
        let mut n = 0;
        while let Some(r) = rx.recv().await {
            let j = r.outcome.unwrap();
            assert_eq!(j.result.unwrap()["sum"], r.index + 1);
            n += 1;
        }
        assert_eq!(n, 64);
    });
    e.shutdown().unwrap();
}
#[test]
fn ultra_watch_limit_and_disconnect_cleanup() {
    let mut reg = builtin::registry();
    let released = Arc::new(AtomicBool::new(false));
    let release = released.clone();
    reg.register("slow-watch", Lane::Io, move |_, v| {
        while !release.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(2));
        }
        Ok(v)
    })
    .unwrap();
    let e = Engine::start(
        Config {
            max_waiters: 2,
            ..config()
        },
        reg,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let id = c
            .submit(spec("slow-watch", json!(1), None))
            .await
            .unwrap()
            .id;
        let mut rx = c.watch_many(vec![id, id, id]).unwrap();
        let excess = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(excess.index, 2);
        assert_eq!(excess.outcome.unwrap_err().code, ErrorCode::Overloaded);
        drop(rx);
        let until = Instant::now() + Duration::from_secs(4);
        while c.metrics().await.unwrap().waiting != 0 {
            assert!(Instant::now() < until);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        released.store(true, Ordering::Relaxed);
        assert_eq!(
            c.wait(id, Duration::from_secs(2))
                .await
                .unwrap()
                .unwrap()
                .result,
            Some(json!(1))
        );
    });
    e.shutdown().unwrap();
}
#[test]
fn ultra_http_watch_route_real() {
    let e = Engine::start(config(), builtin::registry()).unwrap();
    let c = e.client();
    let rt = rt();
    let id = rt
        .block_on(c.submit(spec("stats", json!([1, 2, 3]), None)))
        .unwrap()
        .id;
    let listener = rt
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let token = "local-watch-test-only-long-enough-12345";
    let h = rt.spawn(serve(
        listener,
        c,
        HttpConfig::new(token).unwrap(),
        stop.clone(),
    ));
    let body = format!("[{id},{id},0]");
    let req = format!(
        "POST /v1/jobs/watch HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let r = http_request(addr, &req);
    assert!(r.starts_with("HTTP/1.1 200"), "{r}");
    let v: Value = serde_json::from_str(r.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(v["pending"], 0);
    assert_eq!(v["items"][0]["job"]["result"]["sum"], 6);
    assert_eq!(v["items"][1]["id"], id);
    assert_eq!(v["items"][2]["state"], "error");
    stop.store(true, Ordering::Relaxed);
    rt.block_on(h).unwrap().unwrap();
    e.shutdown().unwrap();
}

#[test]
fn ultra_high_window_child() {
    let Some(p) = std::env::var_os("FLUX_TEST_ULTRA_CHILD") else {
        return;
    };
    let p = PathBuf::from(p);
    let mut reg = builtin::registry();
    reg.register("lease-crash", Lane::Cpu, |_, _| {
        std::thread::sleep(Duration::from_secs(60));
        Ok(json!(0))
    })
    .unwrap();
    let cfg = Config {
        data_dir: Some(p.clone()),
        cpu_workers: 1,
        max_payload_bytes: 512,
        max_result_bytes: 512,
        prefetch: 512,
        cpu_message_batch: 16,
        max_batch: 512,
        max_active: 640,
        wal_commit_events: 1536,
        wal_frame_events: 256,
        ..config()
    };
    let e = Engine::start(cfg, reg).unwrap();
    let c = e.client();
    rt().block_on(async {
        let early = c
            .submit(spec(
                "stats",
                json!([1, 2, 3]),
                Some("finished-before-kill"),
            ))
            .await
            .unwrap();
        let mut done = c.watch_many(vec![early.id]).unwrap();
        assert_eq!(
            done.recv().await.unwrap().outcome.unwrap().result.unwrap()["sum"],
            6
        );
        let specs = (0..512)
            .map(|i| spec("lease-crash", json!(i), Some(&format!("ultra-{i}"))))
            .collect();
        assert!(
            c.submit_many(specs)
                .await
                .unwrap()
                .iter()
                .all(Result::is_ok)
        );
        let deadline = Instant::now() + Duration::from_secs(10);
        while c.metrics().await.unwrap().running_cpu != 512 {
            assert!(Instant::now() < deadline);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        fs::write(p.join("ultra-ready"), b"committed").unwrap();
        tokio::time::sleep(Duration::from_secs(60)).await;
    });
    e.shutdown().unwrap();
}
#[test]
fn ultra_large_window_real_kill_and_stream_recovery() {
    let p = dir("ultra-kill");
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "ultra_high_window_child", "--nocapture"])
        .env("FLUX_TEST_ULTRA_CHILD", &p)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let until = Instant::now() + Duration::from_secs(12);
    while !p.join("ultra-ready").exists() {
        if child.try_wait().unwrap().is_some() || Instant::now() > until {
            let _ = child.kill();
            let _ = child.wait();
            panic!("no ACK marker");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let mut reg = builtin::registry();
    reg.register("lease-crash", Lane::Cpu, |_, v| Ok(v))
        .unwrap();
    let e = Engine::start(
        Config {
            data_dir: Some(p),
            cpu_workers: 1,
            max_payload_bytes: 512,
            max_result_bytes: 512,
            prefetch: 512,
            max_batch: 512,
            max_active: 640,
            wal_commit_events: 1536,
            wal_frame_events: 256,
            ..config()
        },
        reg,
    )
    .unwrap();
    let c = e.client();
    rt().block_on(async {
        let finished = c
            .submit(spec(
                "stats",
                json!([1, 2, 3]),
                Some("finished-before-kill"),
            ))
            .await
            .unwrap();
        assert!(finished.deduplicated);
        assert_eq!(c.job(finished.id).await.unwrap().result.unwrap()["sum"], 6);
        let specs = (0..512)
            .map(|i| spec("lease-crash", json!(i), Some(&format!("ultra-{i}"))))
            .collect();
        let ids = c
            .submit_many(specs)
            .await
            .unwrap()
            .into_iter()
            .map(|r| {
                let r = r.unwrap();
                assert!(r.deduplicated);
                r.id
            })
            .collect();
        let mut rx = c.watch_many(ids).unwrap();
        let mut seen = vec![false; 512];
        while let Some(r) = rx.recv().await {
            assert!(!seen[r.index]);
            seen[r.index] = true;
            let j = r.outcome.unwrap();
            assert_eq!(j.attempt, 2);
            assert_eq!(j.result, Some(json!(r.index)));
        }
        assert!(seen.iter().all(|x| *x));
        assert_eq!(c.metrics().await.unwrap().recovered, 512);
    });
    e.shutdown().unwrap();
}

#[test]
fn ultra_worker_packet_keeps_errors_and_payloads_independent() {
    let mut registry = builtin::registry();
    registry
        .register("per-item", Lane::Cpu, |_, v| {
            match v.as_u64().unwrap() % 7 {
                0 => Err(HandlerError::permanent("one bad item")),
                1 => panic!("one panic"),
                _ => Ok(v),
            }
        })
        .unwrap();
    let cfg = Config {
        prefetch: 64,
        cpu_message_batch: 16,
        max_batch: 128,
        data_dir: Some(dir("batch-errors")),
        ..config()
    };
    let e = Engine::start(cfg, registry).unwrap();
    let c = e.client();
    rt().block_on(async {
        let ids = c
            .submit_many((0..128).map(|i| spec("per-item", json!(i), None)).collect())
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.unwrap().id)
            .collect();
        let mut rx = c.watch_many(ids).unwrap();
        let mut seen = [false; 128];
        while let Some(r) = rx.recv().await {
            let j = r.outcome.unwrap();
            assert!(!seen[r.index]);
            seen[r.index] = true;
            if r.index % 7 < 2 {
                assert_eq!(j.status, Status::Failed);
            } else {
                assert_eq!(j.result, Some(json!(r.index)));
            }
        }
        assert!(seen.into_iter().all(|x| x));
        let m = c.metrics().await.unwrap();
        assert!(m.max_worker_message_jobs > 1);
        assert!(m.worker_messages < 128);
    });
    e.shutdown().unwrap();
}

#[test]
fn ultra_pacer_is_shared_and_legacy_store_is_refused() {
    assert!(AdmissionPacer::new(0, 128).is_err());
    let gate = AdmissionPacer::new(1000, 100).unwrap();
    let copy = gate.clone();
    rt().block_on(async {
        assert!(gate.admit(101).await.is_err());
        let start = Instant::now();
        gate.admit(40).await.unwrap();
        copy.admit(1).await.unwrap();
        assert!(start.elapsed() >= Duration::from_millis(40));
    });
    let p = dir("legacy");
    let data = p.join("engine.wal");
    std::fs::write(&data, b"FLUXWAL2").unwrap();
    let cfg = Config {
        data_dir: Some(p),
        ..config()
    };
    assert!(Engine::start(cfg, builtin::registry()).is_err());
    assert_eq!(std::fs::read(data).unwrap(), b"FLUXWAL2");
}

#[test]
fn million_archived_retention_compaction_and_old_wal_interop() {
    let p = dir("million-packed-interop");
    let mut cfg = config();
    cfg.data_dir = Some(p.clone());
    cfg.compact_after_bytes = 65536;
    cfg.max_wal_bytes = 16 * 1024 * 1024;
    cfg.compact_retained = false;
    let first = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = first.client();
    let jobs = rt().block_on(async {
        let mut jobs = Vec::new();
        for i in 0..240 {
            let s = spec("stats", json!([i, 2, 3]), Some(&format!("packed-{i}")));
            let r = c.submit(s).await.unwrap();
            jobs.push(terminal(&c, r.id).await);
        }
        assert_eq!(c.metrics().await.unwrap().archived_records, 0);
        jobs
    });
    first.shutdown().unwrap();
    cfg.compact_retained = true;
    let second = Engine::start(cfg.clone(), builtin::registry()).unwrap();
    let c = second.client();
    rt().block_on(async {
        let m = c.metrics().await.unwrap();
        assert_eq!(m.retained, 240);
        assert_eq!(m.archived_records, 240);
        assert!(m.archive_bytes > 0);
        for j in &jobs {
            let got = c.job(j.id).await.unwrap();
            assert_eq!(
                serde_json::to_vec(&got).unwrap(),
                serde_json::to_vec(j).unwrap()
            );
            let same = c.submit(j.spec.clone()).await.unwrap();
            assert_eq!(same.id, j.id);
            assert!(same.deduplicated);
        }
        let mut changed = jobs[0].spec.clone();
        changed.payload = json!([9]);
        assert_eq!(
            c.submit(changed).await.unwrap_err().code,
            ErrorCode::Conflict
        );
        for i in 240..480 {
            let s = spec("stats", json!([i, 2, 3]), Some(&format!("packed-{i}")));
            let r = c.submit(s).await.unwrap();
            terminal(&c, r.id).await;
        }
        assert_eq!(c.metrics().await.unwrap().archived_records, 480);
    });
    second.shutdown().unwrap();
    cfg.compact_retained = false;
    let third = Engine::start(cfg, builtin::registry()).unwrap();
    let c = third.client();
    rt().block_on(async {
        assert_eq!(c.metrics().await.unwrap().retained, 480);
        assert_eq!(c.metrics().await.unwrap().archived_records, 0);
        for j in jobs {
            assert_eq!(
                serde_json::to_vec(&c.job(j.id).await.unwrap()).unwrap(),
                serde_json::to_vec(&j).unwrap()
            );
        }
    });
    third.shutdown().unwrap();
    fs::remove_dir_all(p).unwrap();
}
