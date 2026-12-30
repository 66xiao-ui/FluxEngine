//! Minimal bounded HTTP/1.1 integration transport. No TLS, proxy features or chunked bodies.
use crate::{Client, EngineResult, Error, ErrorCode, JobSpec};
use serde::Serialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    time::timeout,
};

#[derive(Clone)]
pub struct HttpConfig {
    token_hash: [u8; 32],
    ingress: Option<Arc<Mutex<JobBudget>>>,
    pub max_connections: usize,
    pub max_body: usize,
    pub io_timeout: Duration,
    pub command_timeout: Duration,
}
impl HttpConfig {
    pub fn new(token: &str) -> io::Result<Self> {
        if token.len() < 32 || token.len() > 256 || !token.bytes().all(|b| b.is_ascii_graphic()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "token must be 32..256 printable non-space ASCII characters",
            ));
        }
        Ok(Self {
            token_hash: Sha256::digest(token.as_bytes()).into(),
            ingress: None,
            max_connections: 128,
            max_body: 256 * 1024,
            io_timeout: Duration::from_secs(5),
            command_timeout: Duration::from_secs(2),
        })
    }
    /// Enable a nonblocking per-listener budget across all authenticated HTTP submit routes.
    /// One token means one logical job; reads, waits, health and metrics do not spend tokens.
    pub fn set_ingress_limit(&mut self, rate: u64, burst: usize) -> io::Result<()> {
        if rate == 0 || rate > 2_000_000 || !(1..=65_536).contains(&burst) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "HTTP ingress: rate must be 1..2000000, burst 1..65536",
            ));
        }
        self.ingress = Some(Arc::new(Mutex::new(JobBudget::new(
            rate,
            burst,
            Instant::now(),
        ))));
        Ok(())
    }
    fn admit(&self, jobs: usize) -> Result<(), Response> {
        let Some(budget) = &self.ingress else {
            return Ok(());
        };
        let mut b = budget
            .lock()
            .map_err(|_| Response::error(503, "admission unavailable"))?;
        if jobs as u128 > b.capacity / TOKEN {
            return Err(Response::error(
                400,
                "submission exceeds the configured burst limit; split the batch before sending",
            ));
        }
        if !b.admit(jobs, Instant::now()) {
            return Err(Response::error(
                429,
                "HTTP submission budget exhausted; no job in this request was submitted",
            ));
        }
        Ok(())
    }
    fn auth(&self, token: &str) -> bool {
        let Some(t) = token.strip_prefix("Bearer ") else {
            return false;
        };
        let hash: [u8; 32] = Sha256::digest(t.as_bytes()).into();
        self.token_hash
            .iter()
            .zip(hash)
            .fold(0u8, |acc, (a, b)| acc | (a ^ b))
            == 0
    }
}
const TOKEN: u128 = 1_000_000_000;
struct JobBudget {
    rate: u64,
    capacity: u128,
    remaining: u128,
    last: Instant,
}
impl JobBudget {
    fn new(rate: u64, burst: usize, now: Instant) -> Self {
        let capacity = burst as u128 * TOKEN;
        Self {
            rate,
            capacity,
            remaining: capacity,
            last: now,
        }
    }
    fn admit(&mut self, n: usize, now: Instant) -> bool {
        let elapsed = now.saturating_duration_since(self.last).as_nanos();
        self.last = now;
        self.remaining = self
            .remaining
            .saturating_add(elapsed.saturating_mul(self.rate as u128))
            .min(self.capacity);
        let cost = (n as u128).saturating_mul(TOKEN);
        if self.remaining < cost {
            return false;
        }
        self.remaining -= cost;
        true
    }
}

pub async fn serve(
    listener: TcpListener,
    client: Client,
    cfg: HttpConfig,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    if !(1..=4096).contains(&cfg.max_connections)
        || !(1024..=4 * 1024 * 1024).contains(&cfg.max_body)
        || cfg.io_timeout.is_zero()
        || cfg.command_timeout.is_zero()
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid HTTP config",
        ));
    }
    let cfg = Arc::new(cfg);
    let slots = Arc::new(Semaphore::new(cfg.max_connections));
    while !stop.load(Ordering::Relaxed) {
        if let Ok(accepted) = timeout(Duration::from_millis(100), listener.accept()).await {
            let (socket, _) = accepted?;
            let permit = match slots.clone().try_acquire_owned() {
                Ok(p) => p,
                Err(_) => {
                    drop(socket);
                    continue;
                }
            };
            let c = client.clone();
            let cfg = cfg.clone();
            let stop = stop.clone();
            tokio::spawn(async move {
                let _permit = permit;
                let _ = connection(socket, c, cfg, stop).await;
            });
        }
    }
    // Existing requests get a bounded grace period. No new requests accepted.
    let _ = timeout(
        cfg.io_timeout + cfg.command_timeout + cfg.io_timeout + Duration::from_secs(6),
        slots.acquire_many(cfg.max_connections as u32),
    )
    .await;
    Ok(())
}
const HEADER_MAX: usize = 8192;
struct Request {
    method: String,
    path: String,
    auth: String,
    content_type: Option<String>,
    body: Vec<u8>,
    close: bool,
}
struct Response {
    code: u16,
    body: Vec<u8>,
}
impl Response {
    fn json(code: u16, data: impl Serialize) -> Self {
        Self {
            code,
            body: serde_json::to_vec(&data)
                .unwrap_or_else(|_| b"{\"error\":\"serialization\"}".to_vec()),
        }
    }
    fn error(code: u16, message: &str) -> Self {
        Self::json(code, json!({"error":message}))
    }
}
fn outcome<T: Serialize>(r: EngineResult<T>, ok: u16) -> Response {
    match r {
        Ok(v) => Response::json(ok, v),
        Err(e) => api_error(e),
    }
}
fn api_error(e: Error) -> Response {
    let code = match e.code {
        ErrorCode::Invalid => 400,
        ErrorCode::Overloaded => 429,
        ErrorCode::Conflict => 409,
        ErrorCode::NotFound => 404,
        ErrorCode::Unavailable => 503,
    };
    Response::json(code, e)
}
async fn connection(
    mut socket: TcpStream,
    client: Client,
    cfg: Arc<HttpConfig>,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let mut buffer = Vec::with_capacity(4096);
    // Bound per-connection lifetime in requests, including keep-alive and pipelines.
    for i in 0..128 {
        if stop.load(Ordering::Relaxed) {
            return Ok(());
        }
        let read = timeout(
            cfg.io_timeout,
            request(&mut socket, &mut buffer, cfg.max_body),
        )
        .await;
        let req = match read {
            Err(_) => return Ok(()),
            Ok(Ok(Some(r))) => r,
            Ok(Ok(None)) => return Ok(()),
            Ok(Err(r)) => {
                let _ = timeout(cfg.io_timeout, write_response(&mut socket, r, true)).await;
                return Ok(());
            }
        };
        let close = req.close || i == 127;
        let route_timeout = if req.path == "/v1/jobs/run" {
            cfg.command_timeout + Duration::from_millis(1200)
        } else if req.path.ends_with("/wait") {
            Duration::from_secs(6)
        } else {
            cfg.command_timeout
        };
        let reply = match timeout(route_timeout, route(req, &client, &cfg)).await {
            Ok(r) => r,
            Err(_) => Response::error(
                503,
                "request timed out; submission outcome unknown, retry with original idempotency key",
            ),
        };
        match timeout(cfg.io_timeout, write_response(&mut socket, reply, close)).await {
            Ok(r) => r?,
            Err(_) => return Ok(()),
        }
        if close {
            return Ok(());
        }
    }
    Ok(())
}
async fn request(
    socket: &mut TcpStream,
    buffer: &mut Vec<u8>,
    max_body: usize,
) -> Result<Option<Request>, Response> {
    let boundary = loop {
        if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
            if pos + 4 > HEADER_MAX {
                return Err(Response::error(431, "headers too large"));
            }
            break pos + 4;
        }
        if buffer.len() >= HEADER_MAX {
            return Err(Response::error(431, "headers too large"));
        }
        let mut chunk = [0; 4096];
        let read = socket
            .read(&mut chunk)
            .await
            .map_err(|_| Response::error(400, "read error"))?;
        if read == 0 {
            return if buffer.is_empty() {
                Ok(None)
            } else {
                Err(Response::error(400, "incomplete headers"))
            };
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let raw = std::str::from_utf8(&buffer[..boundary - 4])
        .map_err(|_| Response::error(400, "invalid header encoding"))?;
    let mut rows = raw.split("\r\n");
    let start = rows.next().unwrap_or("");
    let words: Vec<_> = start.split(' ').collect();
    if words.len() != 3
        || words[2] != "HTTP/1.1"
        || !matches!(words[0], "GET" | "POST")
        || !words[1].starts_with('/')
        || words[1].len() > 256
        || words[1].contains(['?', '#', '%', '\\'])
        || !words[1].bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(Response::error(
            400,
            "only simple HTTP/1.1 GET/POST origin-form requests are supported",
        ));
    }
    let method = words[0].to_owned();
    let path = words[1].to_owned();
    let mut auth = None;
    let mut length = None;
    let mut host = None;
    let mut close = false;
    let mut ctype = None;
    for row in rows {
        let (name, value) = row
            .split_once(':')
            .ok_or_else(|| Response::error(400, "malformed header"))?;
        if name.is_empty()
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            || !value.bytes().all(|b| b == b'\t' || (32..=126).contains(&b))
        {
            return Err(Response::error(400, "invalid header"));
        }
        let v = value.trim();
        if name.eq_ignore_ascii_case("content-length") {
            if length.is_some() || v.is_empty() || !v.bytes().all(|b| b.is_ascii_digit()) {
                return Err(Response::error(400, "invalid or duplicate content-length"));
            }
            length = Some(
                v.parse::<usize>()
                    .map_err(|_| Response::error(413, "body too large"))?,
            );
        } else if name.eq_ignore_ascii_case("transfer-encoding")
            || name.eq_ignore_ascii_case("expect")
            || name.eq_ignore_ascii_case("upgrade")
        {
            return Err(Response::error(
                400,
                "unsupported transfer encoding/expect/upgrade",
            ));
        } else if name.eq_ignore_ascii_case("authorization") {
            if auth.replace(v.to_owned()).is_some() {
                return Err(Response::error(400, "duplicate authorization"));
            }
        } else if name.eq_ignore_ascii_case("host") {
            if v.is_empty() || host.replace(v).is_some() {
                return Err(Response::error(400, "invalid or duplicate host"));
            }
        } else if name.eq_ignore_ascii_case("content-type") {
            if ctype.replace(v.to_owned()).is_some() {
                return Err(Response::error(400, "duplicate content-type"));
            }
        } else if name.eq_ignore_ascii_case("connection") {
            close |= v.split(',').any(|x| x.trim().eq_ignore_ascii_case("close"));
        }
    }
    if host.is_none() {
        return Err(Response::error(400, "host required"));
    }
    if method == "POST" && length.is_none() {
        return Err(Response::error(411, "content-length required"));
    }
    let len = length.unwrap_or(0);
    if len > max_body {
        return Err(Response::error(413, "body too large"));
    }
    if method == "GET" && len != 0 {
        return Err(Response::error(400, "GET body not supported"));
    }
    let total = boundary + len;
    while buffer.len() < total {
        let mut chunk = [0; 4096];
        let limit = (total - buffer.len()).min(chunk.len());
        let read = socket
            .read(&mut chunk[..limit])
            .await
            .map_err(|_| Response::error(400, "read error"))?;
        if read == 0 {
            return Err(Response::error(400, "incomplete body"));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
    let body = buffer[boundary..total].to_vec();
    buffer.drain(..total);
    Ok(Some(Request {
        method,
        path,
        auth: auth.unwrap_or_default(),
        content_type: ctype,
        body,
        close,
    }))
}
fn is_json(req: &Request) -> bool {
    req.content_type.as_deref().is_some_and(|s| {
        s.split(';')
            .next()
            .unwrap_or("")
            .trim()
            .eq_ignore_ascii_case("application/json")
    })
}
async fn route(req: Request, client: &Client, cfg: &HttpConfig) -> Response {
    if req.method == "GET" && req.path == "/health" {
        return match client.metrics().await {
            Ok(_) => Response::json(200, json!({"status":"ok"})),
            Err(_) => Response::error(503, "engine unavailable or busy"),
        };
    }
    if !cfg.auth(&req.auth) {
        return Response::error(401, "unauthorized");
    }
    match (req.method.as_str(), req.path.as_str()) {
        ("POST", "/v1/jobs") => {
            if !is_json(&req) {
                return Response::error(415, "application/json required");
            }
            match serde_json::from_slice::<JobSpec>(&req.body) {
                Ok(s) => match cfg.admit(1) {
                    Ok(()) => outcome(client.submit(s).await, 202),
                    Err(r) => r,
                },
                Err(_) => Response::error(400, "invalid job JSON"),
            }
        }
        ("POST", "/v1/jobs/run") => {
            if !is_json(&req) {
                return Response::error(415, "application/json required");
            }
            let spec = match serde_json::from_slice::<JobSpec>(&req.body) {
                Ok(s) => s,
                Err(_) => return Response::error(400, "invalid job JSON"),
            };
            if let Err(r) = cfg.admit(1) {
                return r;
            }
            let receipt = match timeout(cfg.command_timeout, client.submit(spec)).await {
                Ok(Ok(r)) => r,
                Ok(Err(e)) => return api_error(e),
                Err(_) => {
                    return Response::error(
                        503,
                        "submission timed out; outcome unknown, retry with original idempotency key",
                    );
                }
            };
            match client.wait(receipt.id, Duration::from_secs(1)).await {
                Ok(Some(job)) => Response::json(200, json!({"receipt":receipt,"job":job})),
                Ok(None) => Response::json(202, json!({"receipt":receipt,"status":"pending"})),
                Err(e) => Response::json(
                    202,
                    json!({"receipt":receipt,"status":"pending","wait_error":e}),
                ),
            }
        }
        ("POST", "/v1/jobs/watch") => {
            if !is_json(&req) {
                return Response::error(415, "application/json required");
            }
            let ids = match serde_json::from_slice::<Vec<u64>>(&req.body) {
                Ok(ids) if !ids.is_empty() && ids.len() <= client.http_watch_limit => ids,
                _ => {
                    return Response::error(
                        400,
                        "expected nonempty ID array within HTTP watch limit",
                    );
                }
            };
            let mut items: Vec<_> = ids
                .iter()
                .map(|id| json!({"id":id,"state":"pending"}))
                .collect();
            let mut rx = match client.watch_many(ids) {
                Ok(rx) => rx,
                Err(e) => return api_error(e),
            };
            let mut pending = items.len();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
            while pending > 0 {
                match tokio::time::timeout_at(deadline, rx.recv()).await {
                    Ok(Some(r)) => {
                        items[r.index] = match r.outcome {
                            Ok(j) => json!({"id":r.id,"state":"ready","job":j}),
                            Err(e) => json!({"id":r.id,"state":"error","error":e}),
                        };
                        pending -= 1;
                    }
                    Ok(None) => return Response::error(503, "engine stopped; retry original IDs"),
                    Err(_) => break,
                }
            }
            Response::json(
                if pending == 0 { 200 } else { 202 },
                json!({"items":items,"pending":pending}),
            )
        }
        ("POST", "/v1/jobs/batch") => {
            if !is_json(&req) {
                return Response::error(415, "application/json required");
            }
            match serde_json::from_slice::<Vec<JobSpec>>(&req.body) {
                Ok(s) => match cfg.admit(s.len()) {
                    Ok(()) => outcome(client.submit_many(s).await, 202),
                    Err(r) => r,
                },
                Err(_) => Response::error(400, "invalid job array"),
            }
        }
        ("GET", "/v1/metrics") => outcome(client.metrics().await, 200),
        (m, p) if p.starts_with("/v1/jobs/") => {
            let tail = &p[9..];
            let (id, action) = if let Some(s) = tail.strip_suffix("/cancel") {
                (s, "cancel")
            } else if let Some(s) = tail.strip_suffix("/wait") {
                (s, "wait")
            } else {
                (tail, "get")
            };
            if id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()) {
                return Response::error(404, "not found");
            }
            let Ok(id) = id.parse::<u64>() else {
                return Response::error(404, "not found");
            };
            match (m, action) {
                ("GET", "get") => outcome(client.job(id).await, 200),
                ("GET", "wait") => match client.wait(id, Duration::from_secs(5)).await {
                    Ok(Some(job)) => Response::json(200, job),
                    Ok(None) => Response::json(202, json!({"id":id,"status":"pending"})),
                    Err(e) => api_error(e),
                },
                ("POST", "cancel") if req.body.is_empty() => outcome(client.cancel(id).await, 200),
                _ => Response::error(405, "method not allowed"),
            }
        }
        _ => Response::error(404, "not found"),
    }
}
async fn write_response(socket: &mut TcpStream, r: Response, close: bool) -> io::Result<()> {
    let reason = match r.code {
        200 => "OK",
        202 => "Accepted",
        400 => "Bad Request",
        401 => "Unauthorized",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        411 => "Length Required",
        413 => "Payload Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        503 => "Service Unavailable",
        _ => "Error",
    };
    let header = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nConnection: {}\r\n{}\r\n",
        r.code,
        reason,
        r.body.len(),
        if close { "close" } else { "keep-alive" },
        if r.code == 401 {
            "WWW-Authenticate: Bearer\r\n"
        } else if r.code == 429 {
            "Retry-After: 1\r\n"
        } else {
            ""
        }
    );
    socket.write_all(header.as_bytes()).await?;
    socket.write_all(&r.body).await?;
    socket.flush().await
}

#[cfg(test)]
mod ingress_tests {
    use super::*;
    #[test]
    fn logical_jobs_consume_one_shared_nonblocking_bucket() {
        let t = Instant::now();
        let mut b = JobBudget::new(2, 3, t);
        assert!(b.admit(3, t));
        assert!(!b.admit(1, t));
        assert!(!b.admit(1, t + Duration::from_millis(499)));
        assert!(b.admit(1, t + Duration::from_millis(500)));
        assert!(b.admit(3, t + Duration::from_secs(90)));
        assert!(!b.admit(1, t + Duration::from_secs(90)));
    }
}
