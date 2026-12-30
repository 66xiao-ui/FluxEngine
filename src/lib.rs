//! Flux Engine: bounded, durable, shard-aware general purpose work execution.
use crossbeam_channel::{Receiver, Sender, TrySendError, bounded, select};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, VecDeque},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;

mod archive;
pub mod builtin;
pub mod http;
mod wal;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    Cpu,
    Io,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Queued,
    Running,
    Succeeded,
    Failed,
    Cancelled,
}
impl Status {
    pub fn terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct JobSpec {
    pub kind: String,
    pub payload: Value,
    #[serde(default)]
    pub shard_key: String,
    #[serde(default)]
    pub idempotency_key: Option<String>,
    #[serde(default = "default_attempts")]
    pub max_attempts: u32,
}
fn default_attempts() -> u32 {
    3
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: u64,
    pub spec: JobSpec,
    pub status: Status,
    pub attempt: u32,
    pub lane: Lane,
    pub shard: usize,
    pub submitted_ms: u64,
    pub updated_ms: u64,
    pub available_ms: u64,
    pub result: Option<Value>,
    pub error: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receipt {
    pub id: u64,
    pub deduplicated: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Invalid,
    Overloaded,
    Conflict,
    NotFound,
    Unavailable,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Error {
    pub code: ErrorCode,
    pub message: String,
}
impl Error {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
    fn unavailable() -> Self {
        Self::new(
            ErrorCode::Unavailable,
            "engine is stopped or storage unavailable; submission outcome may be unknown",
        )
    }
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}
impl std::error::Error for Error {}
pub type EngineResult<T> = Result<T, Error>;

#[derive(Debug, Clone)]
pub struct Config {
    pub shards: usize,
    pub cpu_workers: usize,
    pub io_workers: usize,
    /// Bounded leases per CPU worker (IO is capped at 2). One is strict handoff.
    pub prefetch: usize,
    /// Opt-in short CPU tasks only: maximum results per inter-thread transfer.
    /// 1 preserves ordinary per-job scheduling. IO and low load always pass single jobs.
    pub cpu_message_batch: usize,
    pub command_capacity: usize,
    pub max_waiters: usize,
    pub max_active: usize,
    pub max_records: usize,
    /// Explicit conservative retained-data configuration budget; defaults to 4 GiB.
    pub resident_budget_bytes: u64,
    /// Keep completed records losslessly packed in memory, with the same retention and lookup contract.
    pub compact_retained: bool,
    pub max_payload_bytes: usize,
    pub max_result_bytes: usize,
    pub max_batch: usize,
    /// Independent bounded worker lease batch; zero uses max_batch.
    pub max_dispatch_jobs: usize,
    /// Bounded WAL group event target (also limited by conservative byte budget).
    pub wal_commit_events: usize,
    pub wal_frame_events: usize,
    pub wal_fold_new: bool,
    pub retention: Duration,
    pub retry_base: Duration,
    pub retry_max: Duration,
    /// None means ephemeral memory mode. A path enables a synced WAL.
    pub data_dir: Option<PathBuf>,
    pub compact_after_bytes: u64,
    pub max_wal_bytes: u64,
}
impl Default for Config {
    fn default() -> Self {
        let cpus = thread::available_parallelism().map_or(4, |x| x.get());
        Self {
            shards: 64,
            cpu_workers: cpus.clamp(1, 16),
            io_workers: 8,
            prefetch: 8,
            cpu_message_batch: 1,
            command_capacity: 256,
            max_waiters: 1024,
            max_active: 4096,
            max_records: 8192,
            resident_budget_bytes: 4 * 1024 * 1024 * 1024,
            compact_retained: true,
            max_payload_bytes: 16 * 1024,
            max_result_bytes: 16 * 1024,
            max_batch: 128,
            max_dispatch_jobs: 0,
            wal_commit_events: 512,
            wal_frame_events: 128,
            wal_fold_new: true,
            retention: Duration::from_secs(3600),
            retry_base: Duration::from_millis(100),
            retry_max: Duration::from_secs(30),
            data_dir: None,
            compact_after_bytes: 64 * 1024 * 1024,
            max_wal_bytes: 1024 * 1024 * 1024,
        }
    }
}
impl Config {
    fn validate(&self) -> EngineResult<()> {
        if !(1..=1024).contains(&self.shards)
            || !(1..=128).contains(&self.cpu_workers)
            || !(1..=128).contains(&self.io_workers)
            || !(1..=512).contains(&self.prefetch)
            || !(1..=32).contains(&self.cpu_message_batch)
            || !(1..=65536).contains(&self.command_capacity)
            || !(1..=65536).contains(&self.max_waiters)
            || !(1..=512).contains(&self.max_batch)
            || self.max_dispatch_jobs > 2048
            || !(1..=2048).contains(&self.wal_commit_events)
            || !(1..=256).contains(&self.wal_frame_events)
            || self.max_active == 0
            || (self.command_capacity as u128) * (command_bytes(self) as u128)
                > 512 * 1024 * 1024u128
            || self.max_records < self.max_active
            || self.max_records > 1_000_000
            || !(1..=8 * 1024 * 1024 * 1024u64).contains(&self.resident_budget_bytes)
            || !(256..=1024 * 1024).contains(&self.max_payload_bytes)
            || !(256..=1024 * 1024).contains(&self.max_result_bytes)
            || self.retention.is_zero()
            || self.retry_base.is_zero()
            || self.retry_max < self.retry_base
            || self.retry_max > Duration::from_secs(86400)
            || self.compact_after_bytes < 1024
            || self.max_wal_bytes < self.compact_after_bytes
            || self.max_wal_bytes > 64 * 1024 * 1024 * 1024
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid engine configuration",
            ));
        }
        // Prevent a malicious/accidental configuration allocating unbounded retained data.
        if (self.max_records as u128)
            * ((self.max_payload_bytes + self.max_result_bytes + 4096) as u128)
            > self.resident_budget_bytes as u128
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "configured maximum resident data exceeds resident_budget_bytes",
            ));
        }
        Ok(())
    }
}
#[derive(Debug, Clone, Copy)]
pub struct Context {
    pub job_id: u64,
    pub attempt: u32,
}
#[derive(Debug, Clone)]
pub struct HandlerError {
    pub message: String,
    pub retryable: bool,
}
impl HandlerError {
    pub fn retry(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: true,
        }
    }
    pub fn permanent(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retryable: false,
        }
    }
}
pub type HandlerFn = dyn Fn(Context, Value) -> Result<Value, HandlerError> + Send + Sync + 'static;
#[derive(Clone)]
struct Handler {
    lane: Lane,
    f: Arc<HandlerFn>,
}
#[derive(Default, Clone)]
pub struct Registry {
    map: HashMap<String, Handler>,
}
impl Registry {
    pub fn register<F>(&mut self, name: &str, lane: Lane, f: F) -> EngineResult<()>
    where
        F: Fn(Context, Value) -> Result<Value, HandlerError> + Send + Sync + 'static,
    {
        if !valid_name(name) || self.map.contains_key(name) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid or duplicate handler name",
            ));
        }
        self.map.insert(
            name.into(),
            Handler {
                lane,
                f: Arc::new(f),
            },
        );
        Ok(())
    }
    pub fn kinds(&self) -> Vec<String> {
        let mut v: Vec<_> = self.map.keys().cloned().collect();
        v.sort();
        v
    }
}
fn valid_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
}
fn millis(d: Duration) -> u64 {
    d.as_millis().min(u64::MAX as u128) as u64
}
/// Stable FNV-1a: deterministic across processes, not a security hash.
fn shard_of(key: &str, shards: usize) -> usize {
    let mut h = 0xcbf29ce484222325u64;
    for b in key.bytes() {
        h = (h ^ u64::from(b)).wrapping_mul(0x100000001b3);
    }
    (h % shards as u64) as usize
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Metrics {
    pub active: usize,
    pub retained: usize,
    pub archived_records: usize,
    pub archive_bytes: usize,
    pub queued: usize,
    pub waiting: usize,
    pub peak_active: usize,
    pub peak_leased: usize,
    pub peak_waiting: usize,
    pub running_cpu: usize,
    pub running_io: usize,
    pub accepted: u64,
    pub deduplicated: u64,
    pub rejected: u64,
    pub completed: u64,
    pub failed: u64,
    pub retried: u64,
    pub cancelled: u64,
    pub recovered: u64,
    pub wal_commits: u64,
    pub wal_events_written: u64,
    pub wal_folded_events: u64,
    pub wal_group_max: usize,
    pub wal_encode_ns: u64,
    pub wal_write_ns: u64,
    pub wal_sync_ns: u64,
    pub wal_bytes: u64,
    pub compactions: u64,
    pub dispatch_batches: u64,
    pub worker_messages: u64,
    pub max_worker_message_jobs: usize,
    pub max_dispatch_batch: usize,
    pub observed_queue_wait_ms_sum: u64,
    pub max_queue_wait_ms: u64,
}
/// A terminal result for a position in a bounded watch request (including duplicate IDs).
#[derive(Debug)]
pub struct WatchedJob {
    pub index: usize,
    pub id: u64,
    pub outcome: EngineResult<Job>,
}
type WatchTx = tokio::sync::mpsc::Sender<WatchedJob>;
enum Target {
    One(oneshot::Sender<EngineResult<Job>>),
    Many { index: usize, id: u64, tx: WatchTx },
}
impl Target {
    fn is_closed(&self) -> bool {
        match self {
            Self::One(tx) => tx.is_closed(),
            Self::Many { tx, .. } => tx.is_closed(),
        }
    }
    fn emit(self, outcome: EngineResult<Job>) {
        match self {
            Self::One(tx) => {
                let _ = tx.send(outcome);
            }
            Self::Many { index, id, tx } => {
                // Capacity == original number of slots. Every position gets at most one send.
                // The receiver may drop voluntarily; no actor blocking or unbounded transport.
                if let Err(tokio::sync::mpsc::error::TrySendError::Full(_)) =
                    tx.try_send(WatchedJob { index, id, outcome })
                {
                    unreachable!("watch slot sent more than once");
                }
            }
        }
    }
}
enum Command {
    Submit(Vec<JobSpec>, oneshot::Sender<Vec<EngineResult<Receipt>>>),
    Get(u64, oneshot::Sender<EngineResult<Job>>),
    Wait(u64, oneshot::Sender<EngineResult<Job>>),
    Watch(Vec<u64>, WatchTx),
    Cancel(u64, oneshot::Sender<EngineResult<Job>>),
    Metrics(oneshot::Sender<Metrics>),
    Shutdown(oneshot::Sender<()>),
}
#[derive(Clone)]
pub struct Client {
    tx: Sender<Command>,
    max_batch: usize,
    max_command_bytes: usize,
    http_watch_limit: usize,
    watch_limit: usize,
    stop: Arc<AtomicBool>,
}
impl Client {
    fn send(&self, c: Command) -> EngineResult<()> {
        if self.stop.load(Ordering::Acquire) {
            return Err(Error::unavailable());
        }
        self.tx.try_send(c).map_err(|e| match e {
            TrySendError::Full(_) => Error::new(
                ErrorCode::Overloaded,
                "command queue full; retry with backoff",
            ),
            TrySendError::Disconnected(_) => Error::unavailable(),
        })
    }
    pub async fn submit(&self, spec: JobSpec) -> EngineResult<Receipt> {
        self.submit_many(vec![spec])
            .await?
            .pop()
            .ok_or_else(Error::unavailable)?
    }
    pub async fn submit_many(
        &self,
        specs: Vec<JobSpec>,
    ) -> EngineResult<Vec<EngineResult<Receipt>>> {
        if specs.is_empty() || specs.len() > self.max_batch {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid submission batch size",
            ));
        }
        if serde_json::to_vec(&specs).map_or(true, |v| v.len() > self.max_command_bytes) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "submission exceeds command byte limit",
            ));
        }
        let (tx, rx) = oneshot::channel();
        self.send(Command::Submit(specs, tx))?;
        rx.await.map_err(|_| Error::unavailable())
    }
    pub async fn job(&self, id: u64) -> EngineResult<Job> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Get(id, tx))?;
        rx.await.map_err(|_| Error::unavailable())?
    }
    /// Event-driven terminal result. None is a timeout (not a task failure).
    pub async fn wait(&self, id: u64, deadline: Duration) -> EngineResult<Option<Job>> {
        if deadline.is_zero() || deadline > Duration::from_secs(30) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "wait timeout must be 1ms..30s",
            ));
        }
        let (tx, rx) = oneshot::channel();
        self.send(Command::Wait(id, tx))?;
        match tokio::time::timeout(deadline, rx).await {
            Ok(Ok(r)) => r.map(Some),
            Ok(Err(_)) => Err(Error::unavailable()),
            Err(_) => Ok(None),
        }
    }
    /// Register up to max_batch independent completions using one scheduler command.
    /// The returned stream emits exactly one (possibly error) per position unless stopped;
    /// if it closes early, retry missing IDs via job()/wait(). Drop to unsubscribe.
    /// Submission/ACK and execution semantics are unchanged; this does not submit jobs.
    pub fn watch_many(
        &self,
        ids: Vec<u64>,
    ) -> EngineResult<tokio::sync::mpsc::Receiver<WatchedJob>> {
        if ids.is_empty() || ids.len() > self.watch_limit {
            return Err(Error::new(ErrorCode::Invalid, "invalid watch batch size"));
        }
        let (tx, rx) = tokio::sync::mpsc::channel(ids.len());
        self.send(Command::Watch(ids, tx))?;
        Ok(rx)
    }
    pub async fn cancel(&self, id: u64) -> EngineResult<Job> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Cancel(id, tx))?;
        rx.await.map_err(|_| Error::unavailable())?
    }
    pub async fn metrics(&self) -> EngineResult<Metrics> {
        let (tx, rx) = oneshot::channel();
        self.send(Command::Metrics(tx))?;
        rx.await.map_err(|_| Error::unavailable())
    }
}
/// Optional per-gateway pacing for co-tenants. A clone shares exactly the same budget.
#[derive(Clone)]
pub struct AdmissionPacer {
    next: Arc<tokio::sync::Mutex<tokio::time::Instant>>,
    rate: u64,
    max_batch: usize,
}
impl AdmissionPacer {
    pub fn new(jobs_per_second: u64, max_batch: usize) -> EngineResult<Self> {
        if !(1..=1_000_000_000).contains(&jobs_per_second) || !(1..=512).contains(&max_batch) {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid pacing rate or maximum batch",
            ));
        }
        Ok(Self {
            next: Arc::new(tokio::sync::Mutex::new(tokio::time::Instant::now())),
            rate: jobs_per_second,
            max_batch,
        })
    }
    /// Space starts by previous batch size/rate. One bounded initial batch may start immediately.
    /// Call outside the engine before submit; cancellation while waiting consumes no slot.
    pub async fn admit(&self, n: usize) -> EngineResult<()> {
        if n == 0 || n > self.max_batch {
            return Err(Error::new(ErrorCode::Invalid, "invalid paced batch size"));
        }
        let mut next = self.next.lock().await;
        if *next > tokio::time::Instant::now() {
            tokio::time::sleep_until(*next).await;
        }
        let step = (n as u64 * 1_000_000_000).div_ceil(self.rate);
        *next = tokio::time::Instant::now() + Duration::from_nanos(step);
        Ok(())
    }
}
pub struct Engine {
    client: Client,
    join: Option<JoinHandle<Result<(), String>>>,
}
impl Engine {
    pub fn start(cfg: Config, registry: Registry) -> EngineResult<Self> {
        cfg.validate()?;
        if registry.map.is_empty() {
            return Err(Error::new(ErrorCode::Invalid, "empty registry"));
        }
        let (tx, rx) = bounded(cfg.command_capacity);
        let (ready_tx, ready_rx) = bounded(1);
        let max_batch = cfg.max_batch;
        let max_command_bytes = command_bytes(&cfg);
        let watch_limit = (8 * 1024 * 1024 / (cfg.max_payload_bytes + cfg.max_result_bytes + 6144))
            .clamp(1, max_batch);
        let http_watch_limit = (1024 * 1024
            / (cfg.max_payload_bytes + cfg.max_result_bytes + 6144))
            .clamp(1, 32)
            .min(max_batch);
        let stop = Arc::new(AtomicBool::new(false));
        let actor_stop = stop.clone();
        let join = thread::Builder::new()
            .name("flux-scheduler".into())
            .spawn(move || {
                let mut actor = match Actor::new(cfg, registry) {
                    Ok(a) => {
                        let _ = ready_tx.send(Ok(()));
                        a
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(e.clone()));
                        return Err(e);
                    }
                };
                actor.run(rx, actor_stop)
            })
            .map_err(|e| Error::new(ErrorCode::Unavailable, e.to_string()))?;
        match ready_rx.recv() {
            Ok(Ok(())) => Ok(Self {
                client: Client {
                    tx,
                    max_batch,
                    max_command_bytes,
                    http_watch_limit,
                    watch_limit,
                    stop,
                },
                join: Some(join),
            }),
            Ok(Err(e)) => {
                let _ = join.join();
                Err(Error::new(ErrorCode::Unavailable, e))
            }
            Err(_) => {
                let _ = join.join();
                Err(Error::unavailable())
            }
        }
    }
    pub fn client(&self) -> Client {
        self.client.clone()
    }
    /// Stops accepting new work; in-flight handlers finish, queued durable work survives restart.
    /// Call outside an async runtime; a blocked custom handler can delay shutdown.
    pub fn shutdown(mut self) -> EngineResult<()> {
        let (tx, rx) = oneshot::channel();
        if self.client.tx.send(Command::Shutdown(tx)).is_ok() {
            let _ = rx.blocking_recv();
        }
        match self.join.take().expect("join").join() {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(Error::new(ErrorCode::Unavailable, e)),
            Err(_) => Err(Error::unavailable()),
        }
    }
}
impl Drop for Engine {
    fn drop(&mut self) {
        if self.join.is_some() {
            self.client.stop.store(true, Ordering::Release);
            let (tx, _) = oneshot::channel();
            let _ = self.client.tx.try_send(Command::Shutdown(tx));
        }
    }
}

struct Task {
    id: u64,
    attempt: u32,
    lane: Lane,
    payload: Value,
    handler: Handler,
}
struct Completion {
    id: u64,
    lane: Lane,
    outcome: Result<Value, HandlerError>,
}
/// At most 32 independent, already durable leases per message. No shared execution or result.
enum Packet<T> {
    One(T),
    Batch(Vec<T>),
}
fn execute(t: Task) -> Completion {
    let ctx = Context {
        job_id: t.id,
        attempt: t.attempt,
    };
    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        (t.handler.f)(ctx, t.payload)
    }))
    .unwrap_or_else(|_| Err(HandlerError::permanent("handler panicked")));
    Completion {
        id: t.id,
        lane: t.lane,
        outcome,
    }
}
fn workers(
    name: &str,
    n: usize,
    capacity: usize,
    result: Sender<Packet<Completion>>,
) -> Result<Sender<Packet<Task>>, String> {
    let (tx, rx) = bounded::<Packet<Task>>(capacity);
    for i in 0..n {
        let input = rx.clone();
        let output = result.clone();
        thread::Builder::new()
            .name(format!("flux-{name}-{i}"))
            .spawn(move || {
                while let Ok(packet) = input.recv() {
                    let done = match packet {
                        Packet::One(t) => Packet::One(execute(t)),
                        Packet::Batch(items) => {
                            Packet::Batch(items.into_iter().map(execute).collect())
                        }
                    };
                    if output.send(done).is_err() {
                        break;
                    }
                }
            })
            .map_err(|e| e.to_string())?;
    }
    Ok(tx)
}
#[derive(Default)]
struct FairQueue {
    shards: Vec<VecDeque<u64>>,
    ready: VecDeque<usize>,
    len: usize,
}
impl FairQueue {
    fn new(n: usize) -> Self {
        Self {
            shards: (0..n).map(|_| VecDeque::new()).collect(),
            ready: VecDeque::with_capacity(n),
            len: 0,
        }
    }
    fn push(&mut self, shard: usize, id: u64) {
        if self.shards[shard].is_empty() {
            self.ready.push_back(shard);
        }
        self.shards[shard].push_back(id);
        self.len += 1;
    }
    fn pop(&mut self) -> Option<u64> {
        let shard = self.ready.pop_front()?;
        let id = self.shards[shard]
            .pop_front()
            .expect("ready shard is nonempty");
        if !self.shards[shard].is_empty() {
            self.ready.push_back(shard);
        }
        self.len -= 1;
        Some(id)
    }
    fn remove(&mut self, shard: usize, id: u64) {
        let q = &mut self.shards[shard];
        let before = q.len();
        q.retain(|x| *x != id);
        self.len -= before - q.len();
        if before > 0 && q.is_empty() {
            self.ready.retain(|s| *s != shard);
        }
    }
}

struct Actor {
    cfg: Config,
    registry: Registry,
    jobs: HashMap<u64, Job>,
    archived: HashMap<u64, archive::PackedJob>,
    archive_bytes: usize,
    retire_pending: Vec<u64>,
    idem: HashMap<String, u64>,
    next_id: u64,
    active: usize,
    cpu_running: usize,
    io_running: usize,
    cpu_q: FairQueue,
    io_q: FairQueue,
    delayed: BinaryHeap<Reverse<(u64, u64)>>,
    terminal: BinaryHeap<Reverse<(u64, u64)>>,
    cpu_tx: Sender<Packet<Task>>,
    io_tx: Sender<Packet<Task>>,
    done_rx: Receiver<Packet<Completion>>,
    wal: Option<wal::Wal>,
    metrics: Metrics,
    events: Vec<wal::Event>,
    pending_upserts: HashMap<u64, usize>,
    commit_limit: usize,
    waiters: HashMap<u64, Vec<Target>>,
    waiter_count: usize,
    waiter_cleanup: Instant,
    notifications: Vec<u64>,
}
impl Actor {
    fn new(cfg: Config, registry: Registry) -> Result<Self, String> {
        let (wal, (jobs, archived), next_id) = match &cfg.data_dir {
            Some(p) => {
                let (w, j, n) = wal::Wal::open(p, &cfg)?;
                (Some(w), j, n)
            }
            None => (None, (HashMap::new(), HashMap::new()), 1),
        };
        let cpu_window = (cfg.cpu_workers * cfg.prefetch).min(cfg.max_active);
        let io_window = (cfg.io_workers * cfg.prefetch.min(2)).min(cfg.max_active);
        let (result_tx, done_rx) = bounded(cpu_window + io_window);
        let cpu_tx = workers("cpu", cfg.cpu_workers, cpu_window, result_tx.clone())?;
        let io_tx = workers("io", cfg.io_workers, io_window, result_tx)?;
        let commit_limit = cfg
            .wal_commit_events
            .min((16 * 1024 * 1024 / (cfg.max_payload_bytes + cfg.max_result_bytes + 8192)).max(1));
        let mut actor = Self {
            cpu_q: FairQueue::new(cfg.shards),
            io_q: FairQueue::new(cfg.shards),
            cfg,
            registry,
            jobs,
            archive_bytes: archived.values().map(archive::PackedJob::len).sum(),
            archived,
            retire_pending: vec![],
            idem: HashMap::new(),
            next_id,
            active: 0,
            cpu_running: 0,
            io_running: 0,
            delayed: BinaryHeap::new(),
            terminal: BinaryHeap::new(),
            cpu_tx,
            io_tx,
            done_rx,
            wal,
            metrics: Metrics::default(),
            events: vec![],
            pending_upserts: HashMap::new(),
            commit_limit,
            waiters: HashMap::new(),
            waiter_count: 0,
            waiter_cleanup: Instant::now(),
            notifications: vec![],
        };
        let now = now_ms();
        // Replay already packed terminal jobs without ever retaining all decoded Value trees.
        for (&id, p) in &actor.archived {
            let job = p.job();
            if let Some(k) = job.spec.idempotency_key
                && actor.idem.insert(k, id).is_some()
            {
                return Err("duplicate idempotency key in WAL".into());
            }
            actor.terminal.push(Reverse((job.updated_ms, id)));
        }
        let mut ids: Vec<_> = actor.jobs.keys().copied().collect();
        ids.sort_unstable();
        for id in ids {
            let job = actor.jobs.get_mut(&id).unwrap();
            if let Some(k) = &job.spec.idempotency_key
                && actor.idem.insert(k.clone(), id).is_some()
            {
                return Err("duplicate idempotency key in WAL".into());
            }
            if job.status.terminal() {
                actor.terminal.push(Reverse((job.updated_ms, id)));
                actor.retire_pending.push(id);
                continue;
            }
            // Recovery consumes the interrupted attempt and respects the retry ceiling.
            let prev = job.status;
            if let Some(handler) = actor.registry.map.get(&job.spec.kind) {
                job.lane = handler.lane;
                job.shard = shard_of(&job.spec.shard_key, actor.cfg.shards);
                if prev == Status::Running {
                    actor.metrics.recovered += 1;
                    job.updated_ms = now;
                    if job.attempt >= job.spec.max_attempts {
                        job.status = Status::Failed;
                        job.error = Some("interrupted final attempt; outcome unknown".into());
                    } else {
                        job.status = Status::Queued;
                        job.available_ms = now;
                        job.error = Some(
                            "recovered interrupted attempt; side effects may have occurred".into(),
                        );
                    }
                }
            } else {
                job.status = Status::Failed;
                job.updated_ms = now;
                job.error = Some("handler not registered after restart".into());
            }
            if job.status.terminal() {
                actor.terminal.push(Reverse((job.updated_ms, id)));
                actor.retire_pending.push(id);
            } else {
                actor.active += 1;
                if job.available_ms > now {
                    actor.delayed.push(Reverse((job.available_ms, id)));
                } else {
                    match job.lane {
                        Lane::Cpu => actor.cpu_q.push(job.shard, id),
                        Lane::Io => actor.io_q.push(job.shard, id),
                    }
                }
            }
            actor.events.push(wal::Event::Upsert(job.clone()));
            if actor.events.len() >= actor.commit_limit {
                actor.commit()?;
            }
        }
        actor.commit()?;
        if actor.cfg.compact_retained {
            actor.jobs.shrink_to_fit();
        }
        Ok(actor)
    }
    fn commit(&mut self) -> Result<(), String> {
        if !self.events.is_empty() {
            if let Some(w) = &mut self.wal {
                let timing = w.append(&self.events, self.next_id)?;
                self.metrics.wal_commits += 1;
                self.metrics.wal_events_written += self.events.len() as u64;
                self.metrics.wal_group_max = self.metrics.wal_group_max.max(self.events.len());
                self.metrics.wal_encode_ns =
                    self.metrics.wal_encode_ns.saturating_add(timing.encode_ns);
                self.metrics.wal_write_ns =
                    self.metrics.wal_write_ns.saturating_add(timing.write_ns);
                self.metrics.wal_sync_ns = self.metrics.wal_sync_ns.saturating_add(timing.sync_ns);
                if w.should_compact()
                    && w.compact(&self.jobs, &self.archived, self.next_id, self.cfg.max_batch)?
                {
                    self.metrics.compactions += 1;
                }
                self.metrics.wal_bytes = w.bytes();
            }
            self.events.clear();
            self.pending_upserts.clear();
        }
        // Terminal notifications become observable only after the durable commit.
        for id in self.notifications.drain(..) {
            if let Some(waiters) = self.waiters.remove(&id) {
                self.waiter_count -= waiters.len();
                let result = self
                    .jobs
                    .get(&id)
                    .cloned()
                    .ok_or_else(|| Error::new(ErrorCode::NotFound, "job not found"));
                let mut targets = waiters.into_iter();
                if let Some(last) = targets.next_back() {
                    for tx in targets {
                        tx.emit(result.clone());
                    }
                    last.emit(result);
                }
            }
        }
        // Never move an authoritative terminal record until its WAL event is synced
        // and waiting clients have already received their independent full Job.
        if self.cfg.compact_retained {
            for id in self.retire_pending.drain(..) {
                if let Some(pack) = self.jobs.get(&id).and_then(archive::PackedJob::new) {
                    self.archive_bytes += pack.len();
                    self.archived.insert(id, pack);
                    self.jobs.remove(&id);
                }
            }
        } else {
            self.retire_pending.clear();
        }
        Ok(())
    }
    fn record_count(&self) -> usize {
        self.jobs.len() + self.archived.len()
    }
    fn lookup(&self, id: u64) -> Option<Job> {
        self.jobs
            .get(&id)
            .cloned()
            .or_else(|| self.archived.get(&id).map(archive::PackedJob::job))
    }
    fn watch(&mut self, id: u64, tx: Target, replies: &mut Vec<Box<dyn FnOnce()>>) {
        if tx.is_closed() {
            return;
        }
        let result = if let Some(p) = self.archived.get(&id) {
            Ok(p.job())
        } else {
            match self.jobs.get(&id) {
                Some(j) if j.status.terminal() => Ok(j.clone()),
                Some(_)
                    if self.waiter_count >= self.cfg.max_waiters
                        || self.waiters.get(&id).is_some_and(|w| w.len() >= 32) =>
                {
                    Err(Error::new(
                        ErrorCode::Overloaded,
                        "completion waiter limit reached",
                    ))
                }
                Some(_) => {
                    self.waiters.entry(id).or_default().push(tx);
                    self.waiter_count += 1;
                    self.metrics.peak_waiting = self.metrics.peak_waiting.max(self.waiter_count);
                    return;
                }
                None => Err(Error::new(ErrorCode::NotFound, "job not found")),
            }
        };
        // May include a terminal event from this iteration: release only after commit.
        replies.push(Box::new(move || tx.emit(result)));
    }
    fn update(&mut self, id: u64) {
        if self.wal.is_some() {
            let job = &self.jobs[&id];
            // A new job has not been acknowledged or dispatched yet. Fold mutable
            // fields into its uncommitted Upsert instead of obsolete delta records.
            if self.cfg.wal_fold_new
                && let Some(&index) = self.pending_upserts.get(&id)
                && let wal::Event::Upsert(staged) = &mut self.events[index]
            {
                staged.status = job.status;
                staged.attempt = job.attempt;
                staged.lane = job.lane;
                staged.shard = job.shard;
                staged.updated_ms = job.updated_ms;
                staged.available_ms = job.available_ms;
                staged.result = job.result.clone();
                staged.error = job.error.clone();
                self.metrics.wal_folded_events += 1;
                return;
            }
            if job.status == Status::Succeeded
                && let Some(value) = job.result.as_ref()
            {
                self.events.push(wal::Event::Ok(
                    job.id,
                    job.attempt,
                    job.updated_ms,
                    value.clone(),
                ));
                return;
            }
            self.events
                .push(wal::Event::State(wal::StatePatch::from_job(job)));
        }
    }
    fn promote(&mut self, now: u64) {
        while self.delayed.peek().is_some_and(|x| x.0.0 <= now) {
            let Reverse((due, id)) = self.delayed.pop().unwrap();
            if let Some(j) = self.jobs.get(&id)
                && j.status == Status::Queued
                && j.available_ms == due
            {
                match j.lane {
                    Lane::Cpu => self.cpu_q.push(j.shard, id),
                    Lane::Io => self.io_q.push(j.shard, id),
                }
            }
        }
    }
    fn gc(&mut self, now: u64) {
        let expiry = millis(self.cfg.retention);
        // Budget cleanup per event loop to prevent a long storage pause.
        for _ in 0..self.cfg.max_batch {
            if !self
                .terminal
                .peek()
                .is_some_and(|x| x.0.0.saturating_add(expiry) <= now)
            {
                break;
            }
            let Reverse((_, id)) = self.terminal.pop().unwrap();
            let removed = self.jobs.remove(&id).or_else(|| {
                self.archived.remove(&id).map(|p| {
                    self.archive_bytes -= p.len();
                    p.job()
                })
            });
            if let Some(job) = removed {
                if let Some(k) = job.spec.idempotency_key {
                    self.idem.remove(&k);
                }
                if self.wal.is_some() {
                    self.events.push(wal::Event::Delete(id));
                }
            }
        }
    }
    fn submit(&mut self, spec: JobSpec, now: u64) -> EngineResult<Receipt> {
        let result = self.submit_inner(spec, now);
        if result.is_err() {
            self.metrics.rejected += 1;
        }
        result
    }
    fn submit_inner(&mut self, mut spec: JobSpec, now: u64) -> EngineResult<Receipt> {
        if spec.shard_key.len() > 256
            || !valid_name(&spec.kind)
            || spec
                .idempotency_key
                .as_ref()
                .is_some_and(|k| k.is_empty() || k.len() > 256)
            || !(1..=16).contains(&spec.max_attempts)
            || serde_json::to_vec(&spec.payload)
                .map_or(true, |v| v.len() > self.cfg.max_payload_bytes)
        {
            return Err(Error::new(
                ErrorCode::Invalid,
                "invalid job kind/key/attempts/payload size",
            ));
        }
        let handler = self
            .registry
            .map
            .get(&spec.kind)
            .ok_or_else(|| Error::new(ErrorCode::Invalid, "unknown handler"))?;
        if spec.shard_key.is_empty() {
            // Empty shard key spreads independent jobs by idempotency key or job id.
            spec.shard_key = spec
                .idempotency_key
                .clone()
                .unwrap_or_else(|| self.next_id.to_string());
        }
        if let Some(id) = spec.idempotency_key.as_ref().and_then(|k| self.idem.get(k)) {
            if self
                .jobs
                .get(id)
                .map(|j| j.spec != spec)
                .unwrap_or_else(|| self.archived.get(id).is_none_or(|p| p.job().spec != spec))
            {
                return Err(Error::new(
                    ErrorCode::Conflict,
                    "idempotency key reused with different job",
                ));
            }
            self.metrics.deduplicated += 1;
            return Ok(Receipt {
                id: *id,
                deduplicated: true,
            });
        }
        if self.active >= self.cfg.max_active || self.record_count() >= self.cfg.max_records {
            return Err(Error::new(
                ErrorCode::Overloaded,
                "active or retained job limit reached; retry later",
            ));
        }
        let id = self.next_id;
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or_else(|| Error::new(ErrorCode::Unavailable, "job id exhausted"))?;
        let shard = shard_of(&spec.shard_key, self.cfg.shards);
        let lane = handler.lane;
        if let Some(k) = &spec.idempotency_key {
            self.idem.insert(k.clone(), id);
        }
        self.jobs.insert(
            id,
            Job {
                id,
                spec,
                status: Status::Queued,
                attempt: 0,
                lane,
                shard,
                submitted_ms: now,
                updated_ms: now,
                available_ms: now,
                result: None,
                error: None,
            },
        );
        match lane {
            Lane::Cpu => self.cpu_q.push(shard, id),
            Lane::Io => self.io_q.push(shard, id),
        }
        self.active += 1;
        self.metrics.peak_active = self.metrics.peak_active.max(self.active);
        self.metrics.accepted += 1;
        if self.wal.is_some() {
            if self.cfg.wal_fold_new {
                self.pending_upserts.insert(id, self.events.len());
            }
            self.events.push(wal::Event::Upsert(self.jobs[&id].clone()));
        }
        Ok(Receipt {
            id,
            deduplicated: false,
        })
    }
    fn cancel(&mut self, id: u64, now: u64) -> EngineResult<Job> {
        if let Some(p) = self.archived.get(&id) {
            let j = p.job();
            return if j.status == Status::Cancelled {
                Ok(j)
            } else {
                Err(Error::new(
                    ErrorCode::Conflict,
                    "only queued jobs can be cancelled",
                ))
            };
        }
        let job = self
            .jobs
            .get_mut(&id)
            .ok_or_else(|| Error::new(ErrorCode::NotFound, "job not found"))?;
        if job.status == Status::Cancelled {
            return Ok(job.clone());
        }
        if job.status != Status::Queued {
            return Err(Error::new(
                ErrorCode::Conflict,
                "only queued jobs can be cancelled",
            ));
        }
        match job.lane {
            Lane::Cpu => self.cpu_q.remove(job.shard, id),
            Lane::Io => self.io_q.remove(job.shard, id),
        };
        self.delayed.retain(|x| x.0.1 != id);
        job.status = Status::Cancelled;
        job.updated_ms = now;
        job.error = None;
        self.active -= 1;
        self.metrics.cancelled += 1;
        self.terminal.push(Reverse((now, id)));
        self.retire_pending.push(id);
        let copy = job.clone();
        self.update(id);
        if self.waiters.contains_key(&id) {
            self.notifications.push(id);
        }
        Ok(copy)
    }
    fn finish_packet(&mut self, packet: Packet<Completion>, now: u64) {
        match packet {
            Packet::One(c) => self.finish(c, now),
            Packet::Batch(items) => {
                for c in items {
                    self.finish(c, now);
                }
            }
        }
    }
    fn finish(&mut self, done: Completion, now: u64) {
        match done.lane {
            Lane::Cpu => self.cpu_running -= 1,
            Lane::Io => self.io_running -= 1,
        };
        let j = self.jobs.get_mut(&done.id).expect("running job");
        assert_eq!(j.status, Status::Running);
        let outcome = done.outcome.and_then(|v| {
            if serde_json::to_vec(&v).map_or(true, |b| b.len() > self.cfg.max_result_bytes) {
                Err(HandlerError::permanent("result exceeds configured size"))
            } else {
                Ok(v)
            }
        });
        j.updated_ms = now;
        match outcome {
            Ok(v) => {
                j.status = Status::Succeeded;
                j.result = Some(v);
                j.error = None;
                self.metrics.completed += 1;
            }
            Err(e) => {
                j.error = Some(e.message.chars().take(512).collect());
                if e.retryable && j.attempt < j.spec.max_attempts {
                    let base =
                        millis(self.cfg.retry_base).saturating_mul(1u64 << (j.attempt - 1).min(16));
                    let jitter = (j
                        .id
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(j.attempt as u64)
                        % 31)
                        * base
                        / 100;
                    j.available_ms = now.saturating_add(
                        base.saturating_add(jitter).min(millis(self.cfg.retry_max)),
                    );
                    j.status = Status::Queued;
                    self.metrics.retried += 1;
                    self.delayed.push(Reverse((j.available_ms, j.id)));
                } else {
                    j.status = Status::Failed;
                    self.metrics.failed += 1;
                }
            }
        }
        if j.status.terminal() {
            self.active -= 1;
            self.terminal.push(Reverse((now, j.id)));
            self.retire_pending.push(j.id);
            if self.waiters.contains_key(&j.id) {
                self.notifications.push(j.id);
            }
        }
        self.update(done.id);
    }
    fn dispatch(&mut self, now: u64) -> Result<(), String> {
        // Adaptive dispatch: limited by free worker slots and current ready work; alternate lanes.
        let mut tasks = Vec::new();
        let mut cpu_free =
            (self.cfg.cpu_workers * self.cfg.prefetch).min(self.cfg.max_active) - self.cpu_running;
        let mut io_free = (self.cfg.io_workers * self.cfg.prefetch.min(2)).min(self.cfg.max_active)
            - self.io_running;
        let target = if self.cfg.max_dispatch_jobs == 0 {
            self.cfg.max_batch
        } else {
            self.cfg.max_dispatch_jobs
        };
        let dispatch_limit = if self.wal.is_some() {
            target.min(self.commit_limit)
        } else {
            target
        };
        while tasks.len() < dispatch_limit
            && ((cpu_free > 0 && self.cpu_q.len > 0) || (io_free > 0 && self.io_q.len > 0))
        {
            for lane in [Lane::Cpu, Lane::Io] {
                if tasks.len() >= dispatch_limit {
                    break;
                }
                let id = match lane {
                    Lane::Cpu if cpu_free > 0 => self.cpu_q.pop(),
                    Lane::Io if io_free > 0 => self.io_q.pop(),
                    _ => None,
                };
                if let Some(id) = id {
                    let j = self.jobs.get_mut(&id).expect("queued job");
                    if j.status != Status::Queued {
                        continue;
                    }
                    j.status = Status::Running;
                    j.attempt += 1;
                    j.updated_ms = now;
                    let wait = now.saturating_sub(j.available_ms);
                    self.metrics.observed_queue_wait_ms_sum =
                        self.metrics.observed_queue_wait_ms_sum.saturating_add(wait);
                    self.metrics.max_queue_wait_ms = self.metrics.max_queue_wait_ms.max(wait);
                    let handler = self.registry.map[&j.spec.kind].clone();
                    let task = Task {
                        id: j.id,
                        attempt: j.attempt,
                        lane: j.lane,
                        payload: j.spec.payload.clone(),
                        handler,
                    };
                    match lane {
                        Lane::Cpu => {
                            cpu_free -= 1;
                            self.cpu_running += 1;
                        }
                        Lane::Io => {
                            io_free -= 1;
                            self.io_running += 1;
                        }
                    }
                    self.metrics.peak_leased = self
                        .metrics
                        .peak_leased
                        .max(self.cpu_running + self.io_running);
                    self.update(id);
                    tasks.push(task);
                }
            }
        }
        self.commit()?; // persist Running before giving it to any worker
        if !tasks.is_empty() {
            self.metrics.dispatch_batches += 1;
            self.metrics.max_dispatch_batch = self.metrics.max_dispatch_batch.max(tasks.len());
        }
        let cap = self
            .cfg
            .cpu_message_batch
            .min(tasks.len() / (self.cfg.cpu_workers * 2))
            .max(1);
        let mut cpu = Vec::new();
        let flush = |buf: &mut Vec<Task>| -> Result<(), String> {
            if buf.is_empty() {
                return Ok(());
            }
            let pkt = if buf.len() == 1 {
                Packet::One(buf.pop().unwrap())
            } else {
                Packet::Batch(std::mem::take(buf))
            };
            self.cpu_tx
                .send(pkt)
                .map_err(|_| "worker pool disconnected".to_string())
        };
        for t in tasks {
            match t.lane {
                Lane::Io => {
                    self.io_tx
                        .send(Packet::One(t))
                        .map_err(|_| "worker pool disconnected".to_string())?;
                    self.metrics.worker_messages += 1;
                    self.metrics.max_worker_message_jobs =
                        self.metrics.max_worker_message_jobs.max(1);
                }
                Lane::Cpu => {
                    cpu.push(t);
                    if cpu.len() >= cap {
                        self.metrics.worker_messages += 1;
                        self.metrics.max_worker_message_jobs =
                            self.metrics.max_worker_message_jobs.max(cpu.len());
                        flush(&mut cpu)?;
                    }
                }
            }
        }
        if !cpu.is_empty() {
            self.metrics.worker_messages += 1;
            self.metrics.max_worker_message_jobs =
                self.metrics.max_worker_message_jobs.max(cpu.len());
            flush(&mut cpu)?;
        }
        Ok(())
    }
    fn snapshot(&self) -> Metrics {
        let mut m = self.metrics.clone();
        m.active = self.active;
        m.retained = self.record_count();
        m.archived_records = self.archived.len();
        m.archive_bytes = self.archive_bytes;
        m.queued = self.active - self.cpu_running - self.io_running;
        m.waiting = self.waiter_count;
        m.running_cpu = self.cpu_running;
        m.running_io = self.io_running;
        m
    }
    fn run(&mut self, commands: Receiver<Command>, stop: Arc<AtomicBool>) -> Result<(), String> {
        let mut shutting: Option<oneshot::Sender<()>> = None;
        let mut pending: Option<Command> = None;
        loop {
            if stop.load(Ordering::Acquire) && shutting.is_none() {
                let (tx, _) = oneshot::channel();
                shutting = Some(tx);
            }
            let now = now_ms();
            if self.waiter_cleanup.elapsed() >= Duration::from_millis(100) {
                self.waiters.retain(|_, list| {
                    list.retain(|tx| !tx.is_closed());
                    !list.is_empty()
                });
                self.waiter_count = self.waiters.values().map(Vec::len).sum();
                self.waiter_cleanup = Instant::now();
            }
            self.promote(now);
            self.gc(now);
            let mut cmds = Vec::new();
            if let Some(c) = pending.take() {
                cmds.push(c);
            }
            // Always drain worker completions first, then accept a bounded command batch.
            for _ in 0..if self.wal.is_some() {
                self.cfg.max_batch.min(self.commit_limit)
            } else {
                self.cfg.max_batch
            } {
                match self.done_rx.try_recv() {
                    Ok(c) => {
                        self.finish_packet(c, now);
                        if self.wal.is_some() && self.events.len() >= self.commit_limit {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
            // High-pressure durable group commit: collect already finishing CPU leases
            // for at most 250us, never wait for a batch in low load or memory mode.
            if self.wal.is_some()
                && !self.events.is_empty()
                && self.cpu_running > self.cfg.cpu_workers
                && self.cpu_q.len > 0
            {
                let deadline = Instant::now() + Duration::from_micros(250);
                while self.events.len() < self.commit_limit && self.cpu_running > 0 {
                    let left = deadline.saturating_duration_since(Instant::now());
                    if left.is_zero() {
                        break;
                    }
                    match self.done_rx.recv_timeout(left) {
                        Ok(c) => self.finish_packet(c, now_ms()),
                        Err(_) => break,
                    }
                }
            }
            if shutting.is_none() {
                for _ in 0..self.cfg.max_batch {
                    match commands.try_recv() {
                        Ok(c) => cmds.push(c),
                        Err(_) => break,
                    }
                }
            }
            // Avoid busy polling when idle; the select wakes immediately for new work.
            if cmds.is_empty()
                && self.cpu_q.len == 0
                && self.io_q.len == 0
                && self.events.is_empty()
                && self.notifications.is_empty()
            {
                if shutting.is_some() && self.cpu_running + self.io_running == 0 {
                    let _ = shutting.take().unwrap().send(());
                    return Ok(());
                }
                if shutting.is_some() {
                    if let Ok(c) = self.done_rx.recv_timeout(Duration::from_millis(10)) {
                        self.finish_packet(c, now_ms());
                    }
                } else {
                    let wait = self
                        .delayed
                        .peek()
                        .map_or(100, |d| d.0.0.saturating_sub(now).clamp(1, 100));
                    select! { recv(commands)->c=>match c {Ok(c)=>cmds.push(c),Err(_)=>{let(tx,_)=oneshot::channel();shutting=Some(tx);}}, recv(self.done_rx)->c=>if let Ok(c)=c {self.finish_packet(c,now_ms());}, default(Duration::from_millis(wait))=>{} }
                }
            }
            // A command batch may carry many individual jobs: bound the staged write volume.
            let mut replies: Vec<Box<dyn FnOnce()>> = Vec::new();
            for c in cmds {
                match c {
                    Command::Submit(specs, tx) => {
                        let r = if shutting.is_some() {
                            specs
                                .into_iter()
                                .map(|_| Err(Error::unavailable()))
                                .collect()
                        } else {
                            specs
                                .into_iter()
                                .map(|s| self.submit(s, now_ms()))
                                .collect()
                        };
                        replies.push(Box::new(move || {
                            let _ = tx.send(r);
                        }));
                    }
                    Command::Get(id, tx) => {
                        let r = self
                            .lookup(id)
                            .ok_or_else(|| Error::new(ErrorCode::NotFound, "job not found"));
                        replies.push(Box::new(move || {
                            let _ = tx.send(r);
                        }));
                    }
                    Command::Wait(id, tx) => self.watch(id, Target::One(tx), &mut replies),
                    Command::Watch(ids, tx) => {
                        for (index, id) in ids.into_iter().enumerate() {
                            self.watch(
                                id,
                                Target::Many {
                                    index,
                                    id,
                                    tx: tx.clone(),
                                },
                                &mut replies,
                            );
                        }
                    }
                    Command::Cancel(id, tx) => {
                        let r = self.cancel(id, now_ms());
                        replies.push(Box::new(move || {
                            let _ = tx.send(r);
                        }));
                    }
                    Command::Metrics(tx) => {
                        let r = self.snapshot();
                        replies.push(Box::new(move || {
                            let _ = tx.send(r);
                        }));
                    }
                    Command::Shutdown(tx) => {
                        if shutting.is_none() {
                            shutting = Some(tx);
                        } else {
                            let _ = tx.send(());
                        }
                    }
                }
                if self.events.len() >= self.commit_limit {
                    self.commit()?;
                    for reply in replies.drain(..) {
                        reply();
                    }
                }
            }
            if shutting.is_none() {
                self.dispatch(now_ms())?;
            } else {
                self.commit()?;
            }
            for reply in replies {
                reply();
            }
            if shutting.is_some() {
                if self.cpu_running + self.io_running == 0 {
                    let _ = shutting.take().unwrap().send(());
                    return Ok(());
                }
                if let Ok(c) = self.done_rx.recv_timeout(Duration::from_millis(10)) {
                    self.finish_packet(c, now_ms());
                }
                continue;
            }
            // A full pool and pending jobs must not spin.
            if (self.cpu_q.len == 0
                || self.cpu_running
                    == (self.cfg.cpu_workers * self.cfg.prefetch).min(self.cfg.max_active))
                && (self.io_q.len == 0
                    || self.io_running
                        == (self.cfg.io_workers * self.cfg.prefetch.min(2))
                            .min(self.cfg.max_active))
                && (self.cpu_running + self.io_running > 0)
                && commands.is_empty()
            {
                select! {recv(commands)->c=>match c{Ok(c)=>pending=Some(c), Err(_)=>{let(tx,_)=oneshot::channel();shutting=Some(tx);}},
                recv(self.done_rx)->c=>if let Ok(c)=c{ self.finish_packet(c,now_ms());},
                default(Duration::from_millis(1))=>{}}
            }
        }
    }
}
fn command_bytes(cfg: &Config) -> usize {
    (cfg.max_batch
        .saturating_mul(cfg.max_payload_bytes.saturating_add(1024)))
    .min(1024 * 1024 + 4096)
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    #[test]
    fn ready_ring_round_robin_and_cancellation() {
        let mut q = FairQueue::new(64);
        q.push(0, 1);
        q.push(0, 2);
        q.push(0, 3);
        q.push(31, 4);
        q.push(63, 5);
        assert_eq!(q.pop(), Some(1));
        assert_eq!(q.pop(), Some(4));
        assert_eq!(q.pop(), Some(5));
        q.remove(0, 2);
        assert_eq!(q.pop(), Some(3));
        assert_eq!(q.pop(), None);
        q.push(12, 6);
        q.remove(12, 6);
        q.push(12, 7);
        assert_eq!(q.pop(), Some(7));
        assert_eq!(q.len, 0);
    }
}
