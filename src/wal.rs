//! Checksummed append-only write-ahead log. A record becomes acknowledged only after sync_all.
use crate::{Config, Job, Lane, Status, archive::PackedJob};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    fs::{self, File, OpenOptions},
    io::{self, BufReader, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    time::Instant,
};

const MAGIC: &[u8; 8] = b"FLUXWAL3";
const MAX_FRAME: u64 = 64 * 1024 * 1024;
#[derive(Debug, Serialize, Deserialize)]
// Keep the hot WAL Upsert inline to avoid a separate heap allocation per event.
#[allow(clippy::large_enum_variant)]
pub enum Event {
    Upsert(Job),
    State(StatePatch),
    /// Terminal success reuses already synced immutable lease attributes.
    Ok(u64, u32, u64, serde_json::Value),
    Delete(u64),
}
/// State-only deltas avoid rewriting unchanged payload/idempotency data on each transition.
#[derive(Debug, Serialize, Deserialize)]
pub struct StatePatch {
    id: u64,
    status: Status,
    attempt: u32,
    lane: Lane,
    shard: usize,
    updated_ms: u64,
    available_ms: u64,
    result: Option<serde_json::Value>,
    error: Option<String>,
}
impl StatePatch {
    pub fn from_job(j: &Job) -> Self {
        Self {
            id: j.id,
            status: j.status,
            attempt: j.attempt,
            lane: j.lane,
            shard: j.shard,
            updated_ms: j.updated_ms,
            available_ms: j.available_ms,
            result: j.result.clone(),
            error: j.error.clone(),
        }
    }
    fn apply(self, j: &mut Job, cfg: &Config) -> Result<(), String> {
        if self.id != j.id
            || self.attempt > j.spec.max_attempts
            || self.attempt < j.attempt
            || self.error.as_ref().is_some_and(|s| s.len() > 2048)
            || self.result.as_ref().is_some_and(|v| {
                serde_json::to_vec(v).map_or(true, |b| b.len() > cfg.max_result_bytes)
            })
        {
            return Err(err("invalid state patch"));
        }
        j.status = self.status;
        j.attempt = self.attempt;
        j.lane = self.lane;
        j.shard = self.shard;
        j.updated_ms = self.updated_ms;
        j.available_ms = self.available_ms;
        j.result = self.result;
        j.error = self.error;
        Ok(())
    }
}
#[derive(Serialize)]
struct FrameRef<'a> {
    next_id: u64,
    events: &'a [Event],
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Frame {
    next_id: u64,
    events: Vec<Event>,
}
#[derive(Default)]
pub struct AppendStats {
    pub encode_ns: u64,
    pub write_ns: u64,
    pub sync_ns: u64,
}
fn elapsed_ns(t: Instant) -> u64 {
    t.elapsed().as_nanos().min(u64::MAX as u128) as u64
}
pub(crate) type ReplayJobs = (HashMap<u64, Job>, HashMap<u64, PackedJob>);

pub struct Wal {
    _lock: File,
    file: File,
    dir: PathBuf,
    bytes: u64,
    threshold: u64,
    max: u64,
    last_snapshot: u64,
    scratch: Vec<u8>,
    frame_limit: usize,
}
fn open_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
}
fn err(e: impl std::fmt::Display) -> String {
    format!("WAL: {e}")
}
fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}
impl Wal {
    pub fn open(dir: &Path, cfg: &Config) -> Result<(Self, ReplayJobs, u64), String> {
        fs::create_dir_all(dir).map_err(err)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join("engine.lock"))
            .map_err(err)?;
        lock.try_lock().map_err(|e| {
            err(format!(
                "another engine owns this directory or lock unavailable: {e}"
            ))
        })?;
        let main = dir.join("engine.wal");
        let bak = dir.join("engine.wal.bak");
        let tmp = dir.join("engine.wal.tmp");
        if !main.exists() && bak.exists() {
            fs::rename(&bak, &main).map_err(err)?;
            sync_dir(dir).map_err(err)?;
        }
        // Temp-only is never authoritative. A newly initialized file is synced before accepting work.
        let mut file = if main.exists() {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(&main)
                .map_err(err)?
        } else {
            let mut f = open_file(&main).map_err(err)?;
            f.write_all(MAGIC).map_err(err)?;
            f.sync_all().map_err(err)?;
            sync_dir(dir).map_err(err)?;
            f
        };
        let size = file.metadata().map_err(err)?.len();
        if size > cfg.max_wal_bytes {
            return Err(err("existing file exceeds configured max_wal_bytes"));
        }
        let (records, next_id, good) = replay(&mut file, cfg)?;
        if good < size {
            // Only a physically incomplete final frame is truncated; checksum/JSON errors are fatal.
            file.set_len(good).map_err(err)?;
            file.sync_all().map_err(err)?;
        }
        file.seek(SeekFrom::End(0)).map_err(err)?;
        if tmp.exists() {
            fs::remove_file(&tmp).map_err(err)?;
        }
        if bak.exists() {
            fs::remove_file(&bak).map_err(err)?;
        }
        Ok((
            Self {
                _lock: lock,
                file,
                dir: dir.into(),
                bytes: good,
                threshold: cfg.compact_after_bytes,
                max: cfg.max_wal_bytes,
                last_snapshot: good.min(cfg.compact_after_bytes),
                scratch: Vec::with_capacity(64 * 1024),
                frame_limit: cfg.wal_frame_events.min(
                    (32 * 1024 * 1024 / (cfg.max_payload_bytes + cfg.max_result_bytes + 8192))
                        .max(1),
                ),
            },
            records,
            next_id,
        ))
    }
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn append(&mut self, events: &[Event], next_id: u64) -> Result<AppendStats, String> {
        let mut timing = AppendStats::default();
        self.scratch.clear();
        for chunk in events.chunks(self.frame_limit) {
            let t = Instant::now();
            let begin = self.scratch.len();
            // Encode into reusable output buffer, then back-fill length and complement.
            self.scratch.extend_from_slice(&[0; 16]);
            serde_json::to_writer(
                &mut self.scratch,
                &FrameRef {
                    next_id,
                    events: chunk,
                },
            )
            .map_err(err)?;
            let end = self.scratch.len();
            let n = (end - begin - 16) as u64;
            if n > MAX_FRAME {
                return Err(err("frame exceeds size limit"));
            }
            let add = 48 + n;
            if self.bytes.saturating_add(add) > self.max {
                return Err(err(
                    "configured WAL limit reached; engine stopped without acknowledging the update",
                ));
            }
            self.scratch[begin..begin + 8].copy_from_slice(&n.to_le_bytes());
            self.scratch[begin + 8..begin + 16].copy_from_slice(&(!n).to_le_bytes());
            let digest = Sha256::digest(&self.scratch[begin + 16..end]);
            self.scratch.extend_from_slice(&digest);
            timing.encode_ns = timing.encode_ns.saturating_add(elapsed_ns(t));
            if self.scratch.len() >= 1024 * 1024 {
                let t = Instant::now();
                self.file.write_all(&self.scratch).map_err(err)?;
                timing.write_ns = timing.write_ns.saturating_add(elapsed_ns(t));
                self.scratch.clear();
            }
            self.bytes += add;
        }
        if !self.scratch.is_empty() {
            let t = Instant::now();
            self.file.write_all(&self.scratch).map_err(err)?;
            timing.write_ns = timing.write_ns.saturating_add(elapsed_ns(t));
            self.scratch.clear();
        }
        if self.scratch.capacity() > 4 * 1024 * 1024 {
            self.scratch.shrink_to(64 * 1024);
        }
        let t = Instant::now();
        self.file.sync_all().map_err(err)?;
        timing.sync_ns = elapsed_ns(t);
        Ok(timing)
    }
    pub fn should_compact(&self) -> bool {
        self.bytes >= self.last_snapshot.saturating_add(self.threshold)
            || (self.bytes > self.max * 3 / 4
                && self.bytes > self.last_snapshot.saturating_add(self.threshold / 4))
    }
    pub fn compact(
        &mut self,
        jobs: &HashMap<u64, Job>,
        archived: &HashMap<u64, crate::archive::PackedJob>,
        next_id: u64,
        _batch: usize,
    ) -> Result<bool, String> {
        let tmp = self.dir.join("engine.wal.tmp");
        let main = self.dir.join("engine.wal");
        let bak = self.dir.join("engine.wal.bak");
        let mut out = open_file(&tmp).map_err(err)?;
        out.write_all(MAGIC).map_err(err)?;
        let mut ids: Vec<_> = jobs.keys().chain(archived.keys()).copied().collect();
        ids.sort_unstable();
        let mut total = 8u64;
        for chunk in ids.chunks(self.frame_limit) {
            let events: Vec<_> = chunk
                .iter()
                .map(|id| {
                    Event::Upsert(jobs.get(id).cloned().unwrap_or_else(|| archived[id].job()))
                })
                .collect();
            let bytes = serde_json::to_vec(&FrameRef {
                next_id,
                events: &events,
            })
            .map_err(err)?;
            total = total.saturating_add(48 + bytes.len() as u64);
            if bytes.len() as u64 > MAX_FRAME || total > self.max {
                drop(out);
                fs::remove_file(&tmp).map_err(err)?;
                self.last_snapshot = self.bytes;
                return Ok(false);
            }
            frame(&mut out, &bytes).map_err(err)?;
        }
        // Preserve monotonic IDs even when no job is retained.
        let bytes = serde_json::to_vec(&FrameRef {
            next_id,
            events: &[],
        })
        .map_err(err)?;
        total += 48 + bytes.len() as u64;
        frame(&mut out, &bytes).map_err(err)?;
        if total >= self.bytes {
            drop(out);
            fs::remove_file(&tmp).map_err(err)?;
            self.last_snapshot = self.bytes;
            return Ok(false);
        }
        out.sync_all().map_err(err)?;
        drop(out);
        // Close the old handle (Windows won't reliably rename an open file).
        // Replace it temporarily with a harmless read-only handle to the lock file.
        let placeholder = File::open(self.dir.join("engine.lock")).map_err(err)?;
        drop(std::mem::replace(&mut self.file, placeholder));
        fs::rename(&main, &bak).map_err(err)?;
        sync_dir(&self.dir).map_err(err)?;
        if let Err(e) = fs::rename(&tmp, &main) {
            let _ = fs::rename(&bak, &main);
            return Err(err(e));
        }
        sync_dir(&self.dir).map_err(err)?;
        self.file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&main)
            .map_err(err)?;
        self.file.seek(SeekFrom::End(0)).map_err(err)?;
        fs::remove_file(&bak).map_err(err)?;
        sync_dir(&self.dir).map_err(err)?;
        self.bytes = total;
        self.last_snapshot = total;
        Ok(true)
    }
}
fn frame(file: &mut File, bytes: &[u8]) -> io::Result<()> {
    let digest = Sha256::digest(bytes);
    let n = bytes.len() as u64;
    file.write_all(&n.to_le_bytes())?;
    file.write_all(&(!n).to_le_bytes())?;
    file.write_all(bytes)?;
    file.write_all(&digest)?;
    Ok(())
}
fn replay(file: &mut File, cfg: &Config) -> Result<(ReplayJobs, u64, u64), String> {
    file.seek(SeekFrom::Start(0)).map_err(err)?;
    let mut reader = BufReader::new(file);
    let mut magic = [0; 8];
    reader.read_exact(&mut magic).map_err(err)?;
    if &magic != MAGIC {
        return Err(err(
            "unexpected WAL format; Ultra requires a separate FLUXWAL3 directory",
        ));
    }
    let mut jobs = HashMap::new();
    let mut archived = HashMap::new();
    let mut next_id = 1;
    let mut good = 8u64;
    loop {
        let mut l = [0; 8];
        match reader.read_exact(&mut l) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(err(e)),
        }
        let mut inverse = [0; 8];
        match reader.read_exact(&mut inverse) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(err(e)),
        };
        let len = u64::from_le_bytes(l);
        if u64::from_le_bytes(inverse) != !len {
            return Err(err("frame length checksum mismatch"));
        }
        if !(1..=MAX_FRAME).contains(&len) {
            return Err(err("invalid frame length"));
        }
        let mut bytes = vec![0; len as usize];
        let mut hash = [0; 32];
        match reader
            .read_exact(&mut bytes)
            .and_then(|_| reader.read_exact(&mut hash))
        {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(e) => return Err(err(e)),
        }
        if Sha256::digest(&bytes)[..] != hash[..] {
            return Err(err("checksum mismatch; refusing to open damaged log"));
        }
        let frame: Frame = serde_json::from_slice(&bytes).map_err(err)?;
        if frame.next_id < next_id || frame.next_id == 0 {
            return Err(err("non-monotonic job sequence"));
        }
        next_id = frame.next_id;
        for ev in frame.events {
            match ev {
                Event::Upsert(j) => {
                    if j.id == 0
                        || j.id >= next_id
                        || j.attempt > j.spec.max_attempts
                        || !(1..=16).contains(&j.spec.max_attempts)
                        || j.spec.kind.len() > 64
                        || j.spec.shard_key.len() > 256
                        || j.spec
                            .idempotency_key
                            .as_ref()
                            .is_some_and(|k| k.len() > 256)
                        || serde_json::to_vec(&j.spec.payload)
                            .map_or(true, |v| v.len() > cfg.max_payload_bytes)
                        || j.result.as_ref().is_some_and(|v| {
                            serde_json::to_vec(v).map_or(true, |b| b.len() > cfg.max_result_bytes)
                        })
                    {
                        return Err(err("stored job violates configured limits or invariants"));
                    }
                    store_replay_job(cfg, &mut jobs, &mut archived, j);
                }
                Event::State(patch) => {
                    let mut j = jobs
                        .remove(&patch.id)
                        .or_else(|| archived.remove(&patch.id).map(|p: PackedJob| p.job()))
                        .ok_or_else(|| err("state delta for missing job"))?;
                    patch.apply(&mut j, cfg)?;
                    store_replay_job(cfg, &mut jobs, &mut archived, j);
                }
                Event::Ok(id, attempt, updated_ms, result) => {
                    let mut j = jobs
                        .remove(&id)
                        .or_else(|| archived.remove(&id).map(|p: PackedJob| p.job()))
                        .ok_or_else(|| err("success for missing job"))?;
                    if j.status != Status::Running
                        || j.attempt != attempt
                        || attempt == 0
                        || serde_json::to_vec(&result)
                            .map_or(true, |v| v.len() > cfg.max_result_bytes)
                    {
                        return Err(err("invalid success lease/result"));
                    }
                    j.status = Status::Succeeded;
                    j.result = Some(result);
                    j.updated_ms = updated_ms;
                    j.error = None;
                    store_replay_job(cfg, &mut jobs, &mut archived, j);
                }
                Event::Delete(id) => {
                    jobs.remove(&id);
                    archived.remove(&id);
                }
            }
            if jobs.len() + archived.len() > cfg.max_records {
                return Err(err("WAL replay exceeds configured record limit"));
            }
        }
        good = good.saturating_add(48 + len);
    }
    Ok(((jobs, archived), next_id, good))
}

fn store_replay_job(
    cfg: &Config,
    jobs: &mut HashMap<u64, Job>,
    archived: &mut HashMap<u64, PackedJob>,
    j: Job,
) {
    let id = j.id;
    if cfg.compact_retained
        && let Some(p) = PackedJob::new(&j)
    {
        jobs.remove(&id);
        archived.insert(id, p);
    } else {
        archived.remove(&id);
        jobs.insert(id, j);
    }
}
