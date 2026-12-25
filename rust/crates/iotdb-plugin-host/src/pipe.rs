// Ported from:
// - iotdb-api/pipe-api/src/main/java/org/apache/iotdb/pipe/api/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/agent/
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/pipe/

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use iotdb_common::{atomic_write_synced, IoTDBError, PartialPath, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

/// Fast IoTDB 2.0.12 wildcard path matcher with $O(1)$ prefix fast-path for `**` patterns
/// (e.g. `root.**`, `root.db.**`) before falling back to [`PartialPath::match_full_path`].
pub fn fast_wildcard_match_pattern(pattern: &str, target: &str) -> bool {
    let pat = pattern.trim();
    if pat.is_empty() || pat == "**" || pat == "root.**" {
        return true;
    }
    if let Some(prefix) = pat.strip_suffix(".**") {
        if !prefix.contains('*') {
            return target == prefix
                || target
                    .strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with('.'));
        }
    }
    if !pat.contains('*') {
        return target == pat
            || target
                .strip_prefix(pat)
                .is_some_and(|rest| rest.starts_with('.'));
    }
    if let (Ok(pp), Ok(tp)) = (PartialPath::parse(pat), PartialPath::parse(target)) {
        return pp.match_full_path(&tp);
    }
    false
}

/// Per-Pipe runtime memory quota & in-flight TsFile throttling policy (IoTDB 2.0.12).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipeRuntimePolicy {
    /// Maximum buffered event memory per Pipe in bytes (default 64 MiB).
    pub max_memory_bytes: u64,
    /// Maximum concurrent in-flight TsFile transfers per Pipe (default 4).
    pub max_inflight_tsfiles: usize,
    /// Initial retry backoff in milliseconds (default 100ms).
    pub initial_backoff_ms: u64,
    /// Maximum retry backoff ceiling in milliseconds (default 5000ms).
    pub max_backoff_ms: u64,
    /// Consecutive failures before engaging circuit breaker pause (default 5).
    pub circuit_breaker_threshold: u32,
}

impl Default for PipeRuntimePolicy {
    fn default() -> Self {
        Self {
            max_memory_bytes: 64 * 1024 * 1024,
            max_inflight_tsfiles: 4,
            initial_backoff_ms: 100,
            max_backoff_ms: 5_000,
            circuit_breaker_threshold: 5,
        }
    }
}

/// Exponential backoff & circuit breaker state for a single Pipe sink connection.
#[derive(Debug, Clone, Default)]
pub struct PipeBackoffState {
    pub consecutive_failures: u32,
    pub next_retry_at: Option<Instant>,
    pub circuit_open: bool,
    pub last_error: Option<String>,
}

impl PipeBackoffState {
    /// Returns `true` if the sink is currently cooling down under backoff / circuit breaker.
    pub fn should_wait(&self) -> bool {
        self.next_retry_at
            .is_some_and(|deadline| Instant::now() < deadline)
    }

    /// Record a sink failure (e.g. unreachable receiver or `SystemReadOnly` disk-full error),
    /// returning the computed backoff delay.
    pub fn record_failure(&mut self, policy: &PipeRuntimePolicy, reason: String) -> Duration {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let shift = self.consecutive_failures.saturating_sub(1).min(10);
        let delay_ms = policy
            .initial_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(policy.max_backoff_ms);
        self.circuit_open = self.consecutive_failures >= policy.circuit_breaker_threshold;
        self.last_error = Some(reason);
        let delay = Duration::from_millis(delay_ms);
        self.next_retry_at = Some(Instant::now() + delay);
        delay
    }

    /// Reset backoff & close circuit breaker upon successful sink delivery.
    pub fn record_success(&mut self) {
        self.consecutive_failures = 0;
        self.next_retry_at = None;
        self.circuit_open = false;
        self.last_error = None;
    }
}

/// Event flowing through an IoTDB Pipe (`PipeSource -> PipeProcessor -> PipeSink`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PipeEvent {
    /// Realtime WAL/MemTable incremental tablet event.
    Tablet {
        commit_index: u64,
        database: String,
        device: String,
        payload: Vec<u8>,
    },
    /// Historical TsFile transfer event.
    TsFile {
        commit_index: u64,
        database: String,
        file_name: String,
        file_bytes: Vec<u8>,
    },
    /// Keepalive / checkpoint marker.
    Heartbeat { commit_index: u64 },
}

impl PipeEvent {
    pub fn commit_index(&self) -> u64 {
        match self {
            PipeEvent::Tablet { commit_index, .. }
            | PipeEvent::TsFile { commit_index, .. }
            | PipeEvent::Heartbeat { commit_index } => *commit_index,
        }
    }
}

/// Pipe lifecycle status (`PipeStatus.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PipeStatus {
    Running,
    Stopped,
    Dropped,
}

/// Persisted progress checkpoint (`CommitProgressIndex`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitProgressIndex {
    pub last_committed_index: u64,
    pub total_events_transferred: u64,
    /// Persisted TsFile checkpoint (`file_name -> committed_byte_offset`), allowing partial
    /// TsFile transfers to resume across network disconnects or restarts.
    #[serde(default)]
    pub synced_tsfiles: BTreeMap<String, u64>,
}

/// Metadata for a registered Pipe task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipeMeta {
    pub name: String,
    pub status: PipeStatus,
    #[serde(default)]
    pub creation_time_ms: i64,
    pub source_params: BTreeMap<String, String>,
    pub processor_params: BTreeMap<String, String>,
    pub sink_params: BTreeMap<String, String>,
    pub progress: CommitProgressIndex,
    #[serde(default)]
    pub exception_message: Option<String>,
}

/// Stage 1: Extracts historical (TsFile) and realtime (Tablet/WAL) events.
pub trait PipeSource: Send + Sync {
    fn poll_events(&self, after_index: u64, max_batch: usize) -> Result<Vec<PipeEvent>>;
}

/// Stage 2: Filters or transforms events (`PipeProcessor.java`).
pub trait PipeProcessor: Send + Sync {
    fn process(&self, event: PipeEvent) -> Result<Option<PipeEvent>>;
}

/// Stage 3: Delivers events to downstream target (`PipeConnector.java`).
pub trait PipeSink: Send + Sync {
    fn transfer(&self, event: &PipeEvent) -> Result<()>;
}

/// Pass-through processor (`DoNothingProcessor`).
pub struct DoNothingProcessor;
impl PipeProcessor for DoNothingProcessor {
    fn process(&self, event: PipeEvent) -> Result<Option<PipeEvent>> {
        Ok(Some(event))
    }
}

/// Path-prefix filter processor for tree-model devices.
pub struct PathFilterProcessor {
    pattern: PartialPath,
}

impl PathFilterProcessor {
    pub fn new(pattern: &str) -> Result<Self> {
        Ok(Self {
            pattern: PartialPath::parse(pattern)?,
        })
    }
}

impl PipeProcessor for PathFilterProcessor {
    fn process(&self, event: PipeEvent) -> Result<Option<PipeEvent>> {
        match &event {
            PipeEvent::Tablet { device, .. } => {
                if fast_wildcard_match_pattern(&self.pattern.to_string(), device) {
                    return Ok(Some(event));
                }
                Ok(None)
            }
            _ => Ok(Some(event)),
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct PipeManagerState {
    pipes: BTreeMap<String, PipeMeta>,
}

/// Manages `CREATE / START / STOP / DROP / SHOW PIPES`, retry queues,
/// and atomic `CommitProgressIndex` checkpoint persistence.
pub struct PipeManager {
    snapshot_path: Option<PathBuf>,
    state: RwLock<PipeManagerState>,
    retry_queues: RwLock<BTreeMap<String, VecDeque<PipeEvent>>>,
}

impl Default for PipeManager {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl PipeManager {
    pub fn new_in_memory() -> Self {
        Self {
            snapshot_path: None,
            state: RwLock::new(PipeManagerState::default()),
            retry_queues: RwLock::new(BTreeMap::new()),
        }
    }

    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("mkdir pipe dir: {e}"),
            )
        })?;
        let snap = dir.join("pipes.snapshot");
        let state = if snap.exists() {
            let bytes = fs::read(&snap).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("read pipe snap: {e}"),
                )
            })?;
            serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::MetadataError,
                    format!("decode pipe snap: {e}"),
                )
            })?
        } else {
            PipeManagerState::default()
        };
        Ok(Self {
            snapshot_path: Some(snap),
            state: RwLock::new(state),
            retry_queues: RwLock::new(BTreeMap::new()),
        })
    }

    fn persist_locked(&self, state: &PipeManagerState) -> Result<()> {
        let Some(ref snap) = self.snapshot_path else {
            return Ok(());
        };
        let bytes = serde_json::to_vec(state).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::MetadataError,
                format!("encode pipe snap: {e}"),
            )
        })?;
        atomic_write_synced(snap, &bytes)?;
        Ok(())
    }

    /// `CREATE PIPE <name> WITH SOURCE (...) PROCESSOR (...) SINK (...)`
    pub fn create_pipe(
        &self,
        name: impl Into<String>,
        source_params: BTreeMap<String, String>,
        processor_params: BTreeMap<String, String>,
        sink_params: BTreeMap<String, String>,
    ) -> Result<PipeMeta> {
        let name = name.into();
        let mut guard = self.state.write();
        if guard.pipes.contains_key(&name) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("pipe '{name}' already exists"),
            ));
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let meta = PipeMeta {
            name: name.clone(),
            status: PipeStatus::Running,
            creation_time_ms: now_ms,
            source_params,
            processor_params,
            sink_params,
            progress: CommitProgressIndex::default(),
            exception_message: None,
        };
        guard.pipes.insert(name, meta.clone());
        self.persist_locked(&guard)?;
        Ok(meta)
    }

    pub fn start_pipe(&self, name: &str) -> Result<()> {
        let mut guard = self.state.write();
        let pipe = guard.pipes.get_mut(name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("pipe '{name}' does not exist"),
            )
        })?;
        pipe.status = PipeStatus::Running;
        self.persist_locked(&guard)
    }

    pub fn stop_pipe(&self, name: &str) -> Result<()> {
        let mut guard = self.state.write();
        let pipe = guard.pipes.get_mut(name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("pipe '{name}' does not exist"),
            )
        })?;
        pipe.status = PipeStatus::Stopped;
        self.persist_locked(&guard)
    }

    pub fn drop_pipe(&self, name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if guard.pipes.remove(name).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("pipe '{name}' does not exist"),
            ));
        }
        self.retry_queues.write().remove(name);
        self.persist_locked(&guard)
    }

    pub fn show_pipes(&self) -> Vec<PipeMeta> {
        self.state.read().pipes.values().cloned().collect()
    }

    pub fn get_pipe(&self, name: &str) -> Option<PipeMeta> {
        self.state.read().pipes.get(name).cloned()
    }

    /// Persists a TsFile chunk checkpoint (`file_name -> committed_offset`) for resume across
    /// disconnects or restarts.
    pub fn update_tsfile_checkpoint(
        &self,
        name: &str,
        file_name: &str,
        committed_offset: u64,
        completed: bool,
    ) -> Result<()> {
        let mut guard = self.state.write();
        if let Some(pipe) = guard.pipes.get_mut(name) {
            pipe.progress
                .synced_tsfiles
                .insert(file_name.to_string(), committed_offset);
            if completed {
                pipe.progress.total_events_transferred += 1;
            }
            self.persist_locked(&guard)?;
        }
        Ok(())
    }

    /// Advances the realtime event `last_committed_index` checkpoint atomically.
    pub fn advance_commit_index(
        &self,
        name: &str,
        commit_index: u64,
        delta_events: u64,
    ) -> Result<()> {
        let mut guard = self.state.write();
        if let Some(pipe) = guard.pipes.get_mut(name) {
            if commit_index > pipe.progress.last_committed_index {
                pipe.progress.last_committed_index = commit_index;
            }
            pipe.progress.total_events_transferred += delta_events;
            pipe.exception_message = None;
            self.persist_locked(&guard)?;
        }
        Ok(())
    }

    /// Records the latest transient sink/source exception message for `SHOW PIPES`.
    pub fn set_exception(&self, name: &str, msg: Option<String>) {
        let mut guard = self.state.write();
        if let Some(pipe) = guard.pipes.get_mut(name) {
            pipe.exception_message = msg;
        }
    }

    /// Pumps up to `max_batch` events from `source` through `processor` into `sink`.
    /// On transient sink errors, failed events are queued for retry and progress is NOT advanced
    /// past the first failed event (guaranteeing at-least-once / zero-loss delivery).
    pub fn pump_once(
        &self,
        name: &str,
        source: &dyn PipeSource,
        processor: &dyn PipeProcessor,
        sink: &dyn PipeSink,
        max_batch: usize,
    ) -> Result<usize> {
        let (status, last_idx) = {
            let guard = self.state.read();
            let pipe = guard.pipes.get(name).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::ExecuteStatementError,
                    format!("pipe '{name}' does not exist"),
                )
            })?;
            (pipe.status, pipe.progress.last_committed_index)
        };
        if status != PipeStatus::Running {
            return Ok(0);
        }

        // First drain any pending retry events, then poll new events after last_idx.
        let mut pending = VecDeque::new();
        if let Some(q) = self.retry_queues.write().get_mut(name) {
            while let Some(ev) = q.pop_front() {
                if ev.commit_index() > last_idx {
                    pending.push_back(ev);
                }
            }
        }
        let max_seen = pending
            .back()
            .map(PipeEvent::commit_index)
            .unwrap_or(last_idx);
        let polled = source.poll_events(max_seen, max_batch)?;
        for ev in polled {
            if ev.commit_index() > max_seen {
                pending.push_back(ev);
            }
        }

        let mut transferred = 0usize;
        let mut new_commit_idx = last_idx;

        while let Some(ev) = pending.pop_front() {
            let ev_idx = ev.commit_index();
            let Some(processed) = processor.process(ev.clone())? else {
                // Filtered out cleanly; advance commit watermark.
                new_commit_idx = new_commit_idx.max(ev_idx);
                continue;
            };
            if let Err(err) = sink.transfer(&processed) {
                // Put back failed event + remaining unprocessed events into retry queue.
                let mut rq = self.retry_queues.write();
                let queue = rq.entry(name.to_string()).or_default();
                queue.push_back(ev);
                while let Some(rem) = pending.pop_front() {
                    queue.push_back(rem);
                }
                // Persist whatever succeeded before the failure.
                if new_commit_idx > last_idx {
                    let mut guard = self.state.write();
                    if let Some(pipe) = guard.pipes.get_mut(name) {
                        pipe.progress.last_committed_index = new_commit_idx;
                        pipe.progress.total_events_transferred += transferred as u64;
                    }
                    self.persist_locked(&guard)?;
                }
                return Err(err);
            }
            new_commit_idx = new_commit_idx.max(ev_idx);
            transferred += 1;
        }

        if new_commit_idx > last_idx {
            let mut guard = self.state.write();
            if let Some(pipe) = guard.pipes.get_mut(name) {
                pipe.progress.last_committed_index = new_commit_idx;
                pipe.progress.total_events_transferred += transferred as u64;
            }
            self.persist_locked(&guard)?;
        }

        Ok(transferred)
    }
}
