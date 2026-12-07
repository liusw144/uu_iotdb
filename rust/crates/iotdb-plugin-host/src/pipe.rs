// Ported from:
// - iotdb-api/pipe-api/src/main/java/org/apache/iotdb/pipe/api/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/agent/
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/pipe/

use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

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
}

/// Metadata for a registered Pipe task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipeMeta {
    pub name: String,
    pub status: PipeStatus,
    pub source_params: BTreeMap<String, String>,
    pub processor_params: BTreeMap<String, String>,
    pub sink_params: BTreeMap<String, String>,
    pub progress: CommitProgressIndex,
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
                if let Ok(dev_p) = PartialPath::parse(device) {
                    if self.pattern.match_full_path(&dev_p) {
                        return Ok(Some(event));
                    }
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
        let tmp = snap.with_extension("snapshot.tmp");
        let bytes = serde_json::to_vec(state).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::MetadataError,
                format!("encode pipe snap: {e}"),
            )
        })?;
        fs::write(&tmp, &bytes).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write pipe snap: {e}"),
            )
        })?;
        fs::rename(&tmp, snap).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("rename pipe snap: {e}"),
            )
        })?;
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
        let meta = PipeMeta {
            name: name.clone(),
            status: PipeStatus::Running,
            source_params,
            processor_params,
            sink_params,
            progress: CommitProgressIndex::default(),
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
