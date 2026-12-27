// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/agent/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/receiver/protocol/thrift/IoTDBDataNodeReceiver.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/sink/protocol/thrift/
//! Live Pipe data synchronization runtime:
//! - SQL lifecycle (`CREATE/START/STOP/DROP/SHOW PIPE[S]`, `SHOW CREATE PIPE`) with non-blocking `DROP PIPE`
//! - Realtime Tree & Table write capture (`PipeEventHub`) & historical TsFile pinned collector
//! - Framed Thrift `pipeTransfer` (`HandshakeV2`, `TabletRaw`, `TsFilePiece`, `TsFileSealV2`),
//!   `sendPipeData`, and `sendFile` client + receiver
//! - IoTDB 2.0.12 resilience: `**` fast wildcard matching, TsFile byte-offset checkpoint resume,
//!   per-Pipe memory quota & in-flight TsFile throttling, exponential backoff & circuit breaker.

use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::{parse_host_port, IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_plan_serde::{InsertTabletNode, WritePlanNode};
use iotdb_plugin_host::{
    fast_wildcard_match_pattern, PipeBackoffState, PipeManager, PipeMeta, PipePayload,
    PipeRequestType, PipeRuntimePolicy, PipeStatus, PipeTransferFrame,
};
use iotdb_thrift::client::{
    TPipeTransferReq, TPipeTransferResp, TSyncTransportMetaInfo, TsExecuteStatementResp,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::FastStr;
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege};
use crate::load_export::{
    load_tsfile_into_table_with_options, load_tsfile_into_tree_with_options, LoadTsFileOptions,
};
use crate::rpc::ClientRpcServer;
use crate::tree_write::ensure_device_measurements;
use crate::tsblock::{TsBlock, TsColumn};

/// Default chunk size for TsFile streaming transfer (256 KiB).
pub const PIPE_TSFILE_CHUNK_BYTES: usize = 256 * 1024;
const PIPE_RING_MAX_EVENTS: usize = 65_536;
const PIPE_RING_MAX_BYTES: usize = 128 * 1024 * 1024;

// ===========================================================================
// Realtime Write Capture Hub (shared by M5.1 Pipe & M5.2 Subscription)
// ===========================================================================

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireCell {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float(f32),
    Double(f64),
    Text(String),
    Blob(Vec<u8>),
    Timestamp(i64),
    Date(i32),
}

impl WireCell {
    pub fn from_ts_value(v: Option<&TsValue>) -> Self {
        match v {
            None => Self::Null,
            Some(TsValue::Boolean(b)) => Self::Bool(*b),
            Some(TsValue::Int32(x)) => Self::Int32(*x),
            Some(TsValue::Int64(x)) => Self::Int64(*x),
            Some(TsValue::Float(x)) => Self::Float(*x),
            Some(TsValue::Double(x)) => Self::Double(*x),
            Some(TsValue::Text(b)) | Some(TsValue::String(b)) => {
                Self::Text(String::from_utf8_lossy(b.values()).to_string())
            }
            Some(TsValue::Blob(b)) => Self::Blob(b.values().to_vec()),
            Some(TsValue::Timestamp(x)) => Self::Timestamp(*x),
            Some(TsValue::Date(x)) => Self::Date(*x),
        }
    }

    pub fn to_ts_value(&self) -> Option<TsValue> {
        match self {
            Self::Null => None,
            Self::Bool(b) => Some(TsValue::Boolean(*b)),
            Self::Int32(x) => Some(TsValue::Int32(*x)),
            Self::Int64(x) => Some(TsValue::Int64(*x)),
            Self::Float(x) => Some(TsValue::Float(*x)),
            Self::Double(x) => Some(TsValue::Double(*x)),
            Self::Text(s) => Some(TsValue::Text(Binary::from_str_utf8(s))),
            Self::Blob(b) => Some(TsValue::Blob(Binary::new(b.clone()))),
            Self::Timestamp(x) => Some(TsValue::Timestamp(*x)),
            Self::Date(x) => Some(TsValue::Date(*x)),
        }
    }
}

/// Lossless serialized write payload transferred over `PipePayload::TabletRaw`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapturedWritePayload {
    pub is_table_model: bool,
    pub database: String,
    pub device_or_table: String,
    pub is_aligned: bool,
    pub timestamps: Vec<i64>,
    pub measurements: Vec<String>,
    pub data_types: Vec<u8>,
    /// Column-major cell values: `columns[col_idx][row_idx]`.
    pub columns: Vec<Vec<WireCell>>,
}

/// One indexed realtime event stored in [`PipeEventHub`].
#[derive(Debug, Clone)]
pub struct HubWriteEvent {
    pub commit_index: u64,
    pub is_table_model: bool,
    pub database: String,
    pub device_or_table: String,
    pub is_aligned: bool,
    pub encoded_payload: Vec<u8>,
}

/// Lock-free-checked realtime write event hub shared by Pipe collectors and Subscriptions.
pub struct PipeEventHub {
    active_listeners: AtomicU64,
    subscription_listeners: AtomicU64,
    next_commit_index: AtomicU64,
    inner: Mutex<HubRing>,
}

#[derive(Default)]
struct HubRing {
    events: VecDeque<HubWriteEvent>,
    total_bytes: usize,
}

impl Default for PipeEventHub {
    fn default() -> Self {
        Self::new()
    }
}

impl PipeEventHub {
    pub fn new() -> Self {
        Self {
            active_listeners: AtomicU64::new(0),
            subscription_listeners: AtomicU64::new(0),
            next_commit_index: AtomicU64::new(1),
            inner: Mutex::new(HubRing::default()),
        }
    }

    pub fn set_active_listener_count(&self, count: u64) {
        self.active_listeners.store(count, Ordering::Relaxed);
    }

    pub fn set_subscription_listener_count(&self, count: u64) {
        self.subscription_listeners.store(count, Ordering::Relaxed);
    }

    #[inline]
    pub fn has_listeners(&self) -> bool {
        self.active_listeners.load(Ordering::Relaxed) > 0
            || self.subscription_listeners.load(Ordering::Relaxed) > 0
    }

    pub fn latest_commit_index(&self) -> u64 {
        self.next_commit_index
            .load(Ordering::Relaxed)
            .saturating_sub(1)
    }

    /// Publishes a realtime Tree write (single row or tablet) when at least one Pipe/Topic is active.
    #[allow(clippy::too_many_arguments)]
    pub fn publish_tree_write(
        &self,
        database: &str,
        device: &str,
        is_aligned: bool,
        timestamps: &[i64],
        measurements: &[String],
        data_types: &[TSDataType],
        columns: &[Vec<Option<TsValue>>],
    ) {
        if !self.has_listeners() || timestamps.is_empty() || measurements.is_empty() {
            return;
        }
        let wire_cols: Vec<Vec<WireCell>> = columns
            .iter()
            .map(|col| {
                col.iter()
                    .map(|v| WireCell::from_ts_value(v.as_ref()))
                    .collect()
            })
            .collect();
        let payload = CapturedWritePayload {
            is_table_model: false,
            database: database.to_string(),
            device_or_table: device.to_string(),
            is_aligned,
            timestamps: timestamps.to_vec(),
            measurements: measurements.to_vec(),
            data_types: data_types
                .iter()
                .map(|d| TSDataType::serialize(*d))
                .collect(),
            columns: wire_cols,
        };
        self.push_payload(payload);
    }

    fn push_payload(&self, payload: CapturedWritePayload) {
        let Ok(encoded) = serde_json::to_vec(&payload) else {
            return;
        };
        let commit_index = self.next_commit_index.fetch_add(1, Ordering::Relaxed);
        let bytes = encoded.len();
        let ev = HubWriteEvent {
            commit_index,
            is_table_model: payload.is_table_model,
            database: payload.database,
            device_or_table: payload.device_or_table,
            is_aligned: payload.is_aligned,
            encoded_payload: encoded,
        };
        let mut ring = self.inner.lock();
        ring.total_bytes = ring.total_bytes.saturating_add(bytes);
        ring.events.push_back(ev);
        while ring.events.len() > PIPE_RING_MAX_EVENTS || ring.total_bytes > PIPE_RING_MAX_BYTES {
            if let Some(old) = ring.events.pop_front() {
                ring.total_bytes = ring.total_bytes.saturating_sub(old.encoded_payload.len());
            } else {
                break;
            }
        }
    }

    /// Polls up to `max_batch` events strictly after `after_commit_index`, respecting `max_bytes`.
    pub fn poll_after(
        &self,
        after_commit_index: u64,
        max_batch: usize,
        max_bytes: u64,
    ) -> Vec<HubWriteEvent> {
        let ring = self.inner.lock();
        let mut out = Vec::new();
        let mut acc_bytes = 0u64;
        for ev in &ring.events {
            if ev.commit_index <= after_commit_index {
                continue;
            }
            let sz = ev.encoded_payload.len() as u64;
            if !out.is_empty() && (out.len() >= max_batch || acc_bytes + sz > max_bytes) {
                break;
            }
            acc_bytes += sz;
            out.push(ev.clone());
        }
        out
    }

    pub fn remaining_after(&self, commit_index: u64) -> u64 {
        let latest = self.latest_commit_index();
        latest.saturating_sub(commit_index)
    }
}

// ===========================================================================
// PipeRuntime: Lifecycle, Background Pumpers, Client & Receiver
// ===========================================================================

/// DataNode Pipe runtime managing persistent Pipes, background pump tasks, backoff/circuit
/// breakers, and Receiver TsFile staging.
pub struct PipeRuntime {
    pub manager: PipeManager,
    pub hub: Arc<PipeEventHub>,
    receiver_dir: PathBuf,
    /// Active cancellation tokens per pipe name (enables non-blocking `DROP PIPE`).
    cancellations: RwLock<BTreeMap<String, Arc<AtomicBool>>>,
    /// Per-pipe exponential backoff & circuit breaker state.
    backoffs: Mutex<BTreeMap<String, PipeBackoffState>>,
}

impl Drop for PipeRuntime {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

impl PipeRuntime {
    pub fn open(data_dir: &Path) -> Result<Self> {
        Self::open_with_hub(data_dir, Arc::new(PipeEventHub::new()))
    }

    pub fn open_with_hub(data_dir: &Path, hub: Arc<PipeEventHub>) -> Result<Self> {
        let pipe_dir = data_dir.join("system").join("pipe");
        let receiver_dir = data_dir.join("system").join("pipe_receiver");
        fs::create_dir_all(&receiver_dir)?;
        let manager = PipeManager::open(&pipe_dir)?;
        let running = manager
            .show_pipes()
            .into_iter()
            .filter(|p| p.status == PipeStatus::Running)
            .count() as u64;
        hub.set_active_listener_count(running);
        Ok(Self {
            manager,
            hub,
            receiver_dir,
            cancellations: RwLock::new(BTreeMap::new()),
            backoffs: Mutex::new(BTreeMap::new()),
        })
    }

    fn refresh_listener_count(&self) {
        let running = self
            .manager
            .show_pipes()
            .into_iter()
            .filter(|p| p.status == PipeStatus::Running)
            .count() as u64;
        self.hub.set_active_listener_count(running);
    }

    /// Starts background pump tasks for any persisted `Running` pipes (e.g. on DataNode startup).
    pub fn resume_running_pipes(server: &Arc<ClientRpcServer>) {
        for p in server.pipe_runtime.manager.show_pipes() {
            if p.status == PipeStatus::Running {
                Self::spawn_pipe_pump(server, p.name);
            }
        }
    }

    /// Spawns (or replaces) the background pump task for a single Pipe.
    /// Uses `Weak<ClientRpcServer>` so dropping `ClientRpcServer` never leaks via an `Arc` cycle.
    pub fn spawn_pipe_pump(server: &Arc<ClientRpcServer>, name: String) {
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let cancel = Arc::new(AtomicBool::new(false));
        {
            let mut map = server.pipe_runtime.cancellations.write();
            if let Some(prev) = map.insert(name.clone(), Arc::clone(&cancel)) {
                prev.store(true, Ordering::SeqCst);
            }
        }
        let srv_weak = Arc::downgrade(server);
        handle.spawn(async move {
            while !cancel.load(Ordering::Relaxed) {
                let Some(srv) = srv_weak.upgrade() else {
                    break;
                };
                let Some(meta) = srv.pipe_runtime.manager.get_pipe(&name) else {
                    break;
                };
                if meta.status != PipeStatus::Running {
                    break;
                }
                let should_wait = {
                    let g = srv.pipe_runtime.backoffs.lock();
                    g.get(&name).is_some_and(PipeBackoffState::should_wait)
                };
                if !should_wait {
                    let srv_b = Arc::clone(&srv);
                    let name_b = name.clone();
                    let cancel_b = Arc::clone(&cancel);
                    let _ = tokio::task::spawn_blocking(move || {
                        let _ = pump_pipe_once_internal(&srv_b, &name_b, &cancel_b);
                    })
                    .await;
                }
                drop(srv);
                tokio::time::sleep(Duration::from_millis(80)).await;
            }
        });
    }

    /// Cancels a running pipe immediately (non-blocking) for `STOP PIPE` / `DROP PIPE`.
    pub fn cancel_pipe_nonblocking(&self, name: &str) {
        if let Some(flag) = self.cancellations.write().remove(name) {
            flag.store(true, Ordering::SeqCst);
        }
        self.backoffs.lock().remove(name);
    }

    /// Returns a snapshot of the current backoff state for diagnostics & tests.
    pub fn backoff_state(&self, name: &str) -> Option<PipeBackoffState> {
        self.backoffs.lock().get(name).cloned()
    }

    /// Deterministically runs one full pump cycle (historical TsFiles + realtime events) for `name`.
    pub fn pump_pipe_once(&self, server: &ClientRpcServer, name: &str) -> Result<usize> {
        let cancel = self
            .cancellations
            .read()
            .get(name)
            .cloned()
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        pump_pipe_once_internal(server, name, &cancel)
    }

    /// Shuts down all background Pipe pump tasks.
    pub fn shutdown_all(&self) {
        let flags: Vec<Arc<AtomicBool>> = std::mem::take(&mut *self.cancellations.write())
            .into_values()
            .collect();
        for f in flags {
            f.store(true, Ordering::SeqCst);
        }
    }
}

fn parse_pipe_policy(meta: &PipeMeta) -> PipeRuntimePolicy {
    let mut pol = PipeRuntimePolicy::default();
    if let Some(mb) = meta
        .processor_params
        .get("memory-budget-mb")
        .or_else(|| meta.sink_params.get("memory-budget-mb"))
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        pol.max_memory_bytes = mb.saturating_mul(1024 * 1024);
    }
    if let Some(n) = meta
        .sink_params
        .get("max-inflight-tsfiles")
        .or_else(|| meta.source_params.get("max-inflight-tsfiles"))
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&v| v > 0)
    {
        pol.max_inflight_tsfiles = n;
    }
    if let Some(ms) = meta
        .sink_params
        .get("initial-backoff-ms")
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        pol.initial_backoff_ms = ms;
    }
    if let Some(ms) = meta
        .sink_params
        .get("max-backoff-ms")
        .and_then(|s| s.parse::<u64>().ok())
        .filter(|&v| v > 0)
    {
        pol.max_backoff_ms = ms;
    }
    pol
}

fn resolve_sink_endpoints(sink_params: &BTreeMap<String, String>) -> Result<Vec<String>> {
    if let Some(urls) = sink_params
        .get("node-urls")
        .or_else(|| sink_params.get("sink.node-urls"))
        .or_else(|| sink_params.get("connector.node-urls"))
    {
        let eps: Vec<String> = urls
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if !eps.is_empty() {
            return Ok(eps);
        }
    }
    if let (Some(ip), Some(port)) = (
        sink_params
            .get("ip")
            .or_else(|| sink_params.get("sink.ip"))
            .or_else(|| sink_params.get("connector.ip")),
        sink_params
            .get("port")
            .or_else(|| sink_params.get("sink.port"))
            .or_else(|| sink_params.get("connector.port")),
    ) {
        return Ok(vec![format!("{ip}:{port}")]);
    }
    Err(IoTDBError::status(
        TSStatusCode::IllegalParameter,
        "Pipe SINK requires 'node-urls' (or 'ip' and 'port')",
    ))
}

fn pipe_bool_param(params: &BTreeMap<String, String>, keys: &[&str], default: bool) -> bool {
    for k in keys {
        if let Some(v) = params.get(*k) {
            return v.eq_ignore_ascii_case("true");
        }
    }
    default
}

fn pipe_pattern(source_params: &BTreeMap<String, String>) -> String {
    source_params
        .get("pattern")
        .or_else(|| source_params.get("path"))
        .or_else(|| source_params.get("source.pattern"))
        .or_else(|| source_params.get("source.path"))
        .or_else(|| source_params.get("extractor.pattern"))
        .cloned()
        .unwrap_or_else(|| "root.**".to_string())
}

fn pump_pipe_once_internal(
    server: &ClientRpcServer,
    name: &str,
    cancel: &AtomicBool,
) -> Result<usize> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(0);
    }
    let Some(meta) = server.pipe_runtime.manager.get_pipe(name) else {
        return Ok(0);
    };
    if meta.status != PipeStatus::Running {
        return Ok(0);
    }
    let policy = parse_pipe_policy(&meta);
    let endpoints = resolve_sink_endpoints(&meta.sink_params)?;
    let sink_user = meta
        .sink_params
        .get("username")
        .or_else(|| meta.sink_params.get("sink.username"))
        .cloned()
        .unwrap_or_else(|| "root".to_string());
    let sink_pass = meta
        .sink_params
        .get("password")
        .or_else(|| meta.sink_params.get("sink.password"))
        .cloned()
        .unwrap_or_else(|| "root".to_string());
    let pattern = pipe_pattern(&meta.source_params);
    let history_enabled = pipe_bool_param(
        &meta.source_params,
        &["history.enable", "source.history.enable"],
        true,
    );
    let realtime_enabled = pipe_bool_param(
        &meta.source_params,
        &["realtime.enable", "source.realtime.enable"],
        true,
    );
    let chunk_bytes = meta
        .sink_params
        .get("tsfile-chunk-bytes")
        .and_then(|s| s.parse::<usize>().ok())
        .filter(|&v| v >= 1024)
        .unwrap_or(PIPE_TSFILE_CHUNK_BYTES);

    // Check if there is any pending historical or realtime work before opening TCP connection.
    let (closed_files, _pin_guards) = if history_enabled {
        server.storage.list_and_pin_closed_tsfiles()
    } else {
        (Vec::new(), Vec::new())
    };
    let mut pending_tsfiles: Vec<(String, PathBuf, u64, u64)> = Vec::new();
    for (db, path, len) in closed_files {
        if !pattern_may_overlap_database(&pattern, &db) {
            continue;
        }
        let Some(fname) = path
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_string)
        else {
            continue;
        };
        let key = format!("{db}/{fname}");
        let synced_offset = meta.progress.synced_tsfiles.get(&key).copied().unwrap_or(0);
        if synced_offset < len || (len == 0 && !meta.progress.synced_tsfiles.contains_key(&key)) {
            pending_tsfiles.push((db, path, len, synced_offset));
            if pending_tsfiles.len() >= policy.max_inflight_tsfiles {
                break;
            }
        }
    }

    let pending_realtime = if realtime_enabled {
        server.pipe_runtime.hub.poll_after(
            meta.progress.last_committed_index,
            256,
            policy.max_memory_bytes,
        )
    } else {
        Vec::new()
    };

    if pending_tsfiles.is_empty() && pending_realtime.is_empty() {
        return Ok(0);
    }

    // Connect & handshake with target receiver.
    let mut client = match ThriftPipeClient::connect_any(&endpoints, Duration::from_secs(3)) {
        Ok(c) => c,
        Err(e) => {
            record_pipe_failure(server, name, &policy, &e);
            return Err(e);
        }
    };
    if let Err(e) = client.handshake(&sink_user, &sink_pass) {
        record_pipe_failure(server, name, &policy, &e);
        return Err(e);
    }

    let mut transferred = 0usize;

    // 1. Stream pinned historical TsFiles with chunk-level checkpoint resume.
    for (db, path, total_len, start_offset) in pending_tsfiles {
        if cancel.load(Ordering::Relaxed) {
            return Ok(transferred);
        }
        let fname = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("data.tsfile")
            .to_string();
        let ckpt_key = format!("{db}/{fname}");
        let wire_file_name = format!("{name}__{fname}");
        let mut f = fs::File::open(&path)?;
        let mut offset = start_offset;
        if offset > 0 {
            f.seek(SeekFrom::Start(offset))?;
        }
        let mut buf = vec![0u8; chunk_bytes];
        while offset < total_len {
            if cancel.load(Ordering::Relaxed) {
                return Ok(transferred);
            }
            let n = f.read(&mut buf)?;
            if n == 0 {
                break;
            }
            let piece = PipePayload::TsFilePiece {
                file_name: wire_file_name.clone(),
                start_offset: offset,
                piece_bytes: buf[..n].to_vec(),
            };
            if let Err(e) = client.transfer_payload(&piece) {
                record_pipe_failure(server, name, &policy, &e);
                return Err(e);
            }
            offset += n as u64;
            server
                .pipe_runtime
                .manager
                .update_tsfile_checkpoint(name, &ckpt_key, offset, false)?;
        }
        let is_table_model = !db.starts_with("root.");
        let seal = PipePayload::TsFileSealV2 {
            file_name: wire_file_name,
            file_length: total_len,
            database: db,
            is_table_model,
        };
        if let Err(e) = client.transfer_payload(&seal) {
            record_pipe_failure(server, name, &policy, &e);
            return Err(e);
        }
        server
            .pipe_runtime
            .manager
            .update_tsfile_checkpoint(name, &ckpt_key, total_len, true)?;
        transferred += 1;
    }

    // 2. Stream realtime Tablet events after `last_committed_index`.
    let mut last_ok_idx = meta.progress.last_committed_index;
    let mut rt_sent = 0u64;
    for ev in pending_realtime {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let matches = event_matches_pattern(&pattern, &ev);
        if !matches {
            last_ok_idx = last_ok_idx.max(ev.commit_index);
            continue;
        }
        let payload = PipePayload::TabletRaw {
            is_table_model: ev.is_table_model,
            database: ev.database.clone(),
            device_or_table: ev.device_or_table.clone(),
            is_aligned: ev.is_aligned,
            raw_bytes: ev.encoded_payload.clone(),
        };
        if let Err(e) = client.transfer_payload(&payload) {
            if last_ok_idx > meta.progress.last_committed_index {
                let _ =
                    server
                        .pipe_runtime
                        .manager
                        .advance_commit_index(name, last_ok_idx, rt_sent);
            }
            record_pipe_failure(server, name, &policy, &e);
            return Err(e);
        }
        last_ok_idx = last_ok_idx.max(ev.commit_index);
        rt_sent += 1;
        transferred += 1;
    }

    if last_ok_idx > meta.progress.last_committed_index {
        server
            .pipe_runtime
            .manager
            .advance_commit_index(name, last_ok_idx, rt_sent)?;
    }

    {
        let mut g = server.pipe_runtime.backoffs.lock();
        g.entry(name.to_string()).or_default().record_success();
    }
    server.pipe_runtime.manager.set_exception(name, None);
    Ok(transferred)
}

fn record_pipe_failure(
    server: &ClientRpcServer,
    name: &str,
    policy: &PipeRuntimePolicy,
    err: &IoTDBError,
) {
    let msg = err.to_string();
    {
        let mut g = server.pipe_runtime.backoffs.lock();
        g.entry(name.to_string())
            .or_default()
            .record_failure(policy, msg.clone());
    }
    server.pipe_runtime.manager.set_exception(name, Some(msg));
}

// ===========================================================================
// Framed Thrift Binary PipeTransfer Client
// ===========================================================================

struct ThriftPipeClient {
    stream: TcpStream,
    seq: i32,
}

impl ThriftPipeClient {
    fn connect_any(endpoints: &[String], timeout: Duration) -> Result<Self> {
        let mut last_err = None;
        for ep in endpoints {
            let Ok((host, port)) = parse_host_port(ep) else {
                last_err = Some(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid Pipe sink endpoint '{ep}'"),
                ));
                continue;
            };
            let Ok(addrs) = (host.as_str(), port).to_socket_addrs() else {
                last_err = Some(IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("failed to resolve Pipe sink '{ep}'"),
                ));
                continue;
            };
            for sock in addrs {
                match TcpStream::connect_timeout(&sock, timeout) {
                    Ok(s) => {
                        let _ = s.set_nodelay(true);
                        let _ = s.set_read_timeout(Some(Duration::from_secs(10)));
                        let _ = s.set_write_timeout(Some(Duration::from_secs(10)));
                        return Ok(Self { stream: s, seq: 1 });
                    }
                    Err(e) => {
                        last_err = Some(IoTDBError::status(
                            TSStatusCode::InternalRequestTimeOut,
                            format!("connect Pipe sink '{ep}' failed: {e}"),
                        ));
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "no reachable Pipe sink endpoints",
            )
        }))
    }

    fn handshake(&mut self, username: &str, password: &str) -> Result<()> {
        let payload = PipePayload::HandshakeV2 {
            timestamp_precision: "ms".to_string(),
            cluster_id: "uu-iotdb".to_string(),
            username: username.to_string(),
            password: password.to_string(),
        };
        self.transfer_payload(&payload)
    }

    fn transfer_payload(&mut self, payload: &PipePayload) -> Result<()> {
        let frame = payload.to_frame();
        let req = TPipeTransferReq {
            version: frame.version,
            r#type: frame.req_type as i16,
            body: Bytes::from(frame.body),
        };
        let resp = self.call_pipe_transfer(&req)?;
        if resp.status.code == TSStatusCode::SuccessStatus.code() {
            Ok(())
        } else {
            let code = TSStatusCode::from_code(resp.status.code)
                .unwrap_or(TSStatusCode::InternalServerError);
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| format!("Pipe receiver returned status {}", resp.status.code));
            Err(IoTDBError::status(code, msg))
        }
    }

    fn call_pipe_transfer(&mut self, req: &TPipeTransferReq) -> Result<TPipeTransferResp> {
        let seq = self.seq;
        self.seq = self.seq.wrapping_add(1);

        let mut payload = BytesMut::new();
        {
            let mut oprot = TBinaryProtocol::new(&mut payload, true);
            oprot
                .write_message_begin(&TMessageIdentifier {
                    name: FastStr::from("pipeTransfer"),
                    message_type: TMessageType::Call,
                    sequence_number: seq,
                })
                .map_err(thrift_io_err)?;
            oprot
                .write_struct_begin(&TStructIdentifier {
                    name: "pipeTransfer_args",
                })
                .map_err(thrift_io_err)?;
            // `client.thrift:698`: `pipeTransfer(TPipeTransferReq req)` has no explicit field ID => `-1`.
            oprot
                .write_field_begin(TType::Struct, -1)
                .map_err(thrift_io_err)?;
            req.encode(&mut oprot).map_err(thrift_io_err)?;
            oprot.write_field_end().map_err(thrift_io_err)?;
            oprot.write_field_stop().map_err(thrift_io_err)?;
            oprot.write_struct_end().map_err(thrift_io_err)?;
            oprot.write_message_end().map_err(thrift_io_err)?;
        }

        let mut wire = BytesMut::with_capacity(4 + payload.len());
        wire.put_i32(payload.len() as i32);
        wire.put_slice(&payload);
        self.stream.write_all(&wire).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("Pipe write failed: {e}"),
            )
        })?;
        self.stream.flush().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("Pipe flush failed: {e}"),
            )
        })?;

        let mut len_buf = [0u8; 4];
        self.stream.read_exact(&mut len_buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("Pipe read header failed: {e}"),
            )
        })?;
        let rlen = i32::from_be_bytes(len_buf);
        if rlen <= 0 || rlen > 32 * 1024 * 1024 {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("invalid Pipe reply frame length: {rlen}"),
            ));
        }
        let mut rbody = vec![0u8; rlen as usize];
        self.stream.read_exact(&mut rbody).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("Pipe read body failed: {e}"),
            )
        })?;

        let mut raw = Bytes::from(rbody);
        let mut iprot = TBinaryProtocol::new(&mut raw, true);
        let msg = iprot.read_message_begin().map_err(thrift_io_err)?;
        if msg.message_type != TMessageType::Reply {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("unexpected Pipe reply message type: {:?}", msg.message_type),
            ));
        }
        iprot.read_struct_begin().map_err(thrift_io_err)?;
        let mut resp = TPipeTransferResp::default();
        loop {
            let f = iprot.read_field_begin().map_err(thrift_io_err)?;
            if f.field_type == TType::Stop {
                break;
            }
            if f.id == Some(0) {
                resp = TPipeTransferResp::decode(&mut iprot).map_err(thrift_io_err)?;
            } else {
                iprot.skip(f.field_type).map_err(thrift_io_err)?;
            }
            iprot.read_field_end().map_err(thrift_io_err)?;
        }
        iprot.read_struct_end().map_err(thrift_io_err)?;
        iprot.read_message_end().map_err(thrift_io_err)?;
        Ok(resp)
    }
}

fn thrift_io_err(e: impl std::fmt::Display) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("Pipe Thrift codec error: {e}"),
    )
}

// ===========================================================================
// Thrift Pipe Receiver (`pipeTransfer`, `sendPipeData`, `sendFile`)
// ===========================================================================

const MAX_PIPE_TSFILE_BYTES: u64 = 4 * 1024 * 1024 * 1024; // 4 GiB

fn pattern_may_overlap_database(pattern: &str, db: &str) -> bool {
    if fast_wildcard_match_pattern(pattern, db) {
        return true;
    }
    let pat_segs: Vec<&str> = pattern.split('.').collect();
    let db_segs: Vec<&str> = db.split('.').collect();
    for (idx, db_seg) in db_segs.iter().enumerate() {
        let Some(&pat_seg) = pat_segs.get(idx) else {
            return false;
        };
        if pat_seg == "**" {
            return true;
        }
        if !fast_wildcard_match_pattern(pat_seg, db_seg) {
            return false;
        }
    }
    true
}

fn event_matches_pattern(pattern: &str, ev: &HubWriteEvent) -> bool {
    if fast_wildcard_match_pattern(pattern, &ev.device_or_table)
        || fast_wildcard_match_pattern(pattern, &ev.database)
    {
        return true;
    }
    if let Ok(captured) = serde_json::from_slice::<CapturedWritePayload>(&ev.encoded_payload) {
        for m in &captured.measurements {
            let full = format!("{}.{m}", ev.device_or_table);
            if fast_wildcard_match_pattern(pattern, &full) {
                return true;
            }
        }
    }
    false
}

/// Handles Thrift `TPipeTransferResp pipeTransfer(TPipeTransferReq req)` on Receiver DataNode.
pub fn handle_pipe_transfer(
    server: &ClientRpcServer,
    req: TPipeTransferReq,
    authed_user: &mut Option<String>,
) -> TPipeTransferResp {
    let req_type = match PipeRequestType::from_i16(req.r#type) {
        Ok(t) => t,
        Err(e) => {
            return TPipeTransferResp {
                status: ts_err_status(e.status_code(), e.to_string()),
                body: None,
            };
        }
    };
    let frame = PipeTransferFrame {
        version: req.version,
        req_type,
        body: req.body.to_vec(),
    };
    match apply_pipe_frame(server, &frame, authed_user) {
        Ok(()) => TPipeTransferResp {
            status: TsStatus {
                code: TSStatusCode::SuccessStatus.code(),
                ..Default::default()
            },
            body: None,
        },
        Err(e) => TPipeTransferResp {
            status: ts_err_status(e.status_code(), e.to_string()),
            body: None,
        },
    }
}

/// Handles legacy Thrift `TSStatus sendPipeData(1: binary buff)` on Receiver DataNode.
pub fn handle_send_pipe_data(
    server: &ClientRpcServer,
    buff: Bytes,
    authed_user: &mut Option<String>,
) -> TsStatus {
    let frame = match PipeTransferFrame::decode(buff.as_ref()) {
        Ok(f) => f,
        Err(e) => return ts_err_status(e.status_code(), e.to_string()),
    };
    match apply_pipe_frame(server, &frame, authed_user) {
        Ok(()) => TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        Err(e) => ts_err_status(e.status_code(), e.to_string()),
    }
}

/// Handles legacy Thrift `TSStatus sendFile(1: TSyncTransportMetaInfo metaInfo, 2: binary buff)`.
pub fn handle_send_file(
    server: &ClientRpcServer,
    meta: TSyncTransportMetaInfo,
    buff: Bytes,
    authed_user: &mut Option<String>,
) -> TsStatus {
    if let Err(e) = server.storage.check_writable() {
        return ts_err_status(e.status_code(), e.to_string());
    }
    let piece = PipePayload::TsFilePiece {
        file_name: meta.file_name.to_string(),
        start_offset: meta.start_index.max(0) as u64,
        piece_bytes: buff.to_vec(),
    };
    match apply_pipe_frame(server, &piece.to_frame(), authed_user) {
        Ok(()) => TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        Err(e) => ts_err_status(e.status_code(), e.to_string()),
    }
}

fn check_pipe_write_priv(auth: &Authorizer, user: &str) -> Result<()> {
    let ok = [
        SystemPrivilege::UsePipe,
        SystemPrivilege::System,
        SystemPrivilege::Maintain,
    ]
    .iter()
    .any(|&p| auth.check_system_privilege(user, p).is_ok());
    if ok {
        Ok(())
    } else {
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("user '{user}' lacks USE_PIPE / SYSTEM / MAINTAIN privilege for Pipe transfer"),
        ))
    }
}

fn apply_pipe_frame(
    server: &ClientRpcServer,
    frame: &PipeTransferFrame,
    authed_user: &mut Option<String>,
) -> Result<()> {
    if !matches!(
        frame.req_type,
        PipeRequestType::HandshakeV1 | PipeRequestType::HandshakeV2
    ) && authed_user.is_none()
    {
        return Err(IoTDBError::status(
            TSStatusCode::NotLogin,
            "Pipe handshake required before data transfer",
        ));
    }
    let payload = PipePayload::from_frame(frame)?;
    match payload {
        PipePayload::HandshakeV2 {
            username, password, ..
        } => {
            server.storage.check_writable()?;
            let user = if username.is_empty() {
                "root"
            } else {
                username.as_str()
            };
            server.auth.authenticate(user, &password)?;
            check_pipe_write_priv(&server.auth, user)?;
            *authed_user = Some(user.to_string());
            Ok(())
        }
        PipePayload::TabletRaw { raw_bytes, .. } => {
            if authed_user.is_none() {
                return Err(IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "Pipe handshake required before TabletRaw transfer",
                ));
            }
            server.storage.check_writable()?;
            let captured: CapturedWritePayload =
                serde_json::from_slice(&raw_bytes).map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid Pipe TabletRaw payload: {e}"),
                    )
                })?;
            apply_captured_write(server, captured)
        }
        PipePayload::TsFilePiece {
            file_name,
            start_offset,
            piece_bytes,
        } => {
            if authed_user.is_none() {
                return Err(IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "Pipe handshake required before TsFilePiece transfer",
                ));
            }
            server.storage.check_writable()?;
            let end_offset = start_offset
                .checked_add(piece_bytes.len() as u64)
                .ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        "TsFilePiece offset overflow",
                    )
                })?;
            if end_offset > MAX_PIPE_TSFILE_BYTES {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("Pipe TsFile '{file_name}' exceeds {MAX_PIPE_TSFILE_BYTES} byte limit"),
                ));
            }
            let safe_name = sanitize_pipe_filename(&file_name)?;
            let part_path = server
                .pipe_runtime
                .receiver_dir
                .join(format!("{safe_name}.part"));
            fs::create_dir_all(&server.pipe_runtime.receiver_dir)?;
            let mut f = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(false)
                .open(&part_path)?;
            let cur_len = f.metadata()?.len();
            if start_offset > cur_len {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!(
                        "non-contiguous Pipe TsFilePiece offset {start_offset} (current len {cur_len})"
                    ),
                ));
            }
            f.seek(SeekFrom::Start(start_offset))?;
            f.write_all(&piece_bytes)?;
            f.flush()?;
            Ok(())
        }
        PipePayload::TsFileSealV2 {
            file_name,
            file_length,
            database,
            is_table_model,
        } => {
            if authed_user.is_none() {
                return Err(IoTDBError::status(
                    TSStatusCode::NotLogin,
                    "Pipe handshake required before TsFileSealV2",
                ));
            }
            server.storage.check_writable()?;
            let safe_name = sanitize_pipe_filename(&file_name)?;
            let part_path = server
                .pipe_runtime
                .receiver_dir
                .join(format!("{safe_name}.part"));
            let final_path = server.pipe_runtime.receiver_dir.join(&safe_name);
            let actual_len = fs::metadata(&part_path)?.len();
            if actual_len != file_length {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!(
                        "Pipe TsFileSeal length mismatch for '{safe_name}': expected {file_length}, got {actual_len}"
                    ),
                ));
            }
            if final_path.exists() {
                let _ = fs::remove_file(&final_path);
            }
            fs::rename(&part_path, &final_path)?;

            let opts = LoadTsFileOptions {
                on_success_delete: true,
                database_level: None,
                database_name: if database.is_empty() {
                    None
                } else {
                    Some(database.clone())
                },
                ..Default::default()
            };
            if is_table_model {
                load_tsfile_into_table_with_options(
                    &final_path,
                    &database,
                    &server.catalog,
                    &server.storage,
                    &opts,
                )?;
            } else {
                load_tsfile_into_tree_with_options(
                    &final_path,
                    &server.tree_schema,
                    &server.storage,
                    &server.tree_write_config,
                    &opts,
                )?;
                server.tree_last_cache.invalidate_prefix("root.");
            }
            Ok(())
        }
    }
}

fn sanitize_pipe_filename(raw: &str) -> Result<String> {
    if raw.is_empty() || raw.contains("..") || raw.contains('/') || raw.contains('\\') {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid Pipe staged file name '{raw}'"),
        ));
    }
    Ok(raw.to_string())
}

fn apply_captured_write(server: &ClientRpcServer, cap: CapturedWritePayload) -> Result<()> {
    if cap.is_table_model {
        return Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "table-model raw tablet replay not yet enabled; use TsFile pipe mode",
        ));
    }
    let dev_path = PartialPath::parse(&cap.device_or_table)?;
    let dts: Vec<TSDataType> = cap
        .data_types
        .iter()
        .map(|&b| {
            TSDataType::deserialize(b).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid dtype: {e}"),
                )
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let opt_dts: Vec<Option<TSDataType>> = dts.iter().copied().map(Some).collect();

    let (db, schemas) = ensure_device_measurements(
        &dev_path,
        &cap.measurements,
        &opt_dts,
        cap.is_aligned,
        &server.tree_schema,
        &server.tree_write_config,
    )?;
    server.storage.check_database_space_quota(&db)?;
    let ts_cols: Vec<Vec<Option<TsValue>>> = cap
        .columns
        .iter()
        .map(|c| c.iter().map(WireCell::to_ts_value).collect())
        .collect();
    for (ci, m) in cap.measurements.iter().enumerate() {
        if let Some(col) = ts_cols.get(ci) {
            for (ri, v_opt) in col.iter().enumerate() {
                if let (Some(&ts), Some(val)) = (cap.timestamps.get(ri), v_opt) {
                    server.tree_last_cache.update(
                        format!("{}.{m}", cap.device_or_table),
                        ts,
                        val.clone(),
                        dts[ci],
                    );
                }
            }
        }
    }
    let node = InsertTabletNode {
        plan_node_id: "0".to_string(),
        search_index: 0,
        device_path: cap.device_or_table.clone(),
        is_aligned: cap.is_aligned,
        times: cap.timestamps.clone(),
        schemas,
        columns: ts_cols.clone(),
    };
    let region = server.storage.get_or_open_tree_region(&db)?;
    region.lock().write(&WritePlanNode::InsertTablet(node))?;
    // Forward into receiver's own PipeEventHub to support bidirectional / chained sync!
    if server.pipe_runtime.hub.has_listeners() {
        server.pipe_runtime.hub.publish_tree_write(
            &db,
            &cap.device_or_table,
            cap.is_aligned,
            &cap.timestamps,
            &cap.measurements,
            &dts,
            &ts_cols,
        );
    }
    Ok(())
}

// ===========================================================================
// Pipe SQL Parser & Executor (`CREATE/START/STOP/DROP/SHOW PIPE[S]`, `SHOW CREATE PIPE`)
// ===========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipeSqlCommand {
    Create {
        name: String,
        if_not_exists: bool,
        source_params: BTreeMap<String, String>,
        processor_params: BTreeMap<String, String>,
        sink_params: BTreeMap<String, String>,
    },
    Start {
        name: String,
    },
    Stop {
        name: String,
    },
    Drop {
        name: String,
        if_exists: bool,
    },
    ShowPipes {
        name: Option<String>,
    },
    ShowCreatePipe {
        name: String,
    },
}

/// Parses Pipe management SQL statements (shared by Tree & Table dialects).
/// Returns `Ok(None)` if `raw_sql` is not a Pipe statement.
pub fn parse_pipe_sql(raw_sql: &str) -> Result<Option<PipeSqlCommand>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let words: Vec<&str> = trimmed.split_whitespace().collect();
    if words.len() < 2 {
        return Ok(None);
    }
    let w0 = words[0].to_ascii_uppercase();
    let w1 = words[1].to_ascii_uppercase();

    // `SHOW PIPES [<name>]` or `SHOW PIPE [<name>]`
    if w0 == "SHOW" && (w1 == "PIPES" || w1 == "PIPE") {
        let name = words.get(2).map(|s| unquote_ident(s));
        return Ok(Some(PipeSqlCommand::ShowPipes { name }));
    }
    // `SHOW CREATE PIPE <name>`
    if w0 == "SHOW"
        && w1 == "CREATE"
        && words.get(2).is_some_and(|w| w.eq_ignore_ascii_case("PIPE"))
    {
        let Some(name) = words.get(3) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `SHOW CREATE PIPE <pipe_name>`",
            ));
        };
        return Ok(Some(PipeSqlCommand::ShowCreatePipe {
            name: unquote_ident(name),
        }));
    }
    // `START PIPE <name>`
    if w0 == "START" && w1 == "PIPE" {
        let Some(name) = words.get(2) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `START PIPE <pipe_name>`",
            ));
        };
        return Ok(Some(PipeSqlCommand::Start {
            name: unquote_ident(name),
        }));
    }
    // `STOP PIPE <name>`
    if w0 == "STOP" && w1 == "PIPE" {
        let Some(name) = words.get(2) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `STOP PIPE <pipe_name>`",
            ));
        };
        return Ok(Some(PipeSqlCommand::Stop {
            name: unquote_ident(name),
        }));
    }
    // `DROP PIPE [IF EXISTS] <name>`
    if w0 == "DROP" && w1 == "PIPE" {
        if words.len() >= 5
            && words[2].eq_ignore_ascii_case("IF")
            && words[3].eq_ignore_ascii_case("EXISTS")
        {
            return Ok(Some(PipeSqlCommand::Drop {
                name: unquote_ident(words[4]),
                if_exists: true,
            }));
        }
        let Some(name) = words.get(2) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `DROP PIPE [IF EXISTS] <pipe_name>`",
            ));
        };
        return Ok(Some(PipeSqlCommand::Drop {
            name: unquote_ident(name),
            if_exists: false,
        }));
    }
    // `CREATE PIPE [IF NOT EXISTS] <name> [WITH SOURCE|EXTRACTOR (...)] [[WITH] PROCESSOR (...)] [[WITH] SINK|CONNECTOR (...)]`
    if w0 == "CREATE" && w1 == "PIPE" {
        return parse_create_pipe(trimmed).map(Some);
    }

    Ok(None)
}

fn parse_create_pipe(trimmed: &str) -> Result<PipeSqlCommand> {
    // Strip leading `CREATE PIPE`
    let after_create = trimmed[6..].trim_start();
    let mut rest = after_create[4..].trim_start();
    let mut if_not_exists = false;
    let up = rest.to_ascii_uppercase();
    if up.starts_with("IF ") {
        let parts: Vec<&str> = rest.splitn(4, char::is_whitespace).collect();
        if parts.len() >= 4
            && parts[0].eq_ignore_ascii_case("IF")
            && parts[1].eq_ignore_ascii_case("NOT")
            && parts[2].eq_ignore_ascii_case("EXISTS")
        {
            if_not_exists = true;
            rest = parts[3].trim_start();
        }
    }

    // Extract pipe name up to whitespace or `(`
    let name_end = rest
        .find(|c: char| c.is_whitespace() || c == '(')
        .unwrap_or(rest.len());
    let name = unquote_ident(&rest[..name_end]);
    if name.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "missing pipe name in CREATE PIPE",
        ));
    }
    let mut cursor = rest[name_end..].trim_start();

    let mut source_params = BTreeMap::new();
    let mut processor_params = BTreeMap::new();
    let mut sink_params = BTreeMap::new();

    while !cursor.is_empty() {
        let cur_up = cursor.to_ascii_uppercase();
        if cur_up.starts_with("WITH ") {
            cursor = cursor[5..].trim_start();
            continue;
        }
        let section_end = cursor
            .find(|c: char| c.is_whitespace() || c == '(')
            .unwrap_or(cursor.len());
        let section = cursor[..section_end].to_ascii_uppercase();
        cursor = cursor[section_end..].trim_start();
        if !cursor.starts_with('(') {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("expected '(' after '{section}' in CREATE PIPE"),
            ));
        }
        let close = find_matching_paren(cursor).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("unclosed '(' in CREATE PIPE section '{section}'"),
            )
        })?;
        let kv_inner = &cursor[1..close];
        let parsed = parse_kv_map(kv_inner)?;
        match section.as_str() {
            "SOURCE" | "EXTRACTOR" => source_params.extend(parsed),
            "PROCESSOR" => processor_params.extend(parsed),
            "SINK" | "CONNECTOR" => sink_params.extend(parsed),
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    format!("unknown CREATE PIPE clause '{other}'"),
                ));
            }
        }
        cursor = cursor[close + 1..].trim_start();
    }

    Ok(PipeSqlCommand::Create {
        name,
        if_not_exists,
        source_params,
        processor_params,
        sink_params,
    })
}

fn find_matching_paren(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

fn parse_kv_map(inner: &str) -> Result<BTreeMap<String, String>> {
    let mut map = BTreeMap::new();
    let items = split_top_level_commas(inner);
    for item in items {
        let t = item.trim();
        if t.is_empty() {
            continue;
        }
        let Some((k, v)) = t.split_once('=') else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("expected `'key'='value'` in CREATE PIPE, got '{t}'"),
            ));
        };
        let key = unquote_ident(k).to_ascii_lowercase();
        let val = unquote_ident(v);
        if key.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "empty parameter key in CREATE PIPE",
            ));
        }
        map.insert(key, val);
    }
    Ok(map)
}

fn split_top_level_commas(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        if b == b',' {
            out.push(s[start..i].to_string());
            start = i + 1;
        }
    }
    if start <= s.len() {
        out.push(s[start..].to_string());
    }
    out
}

fn unquote_ident(s: &str) -> String {
    let t = s.trim();
    if t.len() >= 2
        && ((t.starts_with('\'') && t.ends_with('\''))
            || (t.starts_with('"') && t.ends_with('"'))
            || (t.starts_with('`') && t.ends_with('`')))
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

fn check_pipe_privilege(
    auth: &Authorizer,
    audit: &crate::guard::AuditLogger,
    user: &str,
    cmd: &PipeSqlCommand,
    raw_sql: &str,
) -> Result<()> {
    let allowed: &[SystemPrivilege] = match cmd {
        PipeSqlCommand::ShowPipes { .. } | PipeSqlCommand::ShowCreatePipe { .. } => &[
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
            SystemPrivilege::Audit,
        ],
        PipeSqlCommand::Create { .. }
        | PipeSqlCommand::Start { .. }
        | PipeSqlCommand::Stop { .. }
        | PipeSqlCommand::Drop { .. } => &[SystemPrivilege::System, SystemPrivilege::Maintain],
    };
    if allowed
        .iter()
        .any(|&p| auth.check_system_privilege(user, p).is_ok())
    {
        Ok(())
    } else {
        audit.record(user, "PIPE_SQL", raw_sql, TSStatusCode::NoPermission);
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("user '{user}' lacks system privilege for Pipe SQL"),
        ))
    }
}

/// Unified entry point for executing Pipe management SQL across Thrift RPC and REST
/// (both Tree & Table dialects). Spawns background pumpers when `server_arc` is available.
pub fn try_execute_pipe_sql(
    server: &ClientRpcServer,
    server_arc: Option<&Arc<ClientRpcServer>>,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    let cmd = match parse_pipe_sql(raw_sql) {
        Ok(Some(c)) => c,
        Ok(None) => return None,
        Err(e) => return Some(pipe_err_resp(e.status_code(), e.to_string())),
    };

    if let Err(e) = check_pipe_privilege(&server.auth, &server.audit, username, &cmd, raw_sql) {
        return Some(pipe_err_resp(e.status_code(), e.to_string()));
    }

    let is_mut = matches!(
        cmd,
        PipeSqlCommand::Create { .. }
            | PipeSqlCommand::Start { .. }
            | PipeSqlCommand::Stop { .. }
            | PipeSqlCommand::Drop { .. }
    );
    let res = execute_pipe_cmd(server, server_arc, cmd, is_table);
    if is_mut {
        let code = match &res {
            Ok(r) => {
                TSStatusCode::from_code(r.status.code).unwrap_or(TSStatusCode::InternalServerError)
            }
            Err(e) => e.status_code(),
        };
        server.audit.record(username, "PIPE_SQL", raw_sql, code);
    }
    Some(match res {
        Ok(r) => r,
        Err(e) => pipe_err_resp(e.status_code(), e.to_string()),
    })
}

fn execute_pipe_cmd(
    server: &ClientRpcServer,
    server_arc: Option<&Arc<ClientRpcServer>>,
    cmd: PipeSqlCommand,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    match cmd {
        PipeSqlCommand::Create {
            name,
            if_not_exists,
            source_params,
            processor_params,
            sink_params,
        } => {
            if server.pipe_runtime.manager.get_pipe(&name).is_some() {
                if if_not_exists {
                    return Ok(pipe_ok_empty(is_table));
                }
                return Err(IoTDBError::status(
                    TSStatusCode::PipeError,
                    format!("pipe '{name}' already exists"),
                ));
            }
            // Validate sink params up front when non-empty or iotdb-thrift-sink.
            if !sink_params.is_empty() {
                let _ = resolve_sink_endpoints(&sink_params)?;
            }
            server.pipe_runtime.manager.create_pipe(
                name.clone(),
                source_params,
                processor_params,
                sink_params,
            )?;
            server.pipe_runtime.refresh_listener_count();
            if let Some(arc) = server_arc {
                PipeRuntime::spawn_pipe_pump(arc, name);
            }
            Ok(pipe_ok_empty(is_table))
        }
        PipeSqlCommand::Start { name } => {
            server.pipe_runtime.manager.start_pipe(&name)?;
            server.pipe_runtime.refresh_listener_count();
            if let Some(arc) = server_arc {
                PipeRuntime::spawn_pipe_pump(arc, name);
            }
            Ok(pipe_ok_empty(is_table))
        }
        PipeSqlCommand::Stop { name } => {
            server.pipe_runtime.cancel_pipe_nonblocking(&name);
            server.pipe_runtime.manager.stop_pipe(&name)?;
            server.pipe_runtime.refresh_listener_count();
            Ok(pipe_ok_empty(is_table))
        }
        PipeSqlCommand::Drop { name, if_exists } => {
            // Non-blocking DROP PIPE (IoTDB 2.0.12): immediately cancel pump without waiting on sink.
            server.pipe_runtime.cancel_pipe_nonblocking(&name);
            if server.pipe_runtime.manager.get_pipe(&name).is_none() {
                if if_exists {
                    return Ok(pipe_ok_empty(is_table));
                }
                return Err(IoTDBError::status(
                    TSStatusCode::PipeNotExistError,
                    format!("pipe '{name}' does not exist"),
                ));
            }
            server.pipe_runtime.manager.drop_pipe(&name)?;
            server.pipe_runtime.refresh_listener_count();
            Ok(pipe_ok_empty(is_table))
        }
        PipeSqlCommand::ShowPipes { name } => {
            let mut pipes = server.pipe_runtime.manager.show_pipes();
            if let Some(ref target) = name {
                pipes.retain(|p| p.name.eq_ignore_ascii_case(target));
            }
            let mut ids = Vec::with_capacity(pipes.len());
            let mut created = Vec::with_capacity(pipes.len());
            let mut states = Vec::with_capacity(pipes.len());
            let mut sources = Vec::with_capacity(pipes.len());
            let mut procs = Vec::with_capacity(pipes.len());
            let mut sinks = Vec::with_capacity(pipes.len());
            let mut excs = Vec::with_capacity(pipes.len());
            let mut rem_cnts = Vec::with_capacity(pipes.len());
            for p in pipes {
                ids.push(Some(text_val(&p.name)));
                created.push(Some(text_val(&p.creation_time_ms.to_string())));
                let st = match p.status {
                    PipeStatus::Running => "RUNNING",
                    PipeStatus::Stopped => "STOPPED",
                    PipeStatus::Dropped => "DROPPED",
                };
                states.push(Some(text_val(st)));
                sources.push(Some(text_val(&format_param_map(&p.source_params))));
                procs.push(Some(text_val(&format_param_map(&p.processor_params))));
                sinks.push(Some(text_val(&format_param_map(&p.sink_params))));
                excs.push(Some(text_val(p.exception_message.as_deref().unwrap_or(""))));
                let rem = server
                    .pipe_runtime
                    .hub
                    .remaining_after(p.progress.last_committed_index);
                rem_cnts.push(Some(TsValue::Int64(rem as i64)));
            }
            build_pipe_dataset_resp(
                vec![
                    ("ID", TSDataType::Text, ids),
                    ("CreationTime", TSDataType::Text, created),
                    ("State", TSDataType::Text, states),
                    ("PipeSource", TSDataType::Text, sources),
                    ("PipeProcessor", TSDataType::Text, procs),
                    ("PipeSink", TSDataType::Text, sinks),
                    ("ExceptionMessage", TSDataType::Text, excs),
                    ("RemainingEventCount", TSDataType::Int64, rem_cnts),
                ],
                is_table,
            )
        }
        PipeSqlCommand::ShowCreatePipe { name } => {
            let Some(p) = server.pipe_runtime.manager.get_pipe(&name) else {
                return Err(IoTDBError::status(
                    TSStatusCode::PipeNotExistError,
                    format!("pipe '{name}' does not exist"),
                ));
            };
            let ddl = format!(
                "CREATE PIPE {} WITH SOURCE ({}) WITH PROCESSOR ({}) WITH SINK ({})",
                p.name,
                format_param_map(&p.source_params),
                format_param_map(&p.processor_params),
                format_param_map(&p.sink_params),
            );
            build_pipe_dataset_resp(
                vec![
                    ("PipeName", TSDataType::Text, vec![Some(text_val(&p.name))]),
                    ("CreatePipe", TSDataType::Text, vec![Some(text_val(&ddl))]),
                ],
                is_table,
            )
        }
    }
}

fn format_param_map(map: &BTreeMap<String, String>) -> String {
    map.iter()
        .map(|(k, v)| {
            let kl = k.to_ascii_lowercase();
            let shown = if kl.contains("password") || kl.contains("secret") {
                "******".to_string()
            } else {
                v.replace('\'', "''")
            };
            format!("'{k}'='{shown}'")
        })
        .collect::<Vec<_>>()
        .join(", ")
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn ts_err_status(code: TSStatusCode, msg: String) -> TsStatus {
    TsStatus {
        code: code.code(),
        message: Some(FastStr::from(msg)),
        ..Default::default()
    }
}

fn pipe_ok_empty(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn pipe_err_resp(code: TSStatusCode, msg: String) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: ts_err_status(code, msg),
        ..Default::default()
    }
}

fn build_pipe_dataset_resp(
    cols: Vec<(&'static str, TSDataType, Vec<Option<TsValue>>)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let n_rows = cols.first().map(|c| c.2.len()).unwrap_or(0);
    let col_names: Vec<FastStr> = cols.iter().map(|(n, _, _)| FastStr::from(*n)).collect();
    let type_names: Vec<FastStr> = cols
        .iter()
        .map(|(_, dt, _)| FastStr::from(dt.as_java_name()))
        .collect();
    let ts_cols: Vec<TsColumn> = cols
        .into_iter()
        .map(|(_, dt, vals)| TsColumn::new(dt, vals))
        .collect();
    let frame = if n_rows > 0 {
        let blk = TsBlock::new(vec![0; n_rows], ts_cols)?;
        vec![Bytes::from(blk.serialize_to_bytes()?)]
    } else {
        Vec::new()
    };
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(type_names),
        ignore_time_stamp: Some(true),
        query_result: Some(frame),
        more_data: Some(false),
        table_model: Some(is_table),
        ..Default::default()
    })
}
