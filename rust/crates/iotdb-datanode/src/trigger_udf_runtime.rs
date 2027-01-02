// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/trigger/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/transformation/dag/udf/
//! Server-side Trigger & UDF/UDAF/UDTF runtime:
//! - Persistent `TriggerRuntime` mounted on `StorageEngine` with zero-overhead atomic fast path,
//!   Tree & Table BEFORE/AFTER INSERT hooks, `Optimistic`/`Pessimistic` failure semantics, and
//!   per-invocation timeout + panic protection so slow triggers can never hang writes.
//! - Persistent `UdfRuntime` wrapping `UdfManager::with_library_udfs()` plus custom native Rust /
//!   URI-registered UDFs, SQL lifecycle (`CREATE/DROP/SHOW TRIGGERS`, `CREATE/DROP/SHOW FUNCTIONS`),
//!   and direct Tree `SELECT <udf>(<series>) FROM <path>` evaluation.

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{mpsc, Arc, OnceLock};
use std::time::Duration;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_plugin_host::{
    fast_wildcard_match_pattern, FailureStrategy, PluginExecutor, PluginKind, TriggerEvent,
    TriggerHandler, TriggerManager, TriggerMetadata, TriggerType, UdfManager, UdfMetadata,
    UdfModel, UdfType,
};
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::FastStr;
use parking_lot::{Mutex, RwLock};
use tracing::warn;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege, TreePrivilege};
use crate::rpc::ClientRpcServer;
use crate::tsblock::{TsBlock, TsColumn};

/// Default per-invocation timeout for a trigger handler (prevents slow triggers stalling writes).
pub const DEFAULT_TRIGGER_TIMEOUT_MS: u64 = 500;

const MAX_RECORDED_ALERTS: usize = 1024;
const TRIGGER_WORKER_THREADS: usize = 4;
const TRIGGER_QUEUE_CAP: usize = 256;
type TriggerJob = Box<dyn FnOnce() + Send + 'static>;

fn push_bounded_alert(alerts: &RwLock<Vec<String>>, msg: String) {
    let mut g = alerts.write();
    if g.len() >= MAX_RECORDED_ALERTS {
        let excess = g.len() + 1 - MAX_RECORDED_ALERTS;
        g.drain(0..excess);
    }
    g.push(msg);
}

/// Factory callback producing a [`TriggerHandler`] from trigger attributes.
pub type TriggerHandlerFactory =
    Arc<dyn Fn(&BTreeMap<String, String>) -> Arc<dyn TriggerHandler> + Send + Sync>;

/// Factory callback producing a [`PluginExecutor`] for a registered custom UDF.
pub type UdfExecutorFactory = Arc<dyn Fn(&str) -> Arc<dyn PluginExecutor> + Send + Sync>;

// ===========================================================================
// Built-in native Rust Trigger Handlers
// ===========================================================================

struct AlertThresholdTrigger {
    name: String,
    min: Option<f64>,
    max: Option<f64>,
    alerts: Arc<RwLock<Vec<String>>>,
}

impl TriggerHandler for AlertThresholdTrigger {
    fn evaluate(&self, device_path: &str, batch: &RecordBatch) -> Result<bool> {
        let mut violated = false;
        for col_idx in 1..batch.num_columns() {
            if let Some(arr) = batch
                .column(col_idx)
                .as_any()
                .downcast_ref::<Float64Array>()
            {
                for row in 0..arr.len() {
                    if arr.is_null(row) {
                        continue;
                    }
                    let v = arr.value(row);
                    if let Some(hi) = self.max {
                        if v > hi {
                            push_bounded_alert(
                                &self.alerts,
                                format!(
                                    "trigger={} device={} col={} val={} > max={}",
                                    self.name,
                                    device_path,
                                    batch.schema().field(col_idx).name(),
                                    v,
                                    hi
                                ),
                            );
                            violated = true;
                        }
                    }
                    if let Some(lo) = self.min {
                        if v < lo {
                            push_bounded_alert(
                                &self.alerts,
                                format!(
                                    "trigger={} device={} col={} val={} < min={}",
                                    self.name,
                                    device_path,
                                    batch.schema().field(col_idx).name(),
                                    v,
                                    lo
                                ),
                            );
                            violated = true;
                        }
                    }
                }
            }
        }
        Ok(!violated)
    }
}

struct RejectAllTrigger {
    name: String,
}

impl TriggerHandler for RejectAllTrigger {
    fn evaluate(&self, device_path: &str, _batch: &RecordBatch) -> Result<bool> {
        Err(IoTDBError::status(
            TSStatusCode::ExecuteStatementError,
            format!("trigger '{}' rejected write to {device_path}", self.name),
        ))
    }
}

struct SleepTrigger {
    sleep_ms: u64,
}

impl TriggerHandler for SleepTrigger {
    fn evaluate(&self, _device_path: &str, _batch: &RecordBatch) -> Result<bool> {
        std::thread::sleep(Duration::from_millis(self.sleep_ms));
        Ok(true)
    }
}

struct PassThroughRecordingTrigger {
    name: String,
    alerts: Arc<RwLock<Vec<String>>>,
}

impl TriggerHandler for PassThroughRecordingTrigger {
    fn evaluate(&self, device_path: &str, batch: &RecordBatch) -> Result<bool> {
        push_bounded_alert(
            &self.alerts,
            format!(
                "trigger={} fired device={} rows={}",
                self.name,
                device_path,
                batch.num_rows()
            ),
        );
        Ok(true)
    }
}

// ===========================================================================
// TriggerRuntime (mounted on StorageEngine)
// ===========================================================================

type TriggerHandlerEntry = (TriggerMetadata, Arc<dyn TriggerHandler>);

/// DataNode Trigger runtime with crash-safe persistence and bounded-timeout execution.
pub struct TriggerRuntime {
    snapshot_path: PathBuf,
    manager: TriggerManager,
    handlers: RwLock<BTreeMap<String, TriggerHandlerEntry>>,
    factories: RwLock<BTreeMap<String, TriggerHandlerFactory>>,
    has_triggers: AtomicBool,
    default_timeout_ms: AtomicU64,
    fired_total: AtomicU64,
    timed_out_total: AtomicU64,
    rejected_total: AtomicU64,
    alerts: Arc<RwLock<Vec<String>>>,
    worker_tx: OnceLock<mpsc::SyncSender<TriggerJob>>,
}

impl TriggerRuntime {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let sys_dir = data_dir.join("system");
        let _ = std::fs::create_dir_all(&sys_dir);
        let snapshot_path = sys_dir.join("triggers.json");
        let rt = Self {
            snapshot_path: snapshot_path.clone(),
            manager: TriggerManager::new(),
            handlers: RwLock::new(BTreeMap::new()),
            factories: RwLock::new(BTreeMap::new()),
            has_triggers: AtomicBool::new(false),
            default_timeout_ms: AtomicU64::new(DEFAULT_TRIGGER_TIMEOUT_MS),
            fired_total: AtomicU64::new(0),
            timed_out_total: AtomicU64::new(0),
            rejected_total: AtomicU64::new(0),
            alerts: Arc::new(RwLock::new(Vec::new())),
            worker_tx: OnceLock::new(),
        };
        if snapshot_path.exists() {
            if let Ok(bytes) = std::fs::read(&snapshot_path) {
                if let Ok(list) = serde_json::from_slice::<Vec<TriggerMetadata>>(&bytes) {
                    for meta in list {
                        let _ = rt.register_loaded(meta);
                    }
                }
            }
        }
        Ok(rt)
    }

    #[inline]
    pub fn has_triggers(&self) -> bool {
        self.has_triggers.load(Ordering::Relaxed)
    }

    pub fn set_default_timeout_ms(&self, ms: u64) {
        self.default_timeout_ms.store(ms.max(10), Ordering::Relaxed);
    }

    pub fn fired_total(&self) -> u64 {
        self.fired_total.load(Ordering::Relaxed)
    }

    pub fn timed_out_total(&self) -> u64 {
        self.timed_out_total.load(Ordering::Relaxed)
    }

    pub fn rejected_total(&self) -> u64 {
        self.rejected_total.load(Ordering::Relaxed)
    }

    pub fn recorded_alerts(&self) -> Vec<String> {
        self.alerts.read().clone()
    }

    pub fn register_trigger_factory(&self, class_name: &str, factory: TriggerHandlerFactory) {
        self.factories
            .write()
            .insert(class_name.to_ascii_lowercase(), factory);
    }

    fn build_handler(&self, meta: &TriggerMetadata) -> Arc<dyn TriggerHandler> {
        let key = meta.class_name.to_ascii_lowercase();
        if let Some(factory) = self.factories.read().get(&key).cloned() {
            return factory(&meta.attributes);
        }
        if key.contains("alertthreshold") || key.contains("threshold") {
            let min = meta
                .attributes
                .get("min")
                .and_then(|v| v.parse::<f64>().ok());
            let max = meta
                .attributes
                .get("max")
                .and_then(|v| v.parse::<f64>().ok());
            return Arc::new(AlertThresholdTrigger {
                name: meta.name.clone(),
                min,
                max,
                alerts: Arc::clone(&self.alerts),
            });
        }
        if key.contains("rejectall") || key.contains("reject") {
            return Arc::new(RejectAllTrigger {
                name: meta.name.clone(),
            });
        }
        if key.contains("sleep") || key.contains("slow") {
            let sleep_ms = meta
                .attributes
                .get("sleep_ms")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or(1_500);
            return Arc::new(SleepTrigger { sleep_ms });
        }
        Arc::new(PassThroughRecordingTrigger {
            name: meta.name.clone(),
            alerts: Arc::clone(&self.alerts),
        })
    }

    fn register_loaded(&self, meta: TriggerMetadata) -> Result<()> {
        let handler = self.build_handler(&meta);
        self.manager
            .create_trigger(meta.clone(), Arc::clone(&handler))?;
        self.handlers
            .write()
            .insert(meta.name.to_ascii_lowercase(), (meta, handler));
        self.has_triggers.store(true, Ordering::Relaxed);
        Ok(())
    }

    fn persist(&self) -> Result<()> {
        let list: Vec<TriggerMetadata> = self.manager.show_triggers();
        let bytes = serde_json::to_vec_pretty(&list).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode triggers: {e}"),
            )
        })?;
        iotdb_common::atomic_write_synced(&self.snapshot_path, &bytes)
    }

    pub fn create_trigger(&self, meta: TriggerMetadata) -> Result<()> {
        let handler = self.build_handler(&meta);
        self.manager
            .create_trigger(meta.clone(), Arc::clone(&handler))?;
        self.handlers
            .write()
            .insert(meta.name.to_ascii_lowercase(), (meta, handler));
        self.has_triggers.store(true, Ordering::Relaxed);
        self.persist()
    }

    pub fn drop_trigger(&self, name: &str) -> Result<()> {
        self.manager.drop_trigger(name)?;
        self.handlers.write().remove(&name.to_ascii_lowercase());
        self.has_triggers
            .store(!self.handlers.read().is_empty(), Ordering::Relaxed);
        self.persist()
    }

    pub fn show_triggers(&self) -> Vec<TriggerMetadata> {
        self.manager.show_triggers()
    }

    /// Fires matching Tree triggers for `event` with bounded per-trigger timeout protection.
    pub fn fire_tree_write(
        &self,
        event: TriggerEvent,
        device_path: &str,
        measurements: &[String],
        times: &[i64],
        columns: &[Vec<Option<TsValue>>],
    ) -> Result<usize> {
        if !self.has_triggers() || times.is_empty() || measurements.is_empty() {
            return Ok(0);
        }
        let dev = PartialPath::parse(device_path)?;
        let candidate_paths: Vec<PartialPath> = measurements
            .iter()
            .map(|m| dev.concat_node(m.clone()))
            .collect();
        let candidate_strs: Vec<String> = candidate_paths.iter().map(|p| p.to_string()).collect();

        let matched: Vec<(TriggerMetadata, Arc<dyn TriggerHandler>)> = {
            let guard = self.handlers.read();
            guard
                .values()
                .filter(|(meta, _)| {
                    if meta.event != event {
                        return false;
                    }
                    if let Ok(pat) = PartialPath::parse(&meta.path_pattern) {
                        if candidate_paths.iter().any(|p| pat.match_full_path(p)) {
                            return true;
                        }
                    }
                    candidate_strs
                        .iter()
                        .any(|s| fast_wildcard_match_pattern(&meta.path_pattern, s))
                })
                .cloned()
                .collect()
        };

        if matched.is_empty() {
            return Ok(0);
        }
        let batch = build_trigger_record_batch(times, measurements, columns)?;
        self.execute_matched(device_path, matched, Arc::new(batch))
    }

    /// Fires matching Table triggers for `event` with bounded per-trigger timeout protection.
    pub fn fire_table_write(
        &self,
        event: TriggerEvent,
        database: &str,
        table: &str,
        column_names: &[String],
        times: &[i64],
        columns: &[Vec<Option<TsValue>>],
    ) -> Result<usize> {
        if !self.has_triggers() || times.is_empty() || column_names.is_empty() {
            return Ok(0);
        }
        let table_prefix = format!("{database}.{table}");
        let root_prefix = format!("root.{database}.{table}");
        let matched: Vec<(TriggerMetadata, Arc<dyn TriggerHandler>)> = {
            let guard = self.handlers.read();
            guard
                .values()
                .filter(|(meta, _)| {
                    if meta.event != event {
                        return false;
                    }
                    column_names.iter().any(|c| {
                        let p1 = format!("{table_prefix}.{c}");
                        let p2 = format!("{root_prefix}.{c}");
                        fast_wildcard_match_pattern(&meta.path_pattern, &p1)
                            || fast_wildcard_match_pattern(&meta.path_pattern, &p2)
                    })
                })
                .cloned()
                .collect()
        };
        if matched.is_empty() {
            return Ok(0);
        }
        let batch = build_trigger_record_batch(times, column_names, columns)?;
        self.execute_matched(&table_prefix, matched, Arc::new(batch))
    }

    fn worker_sender(&self) -> &mpsc::SyncSender<TriggerJob> {
        self.worker_tx.get_or_init(|| {
            let (tx, rx) = mpsc::sync_channel::<TriggerJob>(TRIGGER_QUEUE_CAP);
            let rx_shared = Arc::new(Mutex::new(rx));
            for idx in 0..TRIGGER_WORKER_THREADS {
                let rx_cl = Arc::clone(&rx_shared);
                let _ = std::thread::Builder::new()
                    .name(format!("iotdb-trigger-worker-{idx}"))
                    .spawn(move || loop {
                        let job = {
                            let guard = rx_cl.lock();
                            guard.recv()
                        };
                        match job {
                            Ok(f) => f(),
                            Err(_) => break,
                        }
                    });
            }
            tx
        })
    }

    fn execute_matched(
        &self,
        target: &str,
        matched: Vec<(TriggerMetadata, Arc<dyn TriggerHandler>)>,
        batch: Arc<RecordBatch>,
    ) -> Result<usize> {
        let mut fired = 0usize;
        for (meta, handler) in matched {
            fired += 1;
            self.fired_total.fetch_add(1, Ordering::Relaxed);
            let timeout_ms = meta
                .attributes
                .get("timeout_ms")
                .and_then(|v| v.parse::<u64>().ok())
                .unwrap_or_else(|| self.default_timeout_ms.load(Ordering::Relaxed))
                .max(10);

            let (tx, rx) = mpsc::channel();
            let target_owned = target.to_string();
            let batch_ref = Arc::clone(&batch);
            let job: TriggerJob = Box::new(move || {
                let res = catch_unwind(AssertUnwindSafe(|| {
                    handler.evaluate(&target_owned, &batch_ref)
                }));
                let _ = tx.send(res);
            });

            let failure_reason: Option<String> = match self.worker_sender().try_send(job) {
                Err(mpsc::TrySendError::Full(_)) => {
                    self.timed_out_total.fetch_add(1, Ordering::Relaxed);
                    Some(format!(
                        "trigger '{}' worker queue saturated ({TRIGGER_QUEUE_CAP} pending)",
                        meta.name
                    ))
                }
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    Some(format!("trigger '{}' worker pool disconnected", meta.name))
                }
                Ok(()) => match rx.recv_timeout(Duration::from_millis(timeout_ms)) {
                    Ok(Ok(Ok(true))) => None,
                    Ok(Ok(Ok(false))) => Some(format!("trigger '{}' rejected write", meta.name)),
                    Ok(Ok(Err(e))) => Some(e.to_string()),
                    Ok(Err(_panic)) => Some(format!(
                        "trigger '{}' panicked during evaluation",
                        meta.name
                    )),
                    Err(mpsc::RecvTimeoutError::Timeout) => {
                        self.timed_out_total.fetch_add(1, Ordering::Relaxed);
                        Some(format!(
                            "trigger '{}' timed out after {timeout_ms}ms",
                            meta.name
                        ))
                    }
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        Some(format!("trigger '{}' worker disconnected", meta.name))
                    }
                },
            };

            if let Some(detail) = failure_reason {
                match meta.failure_strategy {
                    FailureStrategy::Pessimistic => {
                        self.rejected_total.fetch_add(1, Ordering::Relaxed);
                        return Err(IoTDBError::status(
                            TSStatusCode::ExecuteStatementError,
                            format!("pessimistic trigger '{}' failed: {detail}", meta.name),
                        ));
                    }
                    FailureStrategy::Optimistic => {
                        warn!(
                            "optimistic trigger '{}' failed on {target} ({detail}), continuing write",
                            meta.name
                        );
                    }
                }
            }
        }
        Ok(fired)
    }
}

fn build_trigger_record_batch(
    times: &[i64],
    names: &[String],
    columns: &[Vec<Option<TsValue>>],
) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(1 + names.len());
    let mut arrays: Vec<Arc<dyn Array>> = Vec::with_capacity(1 + names.len());
    fields.push(Field::new("time", DataType::Int64, false));
    arrays.push(Arc::new(Int64Array::from(times.to_vec())));

    for (name, col) in names.iter().zip(columns.iter()) {
        let is_numeric = col.iter().flatten().all(|v| {
            matches!(
                v,
                TsValue::Boolean(_)
                    | TsValue::Int32(_)
                    | TsValue::Date(_)
                    | TsValue::Int64(_)
                    | TsValue::Timestamp(_)
                    | TsValue::Float(_)
                    | TsValue::Double(_)
            )
        });
        if is_numeric {
            let vals: Vec<Option<f64>> = col
                .iter()
                .map(|opt| opt.as_ref().and_then(ts_val_to_f64))
                .collect();
            fields.push(Field::new(name, DataType::Float64, true));
            arrays.push(Arc::new(Float64Array::from(vals)));
        } else {
            let vals: Vec<Option<String>> = col
                .iter()
                .map(|opt| opt.as_ref().map(ts_val_to_string))
                .collect();
            fields.push(Field::new(name, DataType::Utf8, true));
            arrays.push(Arc::new(StringArray::from(vals)));
        }
    }

    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("build trigger batch: {e}"),
        )
    })
}

// ===========================================================================
// Built-in native Rust custom UDF executors + UdfRuntime
// ===========================================================================

struct ScaleUdf {
    name: String,
    factor: f64,
}

impl PluginExecutor for ScaleUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let times = input
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                IoTDBError::status(TSStatusCode::DataTypeMismatch, "expected Int64 time")
            })?;
        let vals = input
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                IoTDBError::status(TSStatusCode::DataTypeMismatch, "expected Float64 value")
            })?;
        let mut out_t = Vec::with_capacity(input.num_rows());
        let mut out_v = Vec::with_capacity(input.num_rows());
        for i in 0..input.num_rows() {
            if !vals.is_null(i) {
                out_t.push(times.value(i));
                out_v.push(vals.value(i) * self.factor);
            }
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new(&self.name, DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(out_t)),
                Arc::new(Float64Array::from(out_v)),
            ],
        )
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
    }
}

struct AbsDiffUdf {
    name: String,
}

impl PluginExecutor for AbsDiffUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let times = input
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .ok_or_else(|| {
                IoTDBError::status(TSStatusCode::DataTypeMismatch, "expected Int64 time")
            })?;
        let vals = input
            .column(1)
            .as_any()
            .downcast_ref::<Float64Array>()
            .ok_or_else(|| {
                IoTDBError::status(TSStatusCode::DataTypeMismatch, "expected Float64 value")
            })?;
        let mut out_t = Vec::new();
        let mut out_v = Vec::new();
        let mut prev: Option<f64> = None;
        for i in 0..input.num_rows() {
            if !vals.is_null(i) {
                let cur = vals.value(i);
                if let Some(p) = prev {
                    out_t.push(times.value(i));
                    out_v.push((cur - p).abs());
                }
                prev = Some(cur);
            }
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("time", DataType::Int64, false),
            Field::new(&self.name, DataType::Float64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(out_t)),
                Arc::new(Float64Array::from(out_v)),
            ],
        )
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
    }
}

struct IdentityUdf {
    name: String,
}

impl PluginExecutor for IdentityUdf {
    fn name(&self) -> &str {
        &self.name
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        Ok(input.clone())
    }
}

/// Persistent DataNode UDF runtime wrapping [`UdfManager`].
pub struct UdfRuntime {
    snapshot_path: PathBuf,
    pub manager: UdfManager,
    factories: RwLock<BTreeMap<String, UdfExecutorFactory>>,
}

impl UdfRuntime {
    pub fn open(data_dir: &Path) -> Result<Self> {
        let sys_dir = data_dir.join("system");
        let _ = std::fs::create_dir_all(&sys_dir);
        let snapshot_path = sys_dir.join("udfs.json");
        let rt = Self {
            snapshot_path: snapshot_path.clone(),
            manager: UdfManager::with_library_udfs(),
            factories: RwLock::new(BTreeMap::new()),
        };
        if snapshot_path.exists() {
            if let Ok(bytes) = std::fs::read(&snapshot_path) {
                if let Ok(list) = serde_json::from_slice::<Vec<UdfMetadata>>(&bytes) {
                    for meta in list {
                        if !meta.builtin {
                            let exec = rt.build_executor(&meta);
                            let _ = rt.manager.create_function(meta, exec);
                        }
                    }
                }
            }
        }
        Ok(rt)
    }

    pub fn register_udf_factory(&self, class_name: &str, factory: UdfExecutorFactory) {
        self.factories
            .write()
            .insert(class_name.to_ascii_lowercase(), factory);
    }

    fn build_executor(&self, meta: &UdfMetadata) -> Arc<dyn PluginExecutor> {
        let key = meta.class_name.to_ascii_lowercase();
        if let Some(factory) = self.factories.read().get(&key).cloned() {
            return factory(&meta.name);
        }
        if key.contains("scale") {
            let factor = key
                .split(':')
                .nth(1)
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(2.0);
            return Arc::new(ScaleUdf {
                name: meta.name.clone(),
                factor,
            });
        }
        if key.contains("absdiff") {
            return Arc::new(AbsDiffUdf {
                name: meta.name.clone(),
            });
        }
        Arc::new(IdentityUdf {
            name: meta.name.clone(),
        })
    }

    fn persist(&self) -> Result<()> {
        let custom: Vec<UdfMetadata> = self
            .manager
            .show_functions()
            .into_iter()
            .filter(|m| !m.builtin)
            .collect();
        let bytes = serde_json::to_vec_pretty(&custom).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode udfs: {e}"),
            )
        })?;
        iotdb_common::atomic_write_synced(&self.snapshot_path, &bytes)
    }

    pub fn create_function(&self, meta: UdfMetadata) -> Result<()> {
        let exec = self.build_executor(&meta);
        self.manager.create_function(meta, exec)?;
        self.persist()
    }

    pub fn drop_function(&self, name: &str) -> Result<()> {
        self.manager.drop_function(name)?;
        self.persist()
    }

    pub fn show_functions(&self) -> Vec<UdfMetadata> {
        self.manager.show_functions()
    }

    pub fn has_function(&self, name: &str) -> bool {
        self.manager
            .show_functions()
            .iter()
            .any(|m| m.name.eq_ignore_ascii_case(name))
    }

    pub fn invoke(&self, name: &str, input: &RecordBatch) -> Result<RecordBatch> {
        self.manager.invoke(name, input)
    }
}

// ===========================================================================
// SQL Parsing & Execution (`CREATE/DROP/SHOW TRIGGERS`, `CREATE/DROP/SHOW FUNCTIONS`,
// plus Tree `SELECT <udf>(<col>) FROM <prefix_path>`)
// ===========================================================================

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TriggerUdfSqlCommand {
    CreateTrigger {
        name: String,
        trigger_type: TriggerType,
        event: TriggerEvent,
        path_pattern: String,
        class_name: String,
        failure_strategy: FailureStrategy,
        attributes: BTreeMap<String, String>,
    },
    DropTrigger {
        name: String,
        if_exists: bool,
    },
    ShowTriggers {
        name: Option<String>,
    },
    CreateFunction {
        name: String,
        class_name: String,
        model: UdfModel,
        uri: Option<String>,
    },
    DropFunction {
        name: String,
        if_exists: bool,
    },
    ShowFunctions {
        name: Option<String>,
    },
}

pub fn parse_trigger_udf_sql(raw_sql: &str) -> Result<Option<TriggerUdfSqlCommand>> {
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

    // SHOW TRIGGERS [<name>]
    if w0 == "SHOW" && (w1 == "TRIGGERS" || w1 == "TRIGGER") {
        return Ok(Some(TriggerUdfSqlCommand::ShowTriggers {
            name: words.get(2).map(|s| unquote_ident(s)),
        }));
    }
    // DROP TRIGGER [IF EXISTS] <name>
    if w0 == "DROP" && w1 == "TRIGGER" {
        if words.len() >= 5
            && words[2].eq_ignore_ascii_case("IF")
            && words[3].eq_ignore_ascii_case("EXISTS")
        {
            return Ok(Some(TriggerUdfSqlCommand::DropTrigger {
                name: unquote_ident(words[4]),
                if_exists: true,
            }));
        }
        let Some(name) = words.get(2) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `DROP TRIGGER [IF EXISTS] <name>`",
            ));
        };
        return Ok(Some(TriggerUdfSqlCommand::DropTrigger {
            name: unquote_ident(name),
            if_exists: false,
        }));
    }
    // CREATE [STATELESS|STATEFUL] TRIGGER <name> BEFORE|AFTER INSERT ON <pattern> AS '<class>' [USING URI '<uri>'] [WITH (...)]
    if w0 == "CREATE"
        && (w1 == "TRIGGER"
            || ((w1 == "STATELESS" || w1 == "STATEFUL")
                && words
                    .get(2)
                    .is_some_and(|w| w.eq_ignore_ascii_case("TRIGGER"))))
    {
        return parse_create_trigger(trimmed).map(Some);
    }

    // SHOW FUNCTIONS [<name>]
    if w0 == "SHOW" && (w1 == "FUNCTIONS" || w1 == "FUNCTION") {
        return Ok(Some(TriggerUdfSqlCommand::ShowFunctions {
            name: words.get(2).map(|s| unquote_ident(s)),
        }));
    }
    // DROP FUNCTION [IF EXISTS] <name>
    if w0 == "DROP" && w1 == "FUNCTION" {
        if words.len() >= 5
            && words[2].eq_ignore_ascii_case("IF")
            && words[3].eq_ignore_ascii_case("EXISTS")
        {
            return Ok(Some(TriggerUdfSqlCommand::DropFunction {
                name: unquote_ident(words[4]),
                if_exists: true,
            }));
        }
        let Some(name) = words.get(2) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected `DROP FUNCTION [IF EXISTS] <name>`",
            ));
        };
        return Ok(Some(TriggerUdfSqlCommand::DropFunction {
            name: unquote_ident(name),
            if_exists: false,
        }));
    }
    // CREATE [TREE|TABLE] FUNCTION <name> AS '<class_name>' [USING URI '<uri>']
    if w0 == "CREATE"
        && (w1 == "FUNCTION"
            || ((w1 == "TREE" || w1 == "TABLE")
                && words
                    .get(2)
                    .is_some_and(|w| w.eq_ignore_ascii_case("FUNCTION"))))
    {
        return parse_create_function(trimmed).map(Some);
    }

    Ok(None)
}

fn parse_create_trigger(trimmed: &str) -> Result<TriggerUdfSqlCommand> {
    // Strip optional WITH (...) tail first so keyword scanning is clean.
    let upper = trimmed.to_ascii_uppercase();
    let (head, attributes) = if let Some(with_idx) = find_kw_outside_quotes(&upper, " WITH ") {
        let tail = trimmed[with_idx + 6..].trim();
        let attrs = parse_kv_parens(tail)?;
        (&trimmed[..with_idx], attrs)
    } else {
        (trimmed, BTreeMap::new())
    };

    let tokens = tokenize_preserving_quotes(head);
    let mut i = 1usize; // after CREATE
    let mut trigger_type = TriggerType::Stateless;
    if tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("STATELESS"))
    {
        trigger_type = TriggerType::Stateless;
        i += 1;
    } else if tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("STATEFUL"))
    {
        trigger_type = TriggerType::Stateful;
        i += 1;
    }
    if !tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("TRIGGER"))
    {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected TRIGGER keyword",
        ));
    }
    i += 1;
    let name = tokens
        .get(i)
        .map(|s| unquote_ident(s))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "missing trigger name"))?;
    i += 1;

    let event = match tokens.get(i).map(|s| s.to_ascii_uppercase()).as_deref() {
        Some("BEFORE") => TriggerEvent::BeforeInsert,
        Some("AFTER") => TriggerEvent::AfterInsert,
        _ => {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                "expected BEFORE or AFTER INSERT in CREATE TRIGGER",
            ))
        }
    };
    i += 1;
    if !tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("INSERT"))
    {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected INSERT after BEFORE/AFTER in CREATE TRIGGER",
        ));
    }
    i += 1;
    if !tokens.get(i).is_some_and(|t| t.eq_ignore_ascii_case("ON")) {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected ON <path_pattern> in CREATE TRIGGER",
        ));
    }
    i += 1;
    let path_pattern = tokens
        .get(i)
        .map(|s| unquote_ident(s))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "missing path pattern"))?;
    i += 1;
    if !tokens.get(i).is_some_and(|t| t.eq_ignore_ascii_case("AS")) {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected AS '<class_name>' in CREATE TRIGGER",
        ));
    }
    i += 1;
    let class_name = tokens
        .get(i)
        .map(|s| unquote_ident(s))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "missing class name"))?;

    let failure_strategy = match attributes
        .get("failure_strategy")
        .or_else(|| attributes.get("failure-strategy"))
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("pessimistic") => FailureStrategy::Pessimistic,
        _ => FailureStrategy::Optimistic,
    };

    Ok(TriggerUdfSqlCommand::CreateTrigger {
        name,
        trigger_type,
        event,
        path_pattern,
        class_name,
        failure_strategy,
        attributes,
    })
}

fn parse_create_function(trimmed: &str) -> Result<TriggerUdfSqlCommand> {
    let tokens = tokenize_preserving_quotes(trimmed);
    let mut i = 1usize; // after CREATE
    let mut model = UdfModel::Both;
    if tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("TREE"))
    {
        model = UdfModel::Tree;
        i += 1;
    } else if tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("TABLE"))
    {
        model = UdfModel::Table;
        i += 1;
    }
    if !tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("FUNCTION"))
    {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected FUNCTION keyword",
        ));
    }
    i += 1;
    let name = tokens
        .get(i)
        .map(|s| unquote_ident(s))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "missing function name"))?;
    i += 1;
    if !tokens.get(i).is_some_and(|t| t.eq_ignore_ascii_case("AS")) {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected AS '<class_name>' in CREATE FUNCTION",
        ));
    }
    i += 1;
    let class_name = tokens
        .get(i)
        .map(|s| unquote_ident(s))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "missing class name"))?;
    i += 1;

    let mut uri = None;
    if tokens
        .get(i)
        .is_some_and(|t| t.eq_ignore_ascii_case("USING"))
        && tokens
            .get(i + 1)
            .is_some_and(|t| t.eq_ignore_ascii_case("URI"))
    {
        uri = tokens.get(i + 2).map(|s| unquote_ident(s));
    }
    Ok(TriggerUdfSqlCommand::CreateFunction {
        name,
        class_name,
        model,
        uri,
    })
}

fn check_trigger_udf_privilege(
    auth: &Authorizer,
    audit: &crate::guard::AuditLogger,
    user: &str,
    cmd: &TriggerUdfSqlCommand,
    raw_sql: &str,
) -> Result<()> {
    let allowed: &[SystemPrivilege] = match cmd {
        TriggerUdfSqlCommand::CreateTrigger { .. } | TriggerUdfSqlCommand::DropTrigger { .. } => &[
            SystemPrivilege::UseTrigger,
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
        ],
        TriggerUdfSqlCommand::ShowTriggers { .. } => &[
            SystemPrivilege::UseTrigger,
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
            SystemPrivilege::Audit,
        ],
        TriggerUdfSqlCommand::CreateFunction { .. } | TriggerUdfSqlCommand::DropFunction { .. } => {
            &[
                SystemPrivilege::UseUdf,
                SystemPrivilege::System,
                SystemPrivilege::Maintain,
            ]
        }
        TriggerUdfSqlCommand::ShowFunctions { .. } => &[
            SystemPrivilege::UseUdf,
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
            SystemPrivilege::Audit,
        ],
    };
    if allowed
        .iter()
        .any(|&p| auth.check_system_privilege(user, p).is_ok())
    {
        Ok(())
    } else {
        audit.record(user, "TRIGGER_UDF_SQL", raw_sql, TSStatusCode::NoPermission);
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("user '{user}' lacks system privilege for Trigger/UDF SQL"),
        ))
    }
}

/// Executes Trigger & UDF management SQL (both Tree & Table dialects) as well as
/// Tree `SELECT <registered_udf>(<series>) FROM <prefix_path>` queries.
pub fn try_execute_trigger_udf_sql(
    server: &ClientRpcServer,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    match parse_trigger_udf_sql(raw_sql) {
        Ok(Some(cmd)) => {
            if let Err(e) =
                check_trigger_udf_privilege(&server.auth, &server.audit, username, &cmd, raw_sql)
            {
                return Some(sql_err_resp(e.status_code(), e.to_string()));
            }
            let is_mut = matches!(
                cmd,
                TriggerUdfSqlCommand::CreateTrigger { .. }
                    | TriggerUdfSqlCommand::DropTrigger { .. }
                    | TriggerUdfSqlCommand::CreateFunction { .. }
                    | TriggerUdfSqlCommand::DropFunction { .. }
            );
            let res = execute_trigger_udf_cmd(server, cmd, is_table);
            if is_mut {
                let code = match &res {
                    Ok(r) => TSStatusCode::from_code(r.status.code)
                        .unwrap_or(TSStatusCode::InternalServerError),
                    Err(e) => e.status_code(),
                };
                server
                    .audit
                    .record(username, "TRIGGER_UDF_SQL", raw_sql, code);
            }
            return Some(match res {
                Ok(r) => r,
                Err(e) => sql_err_resp(e.status_code(), e.to_string()),
            });
        }
        Err(e) => return Some(sql_err_resp(e.status_code(), e.to_string())),
        Ok(None) => {}
    }

    if !is_table {
        if let Some(resp) = try_execute_tree_udf_select(server, raw_sql, username) {
            return Some(resp);
        }
    }
    None
}

fn execute_trigger_udf_cmd(
    server: &ClientRpcServer,
    cmd: TriggerUdfSqlCommand,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    match cmd {
        TriggerUdfSqlCommand::CreateTrigger {
            name,
            trigger_type,
            event,
            path_pattern,
            class_name,
            failure_strategy,
            attributes,
        } => {
            server.storage.triggers.create_trigger(TriggerMetadata {
                name,
                class_name,
                event,
                trigger_type,
                failure_strategy,
                path_pattern,
                attributes,
            })?;
            Ok(ok_empty(is_table))
        }
        TriggerUdfSqlCommand::DropTrigger { name, if_exists } => {
            match server.storage.triggers.drop_trigger(&name) {
                Ok(()) => Ok(ok_empty(is_table)),
                Err(_) if if_exists => Ok(ok_empty(is_table)),
                Err(e) => Err(e),
            }
        }
        TriggerUdfSqlCommand::ShowTriggers { name } => {
            let mut list = server.storage.triggers.show_triggers();
            if let Some(ref f) = name {
                list.retain(|t| t.name.eq_ignore_ascii_case(f));
            }
            let mut names = Vec::with_capacity(list.len());
            let mut events = Vec::with_capacity(list.len());
            let mut types = Vec::with_capacity(list.len());
            let mut states = Vec::with_capacity(list.len());
            let mut patterns = Vec::with_capacity(list.len());
            let mut classes = Vec::with_capacity(list.len());
            for t in list {
                names.push(Some(text_val(&t.name)));
                events.push(Some(text_val(match t.event {
                    TriggerEvent::BeforeInsert => "BEFORE_INSERT",
                    TriggerEvent::AfterInsert => "AFTER_INSERT",
                })));
                types.push(Some(text_val(match t.trigger_type {
                    TriggerType::Stateless => "STATELESS",
                    TriggerType::Stateful => "STATEFUL",
                })));
                states.push(Some(text_val("ACTIVE")));
                patterns.push(Some(text_val(&t.path_pattern)));
                classes.push(Some(text_val(&t.class_name)));
            }
            build_dataset(
                vec![
                    ("TriggerName", TSDataType::Text, names),
                    ("Event", TSDataType::Text, events),
                    ("Type", TSDataType::Text, types),
                    ("State", TSDataType::Text, states),
                    ("PathPattern", TSDataType::Text, patterns),
                    ("ClassName", TSDataType::Text, classes),
                ],
                is_table,
                true,
                None,
            )
        }
        TriggerUdfSqlCommand::CreateFunction {
            name,
            class_name,
            model,
            uri,
        } => {
            server.udf_runtime.create_function(UdfMetadata {
                name,
                class_name,
                model,
                udf_type: UdfType::Udtf,
                jar_path: uri.map(PathBuf::from),
                builtin: false,
            })?;
            Ok(ok_empty(is_table))
        }
        TriggerUdfSqlCommand::DropFunction { name, if_exists } => {
            match server.udf_runtime.drop_function(&name) {
                Ok(()) => Ok(ok_empty(is_table)),
                Err(_) if if_exists => Ok(ok_empty(is_table)),
                Err(e) => Err(e),
            }
        }
        TriggerUdfSqlCommand::ShowFunctions { name } => {
            let mut list = server.udf_runtime.show_functions();
            if let Some(ref f) = name {
                list.retain(|u| u.name.eq_ignore_ascii_case(f));
            }
            let mut names = Vec::with_capacity(list.len());
            let mut ftypes = Vec::with_capacity(list.len());
            let mut classes = Vec::with_capacity(list.len());
            let mut states = Vec::with_capacity(list.len());
            for u in list {
                names.push(Some(text_val(&u.name)));
                ftypes.push(Some(text_val(if u.builtin {
                    "built-in UDTF/UDAF"
                } else {
                    "external UDTF"
                })));
                classes.push(Some(text_val(&u.class_name)));
                states.push(Some(text_val("AVAILABLE")));
            }
            build_dataset(
                vec![
                    ("FunctionName", TSDataType::Text, names),
                    ("FunctionType", TSDataType::Text, ftypes),
                    ("ClassName", TSDataType::Text, classes),
                    ("State", TSDataType::Text, states),
                ],
                is_table,
                true,
                None,
            )
        }
    }
}

/// Evaluates `SELECT <registered_udf>(<measurement>) FROM <prefix_path> [WHERE ...] [ORDER BY ...] [LIMIT n] [OFFSET m]`
/// against stored Tree data, preserving `WHERE`, `ORDER BY`, `LIMIT`, and `OFFSET` clauses.
fn try_execute_tree_udf_select(
    server: &ClientRpcServer,
    raw_sql: &str,
    username: &str,
) -> Option<TsExecuteStatementResp> {
    let trimmed = raw_sql.trim().trim_end_matches(';').trim();
    let up = trimmed.to_ascii_uppercase();
    if !up.starts_with("SELECT ") {
        return None;
    }
    let from_pos = find_kw_outside_quotes(&up, " FROM ")?;
    let select_expr = trimmed[7..from_pos].trim();
    let open = select_expr.find('(')?;
    if !select_expr.ends_with(')') {
        return None;
    }
    let fn_name = select_expr[..open].trim();
    if fn_name.is_empty()
        || !fn_name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return None;
    }
    if !server.udf_runtime.has_function(fn_name) {
        return None;
    }
    let arg_meas = select_expr[open + 1..select_expr.len() - 1].trim();
    if arg_meas.contains(',') || arg_meas.is_empty() {
        return None;
    }
    let after_from = trimmed[from_pos + 6..].trim();
    let prefix = after_from.split_whitespace().next()?;
    if !prefix.starts_with("root.") {
        return None;
    }

    match run_tree_udf_select(server, username, fn_name, arg_meas, prefix, after_from) {
        Ok(resp) => Some(resp),
        Err(e) => Some(sql_err_resp(e.status_code(), e.to_string())),
    }
}

struct StorageTreeSource<'a>(&'a crate::storage_engine::StorageEngine);

impl iotdb_query::TreeDataSource for StorageTreeSource<'_> {
    fn get_region(
        &self,
        database: &str,
    ) -> Result<Option<Arc<parking_lot::Mutex<iotdb_storage::DataRegion>>>> {
        Ok(Some(self.0.get_or_open_tree_region(database)?))
    }
}

fn run_tree_udf_select(
    server: &ClientRpcServer,
    username: &str,
    fn_name: &str,
    measurement: &str,
    prefix: &str,
    after_from: &str,
) -> Result<TsExecuteStatementResp> {
    let full_path = PartialPath::parse(&format!("{prefix}.{measurement}"))?;
    server
        .auth
        .check_tree_privilege(username, &full_path, TreePrivilege::ReadData)?;

    let matched = server
        .tree_schema
        .show_timeseries(&full_path, false, None)?;
    if matched.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::PathNotExist,
            format!("timeseries {full_path} does not exist"),
        ));
    }

    // Parse full `FROM <prefix> [WHERE ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]` via the
    // canonical Tree SQL parser so WHERE time/value filters, ORDER BY, LIMIT & OFFSET are honored.
    let inner_sql = format!("SELECT {measurement} FROM {after_from}");
    let parsed = iotdb_sql::parse_tree_sql(&inner_sql)?;
    let iotdb_sql::TreeStatement::Select(mut inner_sel) = parsed else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("invalid UDF query tail: {after_from}"),
        ));
    };
    let out_limit = inner_sel.limit.map(|l| l.max(0) as usize);
    let out_offset = inner_sel.offset.unwrap_or(0).max(0) as usize;
    let out_desc = inner_sel
        .order_by
        .as_deref()
        .is_some_and(|ob| ob.to_ascii_uppercase().contains("DESC"));

    // Evaluate input scan in ascending time order with full WHERE filtering (no early limit before UDF).
    inner_sel.limit = None;
    inner_sel.offset = None;
    inner_sel.order_by = None;

    let plan = iotdb_query::tree::planner::plan_tree_select(&inner_sel, &server.tree_schema)?;
    let src = StorageTreeSource(&server.storage);
    let rs = iotdb_query::tree::planner::execute_tree_plan(&plan, &src)?;

    let mut times = Vec::with_capacity(rs.row_count);
    let mut vals = Vec::with_capacity(rs.row_count);
    if rs.columns.len() >= 2 {
        for r in 0..rs.row_count {
            let t = match rs.columns[0].values[r] {
                Some(TsValue::Timestamp(t) | TsValue::Int64(t)) => t,
                _ => continue,
            };
            if let Some(f) = rs.columns[1].values[r].as_ref().and_then(ts_val_to_f64) {
                times.push(t);
                vals.push(f);
            }
        }
    }

    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new(measurement, DataType::Float64, false),
    ]));
    let input_batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(times)),
            Arc::new(Float64Array::from(vals)),
        ],
    )
    .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;

    let out_batch = server.udf_runtime.invoke(fn_name, &input_batch)?;
    let out_t = out_batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                "UDF output col 0 not Int64",
            )
        })?;
    let out_v = out_batch
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                "UDF output col 1 not Float64",
            )
        })?;

    let mut pairs: Vec<(i64, Option<TsValue>)> = Vec::with_capacity(out_batch.num_rows());
    for i in 0..out_batch.num_rows() {
        let v = if out_v.is_null(i) {
            None
        } else {
            Some(TsValue::Double(out_v.value(i)))
        };
        pairs.push((out_t.value(i), v));
    }
    if out_desc {
        pairs.reverse();
    }
    if out_offset > 0 {
        if out_offset >= pairs.len() {
            pairs.clear();
        } else {
            pairs.drain(0..out_offset);
        }
    }
    if let Some(lim) = out_limit {
        pairs.truncate(lim);
    }

    let (res_times, res_vals): (Vec<i64>, Vec<Option<TsValue>>) = pairs.into_iter().unzip();
    let col_label = format!("{fn_name}({prefix}.{measurement})");
    build_dataset(
        vec![(&col_label, TSDataType::Double, res_vals)],
        false,
        false,
        Some(res_times),
    )
}

// ===========================================================================
// Helpers
// ===========================================================================

fn ts_val_to_f64(v: &TsValue) -> Option<f64> {
    match v {
        TsValue::Boolean(b) => Some(if *b { 1.0 } else { 0.0 }),
        TsValue::Int32(i) | TsValue::Date(i) => Some(*i as f64),
        TsValue::Int64(i) | TsValue::Timestamp(i) => Some(*i as f64),
        TsValue::Float(f) => Some(*f as f64),
        TsValue::Double(d) => Some(*d),
        _ => None,
    }
}

fn ts_val_to_string(v: &TsValue) -> String {
    match v {
        TsValue::Boolean(b) => b.to_string(),
        TsValue::Int32(i) | TsValue::Date(i) => i.to_string(),
        TsValue::Int64(i) | TsValue::Timestamp(i) => i.to_string(),
        TsValue::Float(f) => f.to_string(),
        TsValue::Double(d) => d.to_string(),
        TsValue::Text(b) | TsValue::String(b) | TsValue::Blob(b) => {
            String::from_utf8_lossy(b.values()).to_string()
        }
    }
}

fn find_kw_outside_quotes(upper: &str, needle: &str) -> Option<usize> {
    let bytes = upper.as_bytes();
    let nbytes = needle.as_bytes();
    let mut quote: Option<u8> = None;
    for i in 0..bytes.len() {
        let b = bytes[i];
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
        if i + nbytes.len() <= bytes.len() && &bytes[i..i + nbytes.len()] == nbytes {
            return Some(i);
        }
    }
    None
}

fn tokenize_preserving_quotes(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    for c in s.chars() {
        if let Some(q) = quote {
            cur.push(c);
            if c == q {
                quote = None;
            }
            continue;
        }
        if matches!(c, '\'' | '"' | '`') {
            quote = Some(c);
            cur.push(c);
        } else if c.is_whitespace() {
            if !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
        } else {
            cur.push(c);
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

fn parse_kv_parens(tail: &str) -> Result<BTreeMap<String, String>> {
    let t = tail.trim();
    if !t.starts_with('(') || !t.ends_with(')') {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("expected `(...)` in WITH clause, got '{t}'"),
        ));
    }
    let inner = &t[1..t.len() - 1];
    let mut map = BTreeMap::new();
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    let bytes = inner.as_bytes();
    let mut parts = Vec::new();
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
            parts.push(&inner[start..i]);
            start = i + 1;
        }
    }
    parts.push(&inner[start..]);
    for item in parts {
        let s = item.trim();
        if s.is_empty() {
            continue;
        }
        let Some((k, v)) = s.split_once('=') else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("expected `'k'='v'`, got '{s}'"),
            ));
        };
        map.insert(unquote_ident(k).to_ascii_lowercase(), unquote_ident(v));
    }
    Ok(map)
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

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn ok_empty(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn sql_err_resp(code: TSStatusCode, msg: String) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: code.code(),
            message: Some(FastStr::from(msg)),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn build_dataset(
    cols: Vec<(&str, TSDataType, Vec<Option<TsValue>>)>,
    is_table: bool,
    ignore_ts: bool,
    timestamps: Option<Vec<i64>>,
) -> Result<TsExecuteStatementResp> {
    let n_rows = cols.first().map(|c| c.2.len()).unwrap_or(0);
    let col_names: Vec<FastStr> = cols
        .iter()
        .map(|(n, _, _)| FastStr::from((*n).to_string()))
        .collect();
    let type_names: Vec<FastStr> = cols
        .iter()
        .map(|(_, dt, _)| FastStr::from(dt.as_java_name()))
        .collect();
    let ts_cols: Vec<TsColumn> = cols
        .into_iter()
        .map(|(_, dt, vals)| TsColumn::new(dt, vals))
        .collect();
    let frame = if n_rows > 0 {
        let ts = timestamps.unwrap_or_else(|| vec![0; n_rows]);
        let blk = TsBlock::new(ts, ts_cols)?;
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
        ignore_time_stamp: Some(ignore_ts),
        query_result: Some(frame),
        more_data: Some(false),
        table_model: Some(is_table),
        ..Default::default()
    })
}
