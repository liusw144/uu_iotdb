// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/planner/node/DeviceTableScanNode.java

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    StringBuilder,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::ScalarValue;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::execution::{RecordBatchStream, SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures::Stream;
use iotdb_storage::DataRegion;
use parking_lot::Mutex;
use tsfile::device_id::DeviceID;
use tsfile::enums::TSDataType;
use tsfile::filter::Filter;
use tsfile::reader::TsValue;

pub const IOTDB_TYPE_META_KEY: &str = "iotdb_type";

/// Column category inside a table exposed to DataFusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QueryColumnCategory {
    Time,
    Tag,
    Attribute,
    Field,
}

/// Column specification for [`IoTDBTableProvider`].
#[derive(Debug, Clone)]
pub struct QueryColumnSpec {
    pub name: String,
    pub data_type: TSDataType,
    pub category: QueryColumnCategory,
}

/// Device metadata snapshot for device/attribute pruning during table scan.
#[derive(Debug, Clone)]
pub struct QueryDeviceSpec {
    pub tag_values: Vec<Option<String>>,
    pub attributes: BTreeMap<String, Option<String>>,
    pub device_id: DeviceID,
}

/// Runtime scan telemetry captured per [`IoTDBTableProvider`] for profiling and testing
/// (verifies column pruning and `ORDER BY time DESC LIMIT` point-scan bounds).
#[derive(Debug, Default, Clone)]
pub struct TableScanStats {
    pub fields_scanned: Vec<String>,
    pub points_scanned: usize,
    pub batches_emitted: usize,
}

/// Optional planner hint enabling reverse-time scan + per-device top-K pushdown for
/// `ORDER BY time DESC LIMIT n [OFFSET m]` queries.
#[derive(Debug, Clone, Copy)]
pub struct DescScanHint {
    pub descending: bool,
    pub per_device_limit: Option<usize>,
}

/// DataFusion [`TableProvider`] backed by an IoTDB [`DataRegion`] and device metadata.
///
/// Supports:
/// - **True streaming [`ExecutionPlan`] (`IoTDBTableScanExec`)**: lazily scans one device and
///   one chunk (`batch_size`) at a time instead of materializing the whole table during `scan()`.
/// - **True column pruning**: only reads projected `FIELD` columns from `DataRegion` (falls back
///   to all `FIELD` columns only when zero `FIELD` columns are projected, e.g. `COUNT(*)`).
/// - **Columnar K-way merge**: eliminates per-row `HashMap<String, TsValue>` allocations.
/// - **Time / TAG / ATTRIBUTE pushdown**: pushes `time` predicates into `SeriesScan` `Filter`
///   and prunes devices via `=` / `IN (...)` before reading storage.
/// - **Exact `LIMIT` & `ORDER BY time DESC LIMIT` pushdown**: stops scanning as soon as exact
///   time/TAG/ATTRIBUTE filters + `LIMIT` are satisfied, or scans each device in reverse order
///   for top-K `DESC` queries.
/// - **OOM guard & cooperative cancellation**: enforces `max_scan_rows` and checks `cancel_flag`.
pub struct IoTDBTableProvider {
    table_name: String,
    columns: Vec<QueryColumnSpec>,
    devices: Vec<QueryDeviceSpec>,
    region: Arc<Mutex<DataRegion>>,
    schema: SchemaRef,
    batch_size: usize,
    max_scan_rows: Mutex<Option<usize>>,
    cancel_flag: Mutex<Option<Arc<AtomicBool>>>,
    desc_hint: Mutex<Option<DescScanHint>>,
    preserve_sparse_null_rows: AtomicBool,
    stats: Arc<Mutex<TableScanStats>>,
}

impl fmt::Debug for IoTDBTableProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoTDBTableProvider")
            .field("table_name", &self.table_name)
            .field("columns", &self.columns.len())
            .field("devices", &self.devices.len())
            .finish()
    }
}

impl IoTDBTableProvider {
    pub fn new(
        table_name: impl Into<String>,
        columns: Vec<QueryColumnSpec>,
        devices: Vec<QueryDeviceSpec>,
        region: Arc<Mutex<DataRegion>>,
    ) -> Self {
        let fields: Vec<Field> = columns
            .iter()
            .map(|c| {
                let mut meta = HashMap::new();
                meta.insert(
                    IOTDB_TYPE_META_KEY.to_string(),
                    ts_data_type_tag(c.data_type).to_string(),
                );
                Field::new(
                    &c.name,
                    ts_data_type_to_arrow(c.data_type),
                    c.category != QueryColumnCategory::Time,
                )
                .with_metadata(meta)
            })
            .collect();
        let schema = Arc::new(Schema::new(fields));
        Self {
            table_name: table_name.into(),
            columns,
            devices,
            region,
            schema,
            batch_size: 4096,
            max_scan_rows: Mutex::new(None),
            cancel_flag: Mutex::new(None),
            desc_hint: Mutex::new(None),
            preserve_sparse_null_rows: AtomicBool::new(false),
            stats: Arc::new(Mutex::new(TableScanStats::default())),
        }
    }

    /// Configures the Arrow `RecordBatch` chunk size emitted during table scans (default: `4096`).
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Configures an OOM safety cap on the maximum rows materialized by a single table scan.
    pub fn with_max_scan_rows(self, max_rows: usize) -> Self {
        *self.max_scan_rows.lock() = Some(max_rows);
        self
    }

    /// Sets `max_scan_rows` dynamically (used by query engine options).
    pub fn set_max_scan_rows(&self, max_rows: Option<usize>) {
        if max_rows.is_some() {
            *self.max_scan_rows.lock() = max_rows;
        }
    }

    /// Attaches a cooperative cancellation flag (`KILL QUERY` / query timeout).
    pub fn with_cancel_flag(self, flag: Arc<AtomicBool>) -> Self {
        *self.cancel_flag.lock() = Some(flag);
        self
    }

    /// Attaches a cooperative cancellation flag dynamically.
    pub fn set_cancel_flag(&self, flag: Option<Arc<AtomicBool>>) {
        *self.cancel_flag.lock() = flag;
    }

    /// Configures reverse-time scan / per-device top-K pushdown hint.
    pub fn set_desc_hint(&self, hint: Option<DescScanHint>) {
        *self.desc_hint.lock() = hint;
    }

    /// When enabled (e.g. for `FILL METHOD PREVIOUS|LINEAR|CONSTANT`), scans all `FIELD` columns
    /// so timestamps where a projected field is NULL (while another field is non-NULL) remain
    /// materialized for gap-filling.
    pub fn set_preserve_sparse_null_rows(&self, preserve: bool) {
        self.preserve_sparse_null_rows
            .store(preserve, Ordering::Relaxed);
    }

    /// Returns a snapshot of scan statistics (fields read & storage points scanned).
    pub fn scan_stats(&self) -> TableScanStats {
        self.stats.lock().clone()
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    fn time_col_name(&self) -> &str {
        self.columns
            .iter()
            .find(|c| c.category == QueryColumnCategory::Time)
            .map(|c| c.name.as_str())
            .unwrap_or("time")
    }

    fn tag_column_names(&self) -> Vec<&str> {
        self.columns
            .iter()
            .filter(|c| c.category == QueryColumnCategory::Tag)
            .map(|c| c.name.as_str())
            .collect()
    }

    /// Filter devices by pushed-down TAG / ATTRIBUTE `=` and `IN` predicates.
    fn prune_devices(&self, filters: &[Expr]) -> Vec<QueryDeviceSpec> {
        let tag_names = self.tag_column_names();
        let tag_idx: HashMap<&str, usize> =
            tag_names.iter().enumerate().map(|(i, &n)| (n, i)).collect();
        let attr_names: HashSet<&str> = self
            .columns
            .iter()
            .filter(|c| c.category == QueryColumnCategory::Attribute)
            .map(|c| c.name.as_str())
            .collect();

        // Collect conjunctive equality / IN constraints: col_name -> allowed string values
        let mut constraints: Vec<(String, HashSet<String>)> = Vec::new();
        for f in filters {
            collect_string_constraints(f, &tag_idx, &attr_names, &mut constraints);
        }

        if constraints.is_empty() {
            return self.devices.clone();
        }

        self.devices
            .iter()
            .filter(|dev| {
                for (col, allowed) in &constraints {
                    let val_opt = if let Some(&ti) = tag_idx.get(col.as_str()) {
                        dev.tag_values.get(ti).and_then(|o| o.as_deref())
                    } else {
                        dev.attributes.get(col).and_then(|o| o.as_deref())
                    };
                    match val_opt {
                        Some(v) if allowed.contains(v) => {}
                        _ => return false,
                    }
                }
                true
            })
            .cloned()
            .collect()
    }
}

#[async_trait]
impl TableProvider for IoTDBTableProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> DfResult<Vec<TableProviderFilterPushDown>> {
        // Keep Inexact so DataFusion still verifies residual predicates, while our
        // ExecutionPlan enables exact LIMIT / DESC pushdown whenever `all_filters_exact` holds.
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let proj_indices: Vec<usize> = match projection {
            Some(p) => p.clone(),
            None => (0..self.columns.len()).collect(),
        };
        let proj_schema = Arc::new(self.schema.project(&proj_indices)?);

        // 1. Extract pushed-down time filter for SeriesScan.
        let time_col = self.time_col_name().to_string();
        let time_filter = extract_time_filter(filters, &time_col);

        // 2. Prune devices by TAG / ATTRIBUTE predicates.
        let pruned_devices = self.prune_devices(filters);

        // 3. True column pruning: read ONLY projected `FIELD` columns.
        //    When zero `FIELD` columns are projected (e.g. `SELECT COUNT(*)` or `SELECT time, tag`),
        //    or when `FILL` requires sparse NULL gaps from sibling fields, scan all `FIELD` columns.
        let preserve_sparse = self.preserve_sparse_null_rows.load(Ordering::Relaxed);
        let projected_fields: Vec<QueryColumnSpec> = proj_indices
            .iter()
            .filter_map(|&idx| self.columns.get(idx))
            .filter(|c| c.category == QueryColumnCategory::Field)
            .cloned()
            .collect();
        let fields_to_scan: Vec<QueryColumnSpec> =
            if !preserve_sparse && !projected_fields.is_empty() {
                projected_fields
            } else {
                self.columns
                    .iter()
                    .filter(|c| c.category == QueryColumnCategory::Field)
                    .cloned()
                    .collect()
            };

        let tag_names = self.tag_column_names();
        let tag_idx_ref: HashMap<&str, usize> =
            tag_names.iter().enumerate().map(|(i, &n)| (n, i)).collect();
        let attr_names_ref: HashSet<&str> = self
            .columns
            .iter()
            .filter(|c| c.category == QueryColumnCategory::Attribute)
            .map(|c| c.name.as_str())
            .collect();

        let exact_filters = all_filters_exact(filters, &time_col, &tag_idx_ref, &attr_names_ref);
        let early_limit = if exact_filters { limit } else { None };

        let desc_hint = *self.desc_hint.lock();
        let (descending, per_device_limit) = match desc_hint {
            Some(h) if h.descending && exact_filters => (true, h.per_device_limit),
            Some(h) if h.descending => (true, None),
            _ => (false, None),
        };

        let tag_idx_map: HashMap<String, usize> = tag_idx_ref
            .into_iter()
            .map(|(k, v)| (k.to_string(), v))
            .collect();

        let exec = IoTDBTableScanExec::new(
            self.table_name.clone(),
            self.columns.clone(),
            proj_indices,
            proj_schema,
            fields_to_scan,
            tag_idx_map,
            pruned_devices,
            Arc::clone(&self.region),
            time_filter,
            descending,
            early_limit,
            per_device_limit,
            self.batch_size,
            *self.max_scan_rows.lock(),
            self.cancel_flag.lock().clone(),
            Arc::clone(&self.stats),
        );
        Ok(Arc::new(exec))
    }
}

// ---------------------------------------------------------------------------
// Streaming ExecutionPlan & RecordBatchStream
// ---------------------------------------------------------------------------

struct IoTDBTableScanExec {
    table_name: String,
    columns: Vec<QueryColumnSpec>,
    proj_indices: Vec<usize>,
    proj_schema: SchemaRef,
    fields_to_scan: Vec<QueryColumnSpec>,
    tag_idx_map: HashMap<String, usize>,
    devices: Vec<QueryDeviceSpec>,
    region: Arc<Mutex<DataRegion>>,
    time_filter: Option<Filter>,
    descending: bool,
    early_limit: Option<usize>,
    per_device_limit: Option<usize>,
    batch_size: usize,
    max_scan_rows: Option<usize>,
    cancel_flag: Option<Arc<AtomicBool>>,
    stats: Arc<Mutex<TableScanStats>>,
    properties: PlanProperties,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for IoTDBTableScanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IoTDBTableScanExec")
            .field("table_name", &self.table_name)
            .field("devices", &self.devices.len())
            .field("fields_to_scan", &self.fields_to_scan.len())
            .field("descending", &self.descending)
            .field("early_limit", &self.early_limit)
            .field("per_device_limit", &self.per_device_limit)
            .finish()
    }
}

impl IoTDBTableScanExec {
    #[allow(clippy::too_many_arguments)]
    fn new(
        table_name: String,
        columns: Vec<QueryColumnSpec>,
        proj_indices: Vec<usize>,
        proj_schema: SchemaRef,
        fields_to_scan: Vec<QueryColumnSpec>,
        tag_idx_map: HashMap<String, usize>,
        devices: Vec<QueryDeviceSpec>,
        region: Arc<Mutex<DataRegion>>,
        time_filter: Option<Filter>,
        descending: bool,
        early_limit: Option<usize>,
        per_device_limit: Option<usize>,
        batch_size: usize,
        max_scan_rows: Option<usize>,
        cancel_flag: Option<Arc<AtomicBool>>,
        stats: Arc<Mutex<TableScanStats>>,
    ) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&proj_schema)),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            table_name,
            columns,
            proj_indices,
            proj_schema,
            fields_to_scan,
            tag_idx_map,
            devices,
            region,
            time_filter,
            descending,
            early_limit,
            per_device_limit,
            batch_size,
            max_scan_rows,
            cancel_flag,
            stats,
            properties,
            metrics: ExecutionPlanMetricsSet::new(),
        }
    }
}

impl DisplayAs for IoTDBTableScanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let field_names: Vec<&str> = self
            .fields_to_scan
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        write!(
            f,
            "IoTDBTableScanExec: table={}, devices={}, fields=[{}], order={}, limit={:?}, per_device_limit={:?}",
            self.table_name,
            self.devices.len(),
            field_names.join(","),
            if self.descending { "DESC" } else { "ASC" },
            self.early_limit,
            self.per_device_limit,
        )
    }
}

impl ExecutionPlan for IoTDBTableScanExec {
    fn name(&self) -> &str {
        "IoTDBTableScanExec"
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn properties(&self) -> &PlanProperties {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "IoTDBTableScanExec does not accept child plans".into(),
            ));
        }
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DfResult<SendableRecordBatchStream> {
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        {
            let mut st = self.stats.lock();
            st.fields_scanned = self.fields_to_scan.iter().map(|c| c.name.clone()).collect();
            st.points_scanned = 0;
            st.batches_emitted = 0;
        }
        let field_pos_by_name: HashMap<String, usize> = self
            .fields_to_scan
            .iter()
            .enumerate()
            .map(|(i, c)| (c.name.clone(), i))
            .collect();
        Ok(Box::pin(IoTDBTableScanStream {
            table_name: self.table_name.clone(),
            columns: self.columns.clone(),
            proj_indices: self.proj_indices.clone(),
            proj_schema: Arc::clone(&self.proj_schema),
            fields_to_scan: self.fields_to_scan.clone(),
            field_pos_by_name,
            tag_idx_map: self.tag_idx_map.clone(),
            devices: self.devices.clone(),
            dev_idx: 0,
            region: Arc::clone(&self.region),
            time_filter: self.time_filter.clone(),
            descending: self.descending,
            early_limit: self.early_limit,
            per_device_limit: self.per_device_limit,
            batch_size: self.batch_size.max(1),
            max_scan_rows: self.max_scan_rows,
            cancel_flag: self.cancel_flag.clone(),
            stats: Arc::clone(&self.stats),
            pending: VecDeque::new(),
            emitted_rows: 0,
            baseline,
            finished: false,
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
}

struct IoTDBTableScanStream {
    table_name: String,
    columns: Vec<QueryColumnSpec>,
    proj_indices: Vec<usize>,
    proj_schema: SchemaRef,
    fields_to_scan: Vec<QueryColumnSpec>,
    field_pos_by_name: HashMap<String, usize>,
    tag_idx_map: HashMap<String, usize>,
    devices: Vec<QueryDeviceSpec>,
    dev_idx: usize,
    region: Arc<Mutex<DataRegion>>,
    time_filter: Option<Filter>,
    descending: bool,
    early_limit: Option<usize>,
    per_device_limit: Option<usize>,
    batch_size: usize,
    max_scan_rows: Option<usize>,
    cancel_flag: Option<Arc<AtomicBool>>,
    stats: Arc<Mutex<TableScanStats>>,
    pending: VecDeque<RecordBatch>,
    emitted_rows: usize,
    baseline: BaselineMetrics,
    finished: bool,
}

impl IoTDBTableScanStream {
    fn check_cancelled(&self) -> DfResult<()> {
        if self
            .cancel_flag
            .as_ref()
            .is_some_and(|f| f.load(Ordering::Relaxed))
        {
            return Err(DataFusionError::Execution(
                "query execution was cancelled".into(),
            ));
        }
        Ok(())
    }

    fn load_next_device_batches(&mut self) -> DfResult<bool> {
        while self.pending.is_empty() {
            self.check_cancelled()?;
            if let Some(lim) = self.early_limit {
                if self.emitted_rows >= lim {
                    return Ok(false);
                }
            }
            if self.dev_idx >= self.devices.len() {
                return Ok(false);
            }
            let dev = self.devices[self.dev_idx].clone();
            self.dev_idx += 1;

            let global_rem = self
                .early_limit
                .map(|lim| lim.saturating_sub(self.emitted_rows));
            let scan_limit = match (global_rem, self.per_device_limit) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
            if scan_limit == Some(0) {
                return Ok(false);
            }

            // Capture MVCC snapshots under lock in microseconds, then drop the mutex immediately
            // before executing any TsFile disk I/O or decompression.
            let snapshots: Vec<iotdb_storage::RegionSeriesSnapshot> = {
                let region = self.region.lock();
                self.fields_to_scan
                    .iter()
                    .map(|fcol| {
                        region.snapshot_series(
                            &dev.device_id,
                            &fcol.name,
                            self.time_filter.as_ref(),
                        )
                    })
                    .collect()
            };

            if snapshots.is_empty() {
                continue;
            }

            // Fast path: single scanned FIELD column (zero HashMap, zero BTreeMap, zero merge overhead!)
            if snapshots.len() == 1 {
                let snap0 = snapshots.into_iter().next().unwrap();
                let pts = if self.descending {
                    snap0
                        .scan_desc(self.time_filter.as_ref(), scan_limit)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                } else {
                    snap0
                        .scan_asc(self.time_filter.as_ref(), scan_limit)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                };
                self.stats.lock().points_scanned += pts.len();
                if pts.is_empty() {
                    continue;
                }
                let mut offset = 0usize;
                while offset < pts.len() {
                    self.check_cancelled()?;
                    let end = (offset + self.batch_size).min(pts.len());
                    let slice = &pts[offset..end];
                    offset = end;

                    let next_total = self.emitted_rows + slice.len();
                    if let Some(cap) = self.max_scan_rows {
                        if next_total > cap {
                            return Err(DataFusionError::ResourcesExhausted(format!(
                                "table '{}' scan exceeded max_scan_rows limit ({cap})",
                                self.table_name
                            )));
                        }
                    }

                    let times: Vec<i64> = slice.iter().map(|(t, _)| *t).collect();
                    let col0: Vec<Option<TsValue>> =
                        slice.iter().map(|(_, v)| Some(v.clone())).collect();
                    let field_cols = vec![col0];
                    let batch = self.build_columnar_batch(&dev, &times, &field_cols)?;
                    self.emitted_rows += batch.num_rows();
                    self.pending.push_back(batch);
                }
                continue;
            }

            // General multi-field columnar K-way merge (zero per-row HashMap allocation!).
            let num_fields = snapshots.len();
            let mut series_pts: Vec<Vec<(i64, TsValue)>> = Vec::with_capacity(num_fields);
            let mut scanned_total = 0usize;
            for snap in snapshots {
                self.check_cancelled()?;
                let pts = if self.descending {
                    snap.scan_desc(self.time_filter.as_ref(), scan_limit)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                } else {
                    snap.scan_asc(self.time_filter.as_ref(), scan_limit)
                        .map_err(|e| DataFusionError::External(Box::new(e)))?
                };
                scanned_total += pts.len();
                series_pts.push(pts);
            }
            self.stats.lock().points_scanned += scanned_total;

            let mut cursors = vec![0usize; num_fields];
            let mut chunk_times: Vec<i64> = Vec::with_capacity(self.batch_size);
            let mut chunk_fields: Vec<Vec<Option<TsValue>>> = (0..num_fields)
                .map(|_| Vec::with_capacity(self.batch_size))
                .collect();
            let mut dev_emitted = 0usize;

            loop {
                if let Some(lim) = scan_limit {
                    if dev_emitted >= lim {
                        break;
                    }
                }
                // Pick the next timestamp across all active field cursors.
                let mut next_ts: Option<i64> = None;
                for k in 0..num_fields {
                    if let Some(&(ts, _)) = series_pts[k].get(cursors[k]) {
                        next_ts = Some(match next_ts {
                            None => ts,
                            Some(best) => {
                                if self.descending {
                                    best.max(ts)
                                } else {
                                    best.min(ts)
                                }
                            }
                        });
                    }
                }
                let Some(ts) = next_ts else {
                    break;
                };

                chunk_times.push(ts);
                for k in 0..num_fields {
                    if let Some(&(pts_ts, ref val)) = series_pts[k].get(cursors[k]) {
                        if pts_ts == ts {
                            chunk_fields[k].push(Some(val.clone()));
                            cursors[k] += 1;
                        } else {
                            chunk_fields[k].push(None);
                        }
                    } else {
                        chunk_fields[k].push(None);
                    }
                }
                dev_emitted += 1;

                if chunk_times.len() >= self.batch_size {
                    self.check_cancelled()?;
                    if let Some(cap) = self.max_scan_rows {
                        if self.emitted_rows + chunk_times.len() > cap {
                            return Err(DataFusionError::ResourcesExhausted(format!(
                                "table '{}' scan exceeded max_scan_rows limit ({cap})",
                                self.table_name
                            )));
                        }
                    }
                    let batch = self.build_columnar_batch(&dev, &chunk_times, &chunk_fields)?;
                    self.emitted_rows += batch.num_rows();
                    self.pending.push_back(batch);
                    chunk_times.clear();
                    for col in &mut chunk_fields {
                        col.clear();
                    }
                }
            }

            if !chunk_times.is_empty() {
                self.check_cancelled()?;
                if let Some(cap) = self.max_scan_rows {
                    if self.emitted_rows + chunk_times.len() > cap {
                        return Err(DataFusionError::ResourcesExhausted(format!(
                            "table '{}' scan exceeded max_scan_rows limit ({cap})",
                            self.table_name
                        )));
                    }
                }
                let batch = self.build_columnar_batch(&dev, &chunk_times, &chunk_fields)?;
                self.emitted_rows += batch.num_rows();
                self.pending.push_back(batch);
            }
        }
        Ok(!self.pending.is_empty())
    }

    fn build_columnar_batch(
        &self,
        dev: &QueryDeviceSpec,
        times: &[i64],
        field_cols: &[Vec<Option<TsValue>>],
    ) -> DfResult<RecordBatch> {
        let n = times.len();
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.proj_indices.len());
        for &col_idx in &self.proj_indices {
            let spec = &self.columns[col_idx];
            let arr = build_arrow_column_columnar(
                spec,
                dev,
                times,
                field_cols,
                &self.field_pos_by_name,
                &self.tag_idx_map,
            );
            arrays.push(arr);
        }
        RecordBatch::try_new_with_options(
            Arc::clone(&self.proj_schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(n)),
        )
        .map_err(DataFusionError::from)
    }
}

impl Stream for IoTDBTableScanStream {
    type Item = DfResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        let started = std::time::Instant::now();
        if self.pending.is_empty() {
            match self.load_next_device_batches() {
                Ok(true) => {}
                Ok(false) => {
                    self.finished = true;
                    self.baseline
                        .elapsed_compute()
                        .add_duration(started.elapsed());
                    return Poll::Ready(None);
                }
                Err(e) => {
                    self.finished = true;
                    self.baseline
                        .elapsed_compute()
                        .add_duration(started.elapsed());
                    return Poll::Ready(Some(Err(e)));
                }
            }
        }
        let Some(batch) = self.pending.pop_front() else {
            self.finished = true;
            self.baseline
                .elapsed_compute()
                .add_duration(started.elapsed());
            return Poll::Ready(None);
        };
        let n = batch.num_rows();
        self.baseline.record_output(n);
        self.stats.lock().batches_emitted += 1;
        self.baseline
            .elapsed_compute()
            .add_duration(started.elapsed());
        Poll::Ready(Some(Ok(batch)))
    }
}

impl RecordBatchStream for IoTDBTableScanStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.proj_schema)
    }
}

fn build_arrow_column_columnar(
    spec: &QueryColumnSpec,
    dev: &QueryDeviceSpec,
    times: &[i64],
    field_cols: &[Vec<Option<TsValue>>],
    field_pos_by_name: &HashMap<String, usize>,
    tag_idx_map: &HashMap<String, usize>,
) -> ArrayRef {
    let n = times.len();
    match spec.category {
        QueryColumnCategory::Time => {
            let mut b = Int64Builder::with_capacity(n);
            b.append_slice(times);
            Arc::new(b.finish())
        }
        QueryColumnCategory::Tag => {
            let val = tag_idx_map
                .get(&spec.name)
                .and_then(|&i| dev.tag_values.get(i))
                .and_then(|o| o.as_deref());
            let mut b = StringBuilder::with_capacity(n, val.map_or(0, |s| s.len() * n));
            match val {
                Some(s) => {
                    for _ in 0..n {
                        b.append_value(s);
                    }
                }
                None => {
                    for _ in 0..n {
                        b.append_null();
                    }
                }
            }
            Arc::new(b.finish())
        }
        QueryColumnCategory::Attribute => {
            let val = dev.attributes.get(&spec.name).and_then(|o| o.as_deref());
            let mut b = StringBuilder::with_capacity(n, val.map_or(0, |s| s.len() * n));
            match val {
                Some(s) => {
                    for _ in 0..n {
                        b.append_value(s);
                    }
                }
                None => {
                    for _ in 0..n {
                        b.append_null();
                    }
                }
            }
            Arc::new(b.finish())
        }
        QueryColumnCategory::Field => {
            let col_slice: Option<&[Option<TsValue>]> = field_pos_by_name
                .get(&spec.name)
                .and_then(|&p| field_cols.get(p))
                .map(|v| v.as_slice());
            match spec.data_type {
                TSDataType::Boolean => {
                    let mut b = BooleanBuilder::with_capacity(n);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(TsValue::Boolean(x)) => b.append_value(*x),
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                TSDataType::Int32 | TSDataType::Date => {
                    let mut b = Int32Builder::with_capacity(n);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(TsValue::Int32(x) | TsValue::Date(x)) => b.append_value(*x),
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                TSDataType::Int64 | TSDataType::Timestamp => {
                    let mut b = Int64Builder::with_capacity(n);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(TsValue::Int64(x) | TsValue::Timestamp(x)) => {
                                    b.append_value(*x)
                                }
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                TSDataType::Float => {
                    let mut b = Float32Builder::with_capacity(n);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(TsValue::Float(x)) => b.append_value(*x),
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                TSDataType::Double => {
                    let mut b = Float64Builder::with_capacity(n);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(TsValue::Double(x)) => b.append_value(*x),
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                TSDataType::Blob | TSDataType::Object => {
                    let mut b = BinaryBuilder::with_capacity(n, n * 8);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(
                                    TsValue::Blob(bin) | TsValue::Text(bin) | TsValue::String(bin),
                                ) => b.append_value(bin.values()),
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
                _ => {
                    let mut b = StringBuilder::with_capacity(n, n * 8);
                    if let Some(vals) = col_slice {
                        for v in vals {
                            match v {
                                Some(
                                    TsValue::Text(bin) | TsValue::String(bin) | TsValue::Blob(bin),
                                ) => b.append_value(String::from_utf8_lossy(bin.values())),
                                _ => b.append_null(),
                            }
                        }
                    } else {
                        for _ in 0..n {
                            b.append_null();
                        }
                    }
                    Arc::new(b.finish())
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Predicate extraction helpers
// ---------------------------------------------------------------------------

/// Returns `true` iff every filter in `filters` is completely and exactly enforced by our
/// pushed-down `time_filter` + `prune_devices` (enabling safe `LIMIT` & `DESC` pushdown).
fn all_filters_exact(
    filters: &[Expr],
    time_col: &str,
    tag_idx: &HashMap<&str, usize>,
    attr_names: &HashSet<&str>,
) -> bool {
    filters
        .iter()
        .all(|f| is_exact_pushed_filter(f, time_col, tag_idx, attr_names))
}

fn is_exact_pushed_filter(
    expr: &Expr,
    time_col: &str,
    tag_idx: &HashMap<&str, usize>,
    attr_names: &HashSet<&str>,
) -> bool {
    match expr {
        Expr::BinaryExpr(be) => match be.op {
            Operator::And => {
                is_exact_pushed_filter(&be.left, time_col, tag_idx, attr_names)
                    && is_exact_pushed_filter(&be.right, time_col, tag_idx, attr_names)
            }
            Operator::Eq => {
                if let (Some(col), Some(_)) = (expr_col_name(&be.left), expr_i64(&be.right)) {
                    if col.eq_ignore_ascii_case(time_col) {
                        return true;
                    }
                }
                if let (Some(_), Some(col)) = (expr_i64(&be.left), expr_col_name(&be.right)) {
                    if col.eq_ignore_ascii_case(time_col) {
                        return true;
                    }
                }
                if let (Some(col), Some(_)) = (expr_col_name(&be.left), expr_str(&be.right)) {
                    let lc = col.to_ascii_lowercase();
                    if tag_idx.contains_key(lc.as_str()) || attr_names.contains(lc.as_str()) {
                        return true;
                    }
                }
                if let (Some(_), Some(col)) = (expr_str(&be.left), expr_col_name(&be.right)) {
                    let lc = col.to_ascii_lowercase();
                    if tag_idx.contains_key(lc.as_str()) || attr_names.contains(lc.as_str()) {
                        return true;
                    }
                }
                false
            }
            Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq => {
                if let (Some(col), Some(_)) = (expr_col_name(&be.left), expr_i64(&be.right)) {
                    return col.eq_ignore_ascii_case(time_col);
                }
                if let (Some(_), Some(col)) = (expr_i64(&be.left), expr_col_name(&be.right)) {
                    return col.eq_ignore_ascii_case(time_col);
                }
                false
            }
            _ => false,
        },
        Expr::InList(in_list) if !in_list.negated => {
            if let Some(col) = expr_col_name(&in_list.expr) {
                let lc = col.to_ascii_lowercase();
                if (tag_idx.contains_key(lc.as_str()) || attr_names.contains(lc.as_str()))
                    && !in_list.list.is_empty()
                    && in_list.list.iter().all(|e| expr_str(e).is_some())
                {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

fn extract_time_filter(filters: &[Expr], time_col: &str) -> Option<Filter> {
    let mut acc: Option<Filter> = None;
    for f in filters {
        if let Some(tf) = expr_to_time_filter(f, time_col) {
            acc = Some(match acc {
                None => tf,
                Some(prev) => Filter::and(prev, tf),
            });
        }
    }
    acc
}

fn expr_to_time_filter(expr: &Expr, time_col: &str) -> Option<Filter> {
    match expr {
        Expr::BinaryExpr(be) => match be.op {
            Operator::And => {
                let l = expr_to_time_filter(&be.left, time_col);
                let r = expr_to_time_filter(&be.right, time_col);
                match (l, r) {
                    (Some(a), Some(b)) => Some(Filter::and(a, b)),
                    (Some(a), None) => Some(a),
                    (None, Some(b)) => Some(b),
                    (None, None) => None,
                }
            }
            op @ (Operator::Eq
            | Operator::NotEq
            | Operator::Lt
            | Operator::LtEq
            | Operator::Gt
            | Operator::GtEq) => {
                if let (Some(col), Some(val)) = (expr_col_name(&be.left), expr_i64(&be.right)) {
                    if col.eq_ignore_ascii_case(time_col) {
                        return Some(make_time_cmp(op, val));
                    }
                }
                if let (Some(val), Some(col)) = (expr_i64(&be.left), expr_col_name(&be.right)) {
                    if col.eq_ignore_ascii_case(time_col) {
                        return Some(make_time_cmp(flip_op(op), val));
                    }
                }
                None
            }
            _ => None,
        },
        _ => None,
    }
}

fn make_time_cmp(op: Operator, v: i64) -> Filter {
    match op {
        Operator::Eq => Filter::time_eq(v),
        Operator::NotEq => Filter::time_not_eq(v),
        Operator::Lt => Filter::time_lt(v),
        Operator::LtEq => Filter::time_lt_eq(v),
        Operator::Gt => Filter::time_gt(v),
        Operator::GtEq => Filter::time_gt_eq(v),
        _ => unreachable!(),
    }
}

fn flip_op(op: Operator) -> Operator {
    match op {
        Operator::Lt => Operator::Gt,
        Operator::LtEq => Operator::GtEq,
        Operator::Gt => Operator::Lt,
        Operator::GtEq => Operator::LtEq,
        other => other,
    }
}

fn collect_string_constraints(
    expr: &Expr,
    tag_idx: &HashMap<&str, usize>,
    attr_names: &HashSet<&str>,
    out: &mut Vec<(String, HashSet<String>)>,
) {
    match expr {
        Expr::BinaryExpr(be) if be.op == Operator::And => {
            collect_string_constraints(&be.left, tag_idx, attr_names, out);
            collect_string_constraints(&be.right, tag_idx, attr_names, out);
        }
        Expr::BinaryExpr(be) if be.op == Operator::Eq => {
            if let (Some(col), Some(val)) = (expr_col_name(&be.left), expr_str(&be.right)) {
                let lc = col.to_ascii_lowercase();
                if tag_idx.contains_key(lc.as_str()) || attr_names.contains(lc.as_str()) {
                    let mut set = HashSet::new();
                    set.insert(val);
                    out.push((lc, set));
                }
            } else if let (Some(val), Some(col)) = (expr_str(&be.left), expr_col_name(&be.right)) {
                let lc = col.to_ascii_lowercase();
                if tag_idx.contains_key(lc.as_str()) || attr_names.contains(lc.as_str()) {
                    let mut set = HashSet::new();
                    set.insert(val);
                    out.push((lc, set));
                }
            }
        }
        Expr::InList(in_list) if !in_list.negated => {
            if let Some(col) = expr_col_name(&in_list.expr) {
                let lc = col.to_ascii_lowercase();
                if tag_idx.contains_key(lc.as_str()) || attr_names.contains(lc.as_str()) {
                    let mut set = HashSet::new();
                    let mut all_str = true;
                    for item in &in_list.list {
                        if let Some(s) = expr_str(item) {
                            set.insert(s);
                        } else {
                            all_str = false;
                            break;
                        }
                    }
                    if all_str && !set.is_empty() {
                        out.push((lc, set));
                    }
                }
            }
        }
        _ => {}
    }
}

fn expr_col_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Column(c) => Some(c.name.as_str()),
        _ => None,
    }
}

fn expr_i64(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(ScalarValue::Int64(Some(v))) => Some(*v),
        Expr::Literal(ScalarValue::Int32(Some(v))) => Some(*v as i64),
        Expr::Literal(ScalarValue::UInt64(Some(v))) => Some(*v as i64),
        Expr::Literal(ScalarValue::TimestampMillisecond(Some(v), _)) => Some(*v),
        _ => None,
    }
}

fn expr_str(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(s)))
        | Expr::Literal(ScalarValue::LargeUtf8(Some(s)))
        | Expr::Literal(ScalarValue::Utf8View(Some(s))) => Some(s.clone()),
        _ => None,
    }
}

pub fn ts_data_type_to_arrow(dt: TSDataType) -> DataType {
    match dt {
        TSDataType::Boolean => DataType::Boolean,
        TSDataType::Int32 | TSDataType::Date => DataType::Int32,
        TSDataType::Int64 | TSDataType::Timestamp => DataType::Int64,
        TSDataType::Float => DataType::Float32,
        TSDataType::Double => DataType::Float64,
        TSDataType::Blob | TSDataType::Object => DataType::Binary,
        _ => DataType::Utf8,
    }
}

pub fn ts_data_type_tag(dt: TSDataType) -> &'static str {
    match dt {
        TSDataType::Boolean => "BOOLEAN",
        TSDataType::Int32 => "INT32",
        TSDataType::Int64 => "INT64",
        TSDataType::Float => "FLOAT",
        TSDataType::Double => "DOUBLE",
        TSDataType::Text => "TEXT",
        TSDataType::Timestamp => "TIMESTAMP",
        TSDataType::Date => "DATE",
        TSDataType::Blob => "BLOB",
        TSDataType::String => "STRING",
        TSDataType::Vector => "VECTOR",
        TSDataType::Object => "OBJECT",
        TSDataType::Unknown => "UNKNOWN",
    }
}
