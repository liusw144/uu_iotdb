// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/planner/node/DeviceTableScanNode.java

use std::any::Any;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    StringBuilder,
};
use arrow_array::{ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::ScalarValue;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::{Expr, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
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

/// DataFusion [`TableProvider`] backed by an IoTDB [`DataRegion`] and device metadata.
///
/// Supports:
/// - **Projection pushdown**: only reads projected `FIELD` measurements from `DataRegion`.
/// - **Time predicate pushdown**: pushes `time` comparisons into `SeriesScan` `Filter`.
/// - **TAG / ATTRIBUTE pruning**: prunes devices using `=` and `IN (...)` predicates before scanning storage.
/// - **Early-stop `LIMIT` pushdown**: stops scanning remaining devices when unfiltered `LIMIT` is satisfied.
/// - **Chunked streaming `RecordBatch`es & `max_scan_rows` OOM guard**: avoids giant single-batch allocations.
pub struct IoTDBTableProvider {
    table_name: String,
    columns: Vec<QueryColumnSpec>,
    devices: Vec<QueryDeviceSpec>,
    region: Arc<Mutex<DataRegion>>,
    schema: SchemaRef,
    batch_size: usize,
    max_scan_rows: Option<usize>,
}

impl std::fmt::Debug for IoTDBTableProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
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
            max_scan_rows: None,
        }
    }

    /// Configures the Arrow `RecordBatch` chunk size emitted during table scans (default: `4096`).
    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    /// Configures an OOM safety cap on the maximum rows materialized by a single table scan.
    pub fn with_max_scan_rows(mut self, max_rows: usize) -> Self {
        self.max_scan_rows = Some(max_rows);
        self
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
    fn prune_devices(&self, filters: &[Expr]) -> Vec<&QueryDeviceSpec> {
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
            return self.devices.iter().collect();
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
        // Mark as Inexact so DataFusion pushes filters down for pruning/SeriesScan
        // while still applying exact evaluation on top.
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
        let time_col = self.time_col_name();
        let time_filter = extract_time_filter(filters, time_col);

        // 2. Prune devices by TAG / ATTRIBUTE predicates.
        let pruned_devices = self.prune_devices(filters);

        // 3. Scan FIELD columns for surviving devices.
        //    In IoTDB Table Model, a row exists at timestamp `t` if ANY FIELD column is non-null
        //    at `t`. Scan all FIELD columns so rows where a projected field is NULL are preserved.
        let fields_to_scan: Vec<&QueryColumnSpec> = self
            .columns
            .iter()
            .filter(|c| c.category == QueryColumnCategory::Field)
            .collect();

        let tag_names = self.tag_column_names();
        let tag_idx_map: HashMap<&str, usize> =
            tag_names.iter().enumerate().map(|(i, &n)| (n, i)).collect();

        // Only apply early-stop LIMIT pushdown when there are no residual unpushed filters.
        let early_limit = if filters.is_empty() { limit } else { None };

        // 4. Scan DataRegion per surviving device using off-lock MVCC series snapshots and
        //    assemble rows with OOM row guard.
        let mut out_rows: Vec<(i64, &QueryDeviceSpec, HashMap<String, TsValue>)> = Vec::new();
        'dev_loop: for dev in pruned_devices {
            let remaining_limit = early_limit.map(|lim| lim.saturating_sub(out_rows.len()));
            if remaining_limit == Some(0) {
                break 'dev_loop;
            }
            // Capture pinned MVCC snapshots under lock in microseconds, then drop the mutex
            // before executing any TsFile disk I/O.
            let snapshots: Vec<(&str, iotdb_storage::RegionSeriesSnapshot)> = {
                let region = self.region.lock();
                fields_to_scan
                    .iter()
                    .map(|fcol| {
                        (
                            fcol.name.as_str(),
                            region.snapshot_series(
                                &dev.device_id,
                                &fcol.name,
                                time_filter.as_ref(),
                            ),
                        )
                    })
                    .collect()
            };
            let mut by_ts: BTreeMap<i64, HashMap<String, TsValue>> = BTreeMap::new();
            for (fname, snap) in snapshots {
                let pts = snap
                    .scan_asc(time_filter.as_ref(), remaining_limit)
                    .map_err(|e| DataFusionError::External(Box::new(e)))?;
                for (ts, val) in pts {
                    by_ts.entry(ts).or_default().insert(fname.to_string(), val);
                }
            }
            for (ts, field_map) in by_ts {
                out_rows.push((ts, dev, field_map));
                if let Some(cap) = self.max_scan_rows {
                    if out_rows.len() > cap {
                        return Err(DataFusionError::ResourcesExhausted(format!(
                            "table '{}' scan exceeded max_scan_rows limit ({cap})",
                            self.table_name
                        )));
                    }
                }
                if let Some(lim) = early_limit {
                    if out_rows.len() >= lim {
                        break 'dev_loop;
                    }
                }
            }
        }

        // 5. Build chunked Arrow RecordBatches matching projected schema.
        let batches = if out_rows.is_empty() {
            vec![RecordBatch::new_empty(Arc::clone(&proj_schema))]
        } else {
            let chunk_sz = self.batch_size.max(1);
            let mut result = Vec::with_capacity(out_rows.len().div_ceil(chunk_sz));
            for chunk in out_rows.chunks(chunk_sz) {
                let mut arrays: Vec<ArrayRef> = Vec::with_capacity(proj_indices.len());
                for &col_idx in &proj_indices {
                    let spec = &self.columns[col_idx];
                    let arr = build_arrow_column(spec, chunk, &tag_idx_map);
                    arrays.push(arr);
                }
                result.push(RecordBatch::try_new_with_options(
                    Arc::clone(&proj_schema),
                    arrays,
                    &RecordBatchOptions::new().with_row_count(Some(chunk.len())),
                )?);
            }
            result
        };

        let exec = MemorySourceConfig::try_new_exec(&[batches], proj_schema, None)?;
        Ok(exec)
    }
}

fn build_arrow_column(
    spec: &QueryColumnSpec,
    rows: &[(i64, &QueryDeviceSpec, HashMap<String, TsValue>)],
    tag_idx_map: &HashMap<&str, usize>,
) -> ArrayRef {
    let n = rows.len();
    match spec.category {
        QueryColumnCategory::Time => {
            let mut b = Int64Builder::with_capacity(n);
            for (ts, _, _) in rows {
                b.append_value(*ts);
            }
            Arc::new(b.finish())
        }
        QueryColumnCategory::Tag => {
            let ti = tag_idx_map.get(spec.name.as_str()).copied();
            let mut b = StringBuilder::with_capacity(n, n * 8);
            for (_, dev, _) in rows {
                match ti
                    .and_then(|i| dev.tag_values.get(i))
                    .and_then(|o| o.as_deref())
                {
                    Some(s) => b.append_value(s),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        QueryColumnCategory::Attribute => {
            let mut b = StringBuilder::with_capacity(n, n * 8);
            for (_, dev, _) in rows {
                match dev.attributes.get(&spec.name).and_then(|o| o.as_deref()) {
                    Some(s) => b.append_value(s),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        QueryColumnCategory::Field => match spec.data_type {
            TSDataType::Boolean => {
                let mut b = BooleanBuilder::with_capacity(n);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Boolean(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            TSDataType::Int32 | TSDataType::Date => {
                let mut b = Int32Builder::with_capacity(n);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Int32(v) | TsValue::Date(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            TSDataType::Int64 | TSDataType::Timestamp => {
                let mut b = Int64Builder::with_capacity(n);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Int64(v) | TsValue::Timestamp(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            TSDataType::Float => {
                let mut b = Float32Builder::with_capacity(n);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Float(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            TSDataType::Double => {
                let mut b = Float64Builder::with_capacity(n);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Double(v)) => b.append_value(*v),
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            TSDataType::Blob | TSDataType::Object => {
                let mut b = BinaryBuilder::with_capacity(n, n * 8);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Blob(bin) | TsValue::Text(bin) | TsValue::String(bin)) => {
                            b.append_value(bin.values())
                        }
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
            _ => {
                let mut b = StringBuilder::with_capacity(n, n * 8);
                for (_, _, fm) in rows {
                    match fm.get(&spec.name) {
                        Some(TsValue::Text(bin) | TsValue::String(bin) | TsValue::Blob(bin)) => {
                            b.append_value(String::from_utf8_lossy(bin.values()))
                        }
                        _ => b.append_null(),
                    }
                }
                Arc::new(b.finish())
            }
        },
    }
}

// ---------------------------------------------------------------------------
// Predicate extraction helpers
// ---------------------------------------------------------------------------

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
