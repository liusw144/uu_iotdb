// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/AnalyzeVisitor.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/ConcatPathOptimizer.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/LogicalPlanBuilder.java

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_schema::{SchemaRegion, TimeseriesSchemaInfo};
use iotdb_sql::{parse_tree_sql, TreeSelectStatement, TreeStatement};
use iotdb_storage::{DataRegion, SeriesAggOp};
use parking_lot::Mutex;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;
use tsfile::{DeviceID, Filter};

use crate::engine::{QueryResultColumn, QueryResultSet};

/// Abstraction over storage regions for tree-model query execution.
pub trait TreeDataSource {
    fn get_region(&self, database: &str) -> Result<Option<Arc<Mutex<DataRegion>>>>;
}

/// Simple map-backed [`TreeDataSource`] for unit/integration tests and embedded engines.
#[derive(Default)]
pub struct MapTreeDataSource {
    pub regions: BTreeMap<String, Arc<Mutex<DataRegion>>>,
}

impl TreeDataSource for MapTreeDataSource {
    fn get_region(&self, database: &str) -> Result<Option<Arc<Mutex<DataRegion>>>> {
        Ok(self.regions.get(database).cloned())
    }
}

/// Parsed select projection item after analyzing optional aggregation wrapper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggFunc {
    Count,
    Sum,
    Avg,
    MinValue,
    MaxValue,
    FirstValue,
    LastValue,
    MinTime,
    MaxTime,
}

impl AggFunc {
    pub fn parse(name: &str) -> Option<Self> {
        match name.to_ascii_lowercase().as_str() {
            "count" => Some(Self::Count),
            "sum" => Some(Self::Sum),
            "avg" => Some(Self::Avg),
            "min_value" | "min" => Some(Self::MinValue),
            "max_value" | "max" => Some(Self::MaxValue),
            "first_value" => Some(Self::FirstValue),
            "last_value" => Some(Self::LastValue),
            "min_time" => Some(Self::MinTime),
            "max_time" => Some(Self::MaxTime),
            _ => None,
        }
    }

    pub fn display_name(&self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Avg => "avg",
            Self::MinValue => "min_value",
            Self::MaxValue => "max_value",
            Self::FirstValue => "first_value",
            Self::LastValue => "last_value",
            Self::MinTime => "min_time",
            Self::MaxTime => "max_time",
        }
    }

    pub fn result_type(&self, input: TSDataType) -> TSDataType {
        match self {
            Self::Count | Self::MinTime | Self::MaxTime => TSDataType::Int64,
            Self::Sum | Self::Avg => TSDataType::Double,
            Self::MinValue | Self::MaxValue | Self::FirstValue | Self::LastValue => input,
        }
    }

    pub fn to_storage_op(&self) -> SeriesAggOp {
        match self {
            Self::Count => SeriesAggOp::Count,
            Self::Sum => SeriesAggOp::Sum,
            Self::Avg => SeriesAggOp::Avg,
            Self::MinValue => SeriesAggOp::MinValue,
            Self::MaxValue => SeriesAggOp::MaxValue,
            Self::FirstValue => SeriesAggOp::FirstValue,
            Self::LastValue => SeriesAggOp::LastValue,
            Self::MinTime => SeriesAggOp::MinTime,
            Self::MaxTime => SeriesAggOp::MaxTime,
        }
    }
}

/// One expanded concrete series target in a tree-model query plan.
#[derive(Debug, Clone)]
pub struct ExpandedSeries {
    pub info: TimeseriesSchemaInfo,
    pub device_path: String,
    pub measurement: String,
    pub agg: Option<AggFunc>,
    pub output_name: String,
}

/// Planned tree-model query after path concatenation, wildcard expansion,
/// `SLIMIT`/`SOFFSET` pruning, and time/value filter separation.
#[derive(Debug, Clone)]
pub struct TreeQueryPlan {
    pub align_by_device: bool,
    pub series: Vec<ExpandedSeries>,
    /// Extra non-projected series referenced only in `WHERE` value predicates.
    pub filter_series: Vec<ExpandedSeries>,
    pub time_filter: Option<Filter>,
    pub value_predicates: Vec<ValuePredicate>,
    pub having_clause: Option<String>,
    pub order_time_desc: bool,
    pub order_device_desc: bool,
    pub limit: Option<usize>,
    pub offset: usize,
}

/// Simple value predicate evaluated after series alignment.
#[derive(Debug, Clone)]
pub enum ValuePredicate {
    Cmp {
        col: String,
        op: CmpOp,
        rhs: PredValue,
    },
    IsNull {
        col: String,
        negated: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Neq,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug, Clone)]
pub enum PredValue {
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
}

/// Plans a parsed [`TreeSelectStatement`] against `schema`.
pub fn plan_tree_select(
    stmt: &TreeSelectStatement,
    schema: &SchemaRegion,
) -> Result<TreeQueryPlan> {
    let mut expanded = Vec::new();
    let mut seen_keys = BTreeSet::new();

    for item in &stmt.select_items {
        let (agg, path_expr) = parse_agg_expr(&item.expr);
        for from_prefix in &stmt.from_paths {
            let full_pattern = concat_path_pattern(from_prefix, &path_expr);
            let pattern = PartialPath::parse(&full_pattern)?;
            let matched = schema.show_timeseries(&pattern, false, None)?;
            for info in matched {
                let p = PartialPath::parse(&info.full_path)?;
                let device_path = p.device_path().map(|d| d.to_string()).unwrap_or_default();
                let measurement = p.measurement().to_string();
                let output_name = if let Some(alias) = &item.alias {
                    alias.clone()
                } else if let Some(ref a) = agg {
                    if stmt.align_by_device {
                        format!("{}({measurement})", a.display_name())
                    } else {
                        format!("{}({})", a.display_name(), info.full_path)
                    }
                } else if stmt.align_by_device {
                    measurement.clone()
                } else {
                    info.full_path.clone()
                };
                let dedup_key = (
                    info.full_path.clone(),
                    agg.as_ref().map(|a| a.display_name()),
                );
                if seen_keys.insert(dedup_key) {
                    expanded.push(ExpandedSeries {
                        info,
                        device_path,
                        measurement,
                        agg: agg.clone(),
                        output_name,
                    });
                }
            }

            // Transparently expand matching Tree Logical Views to their underlying physical source series.
            let matched_views = schema.show_logical_views(&pattern)?;
            for view in matched_views {
                let src_pat = PartialPath::parse(&view.source_path)?;
                let Some(src_info) = schema
                    .show_timeseries(&src_pat, false, None)?
                    .into_iter()
                    .next()
                else {
                    continue;
                };
                let src_p = PartialPath::parse(&src_info.full_path)?;
                let src_device = src_p
                    .device_path()
                    .map(|d| d.to_string())
                    .unwrap_or_default();
                let src_meas = src_p.measurement().to_string();
                let view_p = PartialPath::parse(&view.view_path)?;
                let view_meas = view_p.measurement().to_string();
                let output_name = if let Some(alias) = &item.alias {
                    alias.clone()
                } else if let Some(ref a) = agg {
                    if stmt.align_by_device {
                        format!("{}({view_meas})", a.display_name())
                    } else {
                        format!("{}({})", a.display_name(), view.view_path)
                    }
                } else if stmt.align_by_device {
                    view_meas
                } else {
                    view.view_path.clone()
                };
                let dedup_key = (
                    view.view_path.clone(),
                    agg.as_ref().map(|a| a.display_name()),
                );
                if seen_keys.insert(dedup_key) {
                    expanded.push(ExpandedSeries {
                        info: src_info,
                        device_path: src_device,
                        measurement: src_meas,
                        agg: agg.clone(),
                        output_name,
                    });
                }
            }
        }
    }

    // Apply SLIMIT / SOFFSET column pruning BEFORE scanning data!
    if !stmt.align_by_device {
        let soffset = stmt.soffset.unwrap_or(0).max(0) as usize;
        if soffset >= expanded.len() {
            expanded.clear();
        } else {
            expanded = expanded.into_iter().skip(soffset).collect();
        }
        if let Some(slimit) = stmt.slimit {
            expanded.truncate(slimit.max(0) as usize);
        }
    }

    let (time_filter, value_predicates) = match &stmt.where_clause {
        Some(w) => split_where_clause(w)?,
        None => (None, Vec::new()),
    };

    // Resolve any unprojected series referenced in `WHERE` value predicates so queries like
    // `SELECT s1 FROM root.db.d1 WHERE s2 > 10` scan `s2` for filtering without projecting it.
    let mut filter_series = Vec::new();
    if !value_predicates.is_empty() {
        let mut proj_or_filter_paths: BTreeSet<String> =
            expanded.iter().map(|s| s.info.full_path.clone()).collect();
        for pred in &value_predicates {
            let target_col = match pred {
                ValuePredicate::Cmp { col, .. } | ValuePredicate::IsNull { col, .. } => col,
            };
            let already_in_proj = expanded.iter().any(|s| {
                s.info.full_path == *target_col
                    || s.measurement == *target_col
                    || s.output_name == *target_col
            });
            if already_in_proj {
                continue;
            }
            for from_prefix in &stmt.from_paths {
                let full_pattern = concat_path_pattern(from_prefix, target_col);
                let Ok(pattern) = PartialPath::parse(&full_pattern) else {
                    continue;
                };
                if let Ok(matched) = schema.show_timeseries(&pattern, false, None) {
                    for info in matched {
                        if !proj_or_filter_paths.insert(info.full_path.clone()) {
                            continue;
                        }
                        if let Ok(p) = PartialPath::parse(&info.full_path) {
                            let device_path =
                                p.device_path().map(|d| d.to_string()).unwrap_or_default();
                            let measurement = p.measurement().to_string();
                            let output_name = if stmt.align_by_device {
                                measurement.clone()
                            } else {
                                info.full_path.clone()
                            };
                            filter_series.push(ExpandedSeries {
                                info,
                                device_path,
                                measurement,
                                agg: None,
                                output_name,
                            });
                        }
                    }
                }
            }
        }
    }

    let (order_time_desc, order_device_desc) = parse_order_by(stmt.order_by.as_deref());

    Ok(TreeQueryPlan {
        align_by_device: stmt.align_by_device,
        series: expanded,
        filter_series,
        time_filter,
        value_predicates,
        having_clause: stmt.having.clone(),
        order_time_desc,
        order_device_desc,
        limit: stmt.limit.map(|l| l.max(0) as usize),
        offset: stmt.offset.unwrap_or(0).max(0) as usize,
    })
}

/// Parses, plans, and executes a tree-model `SELECT` SQL statement.
pub fn execute_tree_query_sql(
    sql: &str,
    schema: &SchemaRegion,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let stmt = parse_tree_sql(sql)?;
    let TreeStatement::Select(sel) = stmt else {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "expected SELECT statement for tree query execution",
        ));
    };
    let plan = plan_tree_select(&sel, schema)?;
    execute_tree_plan(&plan, source)
}

/// Executes a planned [`TreeQueryPlan`] against `source`.
pub fn execute_tree_plan(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let has_agg = plan.series.iter().any(|s| s.agg.is_some());
    if plan.align_by_device {
        if has_agg {
            execute_align_by_device_agg(plan, source)
        } else {
            execute_align_by_device_raw(plan, source)
        }
    } else if has_agg {
        execute_align_by_time_agg(plan, source)
    } else {
        execute_align_by_time_raw(plan, source)
    }
}

fn scan_series_directional(
    s: &ExpandedSeries,
    time_filter: Option<&Filter>,
    limit: Option<usize>,
    descending: bool,
    source: &dyn TreeDataSource,
) -> Result<Vec<(i64, TsValue)>> {
    let Some(region) = source.get_region(&s.info.database)? else {
        return Ok(Vec::new());
    };
    let dev_id = DeviceID::from_path_str(&s.device_path)?;
    // Capture MVCC snapshot under lock in microseconds, then drop the region mutex immediately
    // so all TsFile disk I/O and decompression execute completely off-lock.
    let snap = {
        region
            .lock()
            .snapshot_series(&dev_id, &s.measurement, time_filter)
    };
    if descending {
        snap.scan_desc(time_filter, limit)
    } else {
        snap.scan_asc(time_filter, limit)
    }
}

fn aggregate_series_pushdown(
    s: &ExpandedSeries,
    agg: &AggFunc,
    time_filter: Option<&Filter>,
    source: &dyn TreeDataSource,
) -> Result<Option<TsValue>> {
    let Some(region) = source.get_region(&s.info.database)? else {
        return Ok(if *agg == AggFunc::Count {
            Some(TsValue::Int64(0))
        } else {
            None
        });
    };
    let dev_id = DeviceID::from_path_str(&s.device_path)?;
    let snap = {
        region
            .lock()
            .snapshot_series(&dev_id, &s.measurement, time_filter)
    };
    Ok(snap
        .aggregate(s.info.data_type, agg.to_storage_op(), time_filter)?
        .value)
}

/// Scans all projected series in `plan` after applying both `time_filter` and `value_predicates`
/// (including any unprojected columns in `plan.filter_series`). Returns one `(ts, val)` vector
/// per projected series in `plan.series` order.
pub(crate) fn scan_filtered_series_map(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
) -> Result<Vec<Vec<(i64, TsValue)>>> {
    let num_proj = plan.series.len();
    if plan.value_predicates.is_empty() {
        let mut out = Vec::with_capacity(num_proj);
        for s in &plan.series {
            out.push(scan_series_directional(
                s,
                plan.time_filter.as_ref(),
                None,
                false,
                source,
            )?);
        }
        return Ok(out);
    }

    let all_series: Vec<&ExpandedSeries> = plan
        .series
        .iter()
        .chain(plan.filter_series.iter())
        .collect();
    let total_cols = all_series.len();
    let mut timeline: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
    for (col_idx, s) in all_series.iter().enumerate() {
        let pts = scan_series_directional(s, plan.time_filter.as_ref(), None, false, source)?;
        for (ts, val) in pts {
            let row = timeline.entry(ts).or_insert_with(|| vec![None; total_cols]);
            row[col_idx] = Some(val);
        }
    }

    let mut per_series: Vec<Vec<(i64, TsValue)>> = vec![Vec::new(); num_proj];
    for (ts, vals) in timeline {
        if !eval_value_predicates_refs(&plan.value_predicates, &all_series, &vals) {
            continue;
        }
        for (idx, v_opt) in vals.into_iter().take(num_proj).enumerate() {
            if let Some(v) = v_opt {
                per_series[idx].push((ts, v));
            }
        }
    }
    Ok(per_series)
}

fn execute_align_by_time_raw(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let mut col_defs = vec![("Time".to_string(), TSDataType::Timestamp)];
    for s in &plan.series {
        col_defs.push((s.output_name.clone(), s.info.data_type));
    }

    // Push `offset + limit` down to storage-level SeriesScan for both ASC and ORDER BY TIME DESC
    // whenever there are no residual cross-column value predicates.
    let pushdown_limit = if plan.value_predicates.is_empty() {
        plan.limit.map(|lim| plan.offset.saturating_add(lim))
    } else {
        None
    };

    // Outer-join projected series + unprojected filter series by timestamp.
    let all_series: Vec<&ExpandedSeries> = plan
        .series
        .iter()
        .chain(plan.filter_series.iter())
        .collect();
    let num_proj = plan.series.len();
    let total_cols = all_series.len();
    let mut timeline: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
    for (col_idx, s) in all_series.iter().enumerate() {
        let pts = scan_series_directional(
            s,
            plan.time_filter.as_ref(),
            pushdown_limit,
            plan.order_time_desc,
            source,
        )?;
        for (ts, val) in pts {
            let row = timeline.entry(ts).or_insert_with(|| vec![None; total_cols]);
            row[col_idx] = Some(val);
        }
    }

    let mut rows: Vec<Vec<Option<TsValue>>> = Vec::with_capacity(timeline.len());
    if plan.order_time_desc {
        for (ts, vals) in timeline.into_iter().rev() {
            if !eval_value_predicates_refs(&plan.value_predicates, &all_series, &vals) {
                continue;
            }
            let proj_vals = &vals[..num_proj];
            if !plan.filter_series.is_empty() && proj_vals.iter().all(Option::is_none) {
                continue;
            }
            let mut full_row = Vec::with_capacity(num_proj + 1);
            full_row.push(Some(TsValue::Timestamp(ts)));
            full_row.extend(vals.into_iter().take(num_proj));
            rows.push(full_row);
        }
    } else {
        for (ts, vals) in timeline {
            if !eval_value_predicates_refs(&plan.value_predicates, &all_series, &vals) {
                continue;
            }
            let proj_vals = &vals[..num_proj];
            if !plan.filter_series.is_empty() && proj_vals.iter().all(Option::is_none) {
                continue;
            }
            let mut full_row = Vec::with_capacity(num_proj + 1);
            full_row.push(Some(TsValue::Timestamp(ts)));
            full_row.extend(vals.into_iter().take(num_proj));
            rows.push(full_row);
        }
    }

    apply_limit_offset(&mut rows, plan.offset, plan.limit);
    Ok(rows_to_result_set(col_defs, rows))
}

fn execute_align_by_time_agg(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let mut col_defs = Vec::with_capacity(plan.series.len());
    let mut agg_row = Vec::with_capacity(plan.series.len());

    if plan.value_predicates.is_empty() {
        for s in &plan.series {
            let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
            col_defs.push((s.output_name.clone(), agg.result_type(s.info.data_type)));
            agg_row.push(aggregate_series_pushdown(
                s,
                agg,
                plan.time_filter.as_ref(),
                source,
            )?);
        }
    } else {
        let filtered = scan_filtered_series_map(plan, source)?;
        for (idx, s) in plan.series.iter().enumerate() {
            let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
            col_defs.push((s.output_name.clone(), agg.result_type(s.info.data_type)));
            agg_row.push(compute_agg(agg, &filtered[idx]));
        }
    }

    let rows = if col_defs.is_empty() {
        Vec::new()
    } else {
        vec![agg_row]
    };
    let mut rs = rows_to_result_set(col_defs, rows);
    if let Some(ref having) = plan.having_clause {
        apply_having_filter(&mut rs, having)?;
    }
    Ok(rs)
}

fn execute_align_by_device_raw(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    // Group projected and filter series by device path (sorted deterministically).
    let mut by_device: BTreeMap<String, Vec<&ExpandedSeries>> = BTreeMap::new();
    let mut filter_by_device: BTreeMap<String, Vec<&ExpandedSeries>> = BTreeMap::new();
    let mut meas_order: Vec<(String, TSDataType)> = Vec::new();
    let mut meas_index: BTreeMap<String, usize> = BTreeMap::new();

    for s in &plan.series {
        by_device.entry(s.device_path.clone()).or_default().push(s);
        if !meas_index.contains_key(&s.output_name) {
            meas_index.insert(s.output_name.clone(), meas_order.len());
            meas_order.push((s.output_name.clone(), s.info.data_type));
        }
    }
    let num_proj_meas = meas_order.len();
    let mut all_meas_index = meas_index.clone();
    for s in &plan.filter_series {
        filter_by_device
            .entry(s.device_path.clone())
            .or_default()
            .push(s);
        if !all_meas_index.contains_key(&s.measurement) {
            let next_idx = all_meas_index.len();
            all_meas_index.insert(s.measurement.clone(), next_idx);
        }
    }
    let total_meas = all_meas_index.len();

    let mut col_defs = vec![
        ("Time".to_string(), TSDataType::Timestamp),
        ("Device".to_string(), TSDataType::Text),
    ];
    col_defs.extend(meas_order.iter().cloned());

    let mut device_keys: Vec<String> = by_device.keys().cloned().collect();
    if plan.order_device_desc {
        device_keys.reverse();
    }

    let target_total = if plan.value_predicates.is_empty() {
        plan.limit.map(|lim| plan.offset.saturating_add(lim))
    } else {
        None
    };

    let mut rows = Vec::new();
    for dev in device_keys {
        if target_total.is_some_and(|tot| rows.len() >= tot) {
            break;
        }
        let dev_limit = target_total.map(|tot| tot.saturating_sub(rows.len()));
        let dev_series = &by_device[&dev];
        let mut dev_timeline: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
        for s in dev_series {
            let col_idx = all_meas_index[&s.output_name];
            let pts = scan_series_directional(
                s,
                plan.time_filter.as_ref(),
                dev_limit,
                plan.order_time_desc,
                source,
            )?;
            for (ts, val) in pts {
                let row = dev_timeline
                    .entry(ts)
                    .or_insert_with(|| vec![None; total_meas]);
                row[col_idx] = Some(val);
            }
        }
        if let Some(f_series) = filter_by_device.get(&dev) {
            for s in f_series {
                let col_idx = all_meas_index[&s.measurement];
                let pts = scan_series_directional(
                    s,
                    plan.time_filter.as_ref(),
                    None,
                    plan.order_time_desc,
                    source,
                )?;
                for (ts, val) in pts {
                    let row = dev_timeline
                        .entry(ts)
                        .or_insert_with(|| vec![None; total_meas]);
                    row[col_idx] = Some(val);
                }
            }
        }
        let mut dev_rows = Vec::with_capacity(dev_timeline.len());
        if plan.order_time_desc {
            for (ts, vals) in dev_timeline.into_iter().rev() {
                if !eval_value_predicates_by_name(&plan.value_predicates, &all_meas_index, &vals) {
                    continue;
                }
                if !plan.filter_series.is_empty()
                    && vals[..num_proj_meas].iter().all(Option::is_none)
                {
                    continue;
                }
                let mut full_row = Vec::with_capacity(num_proj_meas + 2);
                full_row.push(Some(TsValue::Timestamp(ts)));
                full_row.push(Some(TsValue::Text(Binary::from_str_utf8(&dev))));
                full_row.extend(vals.into_iter().take(num_proj_meas));
                dev_rows.push(full_row);
            }
        } else {
            for (ts, vals) in dev_timeline {
                if !eval_value_predicates_by_name(&plan.value_predicates, &all_meas_index, &vals) {
                    continue;
                }
                if !plan.filter_series.is_empty()
                    && vals[..num_proj_meas].iter().all(Option::is_none)
                {
                    continue;
                }
                let mut full_row = Vec::with_capacity(num_proj_meas + 2);
                full_row.push(Some(TsValue::Timestamp(ts)));
                full_row.push(Some(TsValue::Text(Binary::from_str_utf8(&dev))));
                full_row.extend(vals.into_iter().take(num_proj_meas));
                dev_rows.push(full_row);
            }
        }
        rows.extend(dev_rows);
    }

    apply_limit_offset(&mut rows, plan.offset, plan.limit);
    Ok(rows_to_result_set(col_defs, rows))
}

fn execute_align_by_device_agg(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let mut by_device: BTreeMap<String, Vec<&ExpandedSeries>> = BTreeMap::new();
    let mut filter_by_device: BTreeMap<String, Vec<&ExpandedSeries>> = BTreeMap::new();
    let mut col_order: Vec<(String, TSDataType)> = Vec::new();
    let mut col_index: BTreeMap<String, usize> = BTreeMap::new();

    for s in &plan.series {
        by_device.entry(s.device_path.clone()).or_default().push(s);
        let dt = s
            .agg
            .as_ref()
            .map(|a| a.result_type(s.info.data_type))
            .unwrap_or(s.info.data_type);
        if !col_index.contains_key(&s.output_name) {
            col_index.insert(s.output_name.clone(), col_order.len());
            col_order.push((s.output_name.clone(), dt));
        }
    }
    for s in &plan.filter_series {
        filter_by_device
            .entry(s.device_path.clone())
            .or_default()
            .push(s);
    }

    let mut col_defs = vec![("Device".to_string(), TSDataType::Text)];
    col_defs.extend(col_order.iter().cloned());

    let mut device_keys: Vec<String> = by_device.keys().cloned().collect();
    if plan.order_device_desc {
        device_keys.reverse();
    }
    let target_devices = if plan.having_clause.is_none() {
        plan.limit.map(|lim| plan.offset.saturating_add(lim))
    } else {
        None
    };

    let mut rows = Vec::new();
    for dev in device_keys {
        if target_devices.is_some_and(|tot| rows.len() >= tot) {
            break;
        }
        let dev_series = &by_device[&dev];
        let mut vals = vec![None; col_order.len()];
        if plan.value_predicates.is_empty() {
            for s in dev_series {
                let idx = col_index[&s.output_name];
                let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
                vals[idx] = aggregate_series_pushdown(s, agg, plan.time_filter.as_ref(), source)?;
            }
        } else {
            // Align all measurements of this device (projected + filter_series) by timestamp,
            // filter timestamps by `value_predicates`, and aggregate surviving points.
            let mut meas_idx_map: BTreeMap<String, usize> = BTreeMap::new();
            let mut scan_list: Vec<&ExpandedSeries> = Vec::new();
            for s in dev_series {
                if !meas_idx_map.contains_key(&s.measurement) {
                    meas_idx_map.insert(s.measurement.clone(), scan_list.len());
                    scan_list.push(s);
                }
            }
            if let Some(fs) = filter_by_device.get(&dev) {
                for s in fs {
                    if !meas_idx_map.contains_key(&s.measurement) {
                        meas_idx_map.insert(s.measurement.clone(), scan_list.len());
                        scan_list.push(s);
                    }
                }
            }
            let num_m = scan_list.len();
            let mut dev_tl: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
            for (m_idx, s) in scan_list.iter().enumerate() {
                let pts =
                    scan_series_directional(s, plan.time_filter.as_ref(), None, false, source)?;
                for (ts, v) in pts {
                    let entry = dev_tl.entry(ts).or_insert_with(|| vec![None; num_m]);
                    entry[m_idx] = Some(v);
                }
            }
            let mut filtered_pts: Vec<Vec<(i64, TsValue)>> = vec![Vec::new(); num_m];
            for (ts, mvals) in dev_tl {
                if !eval_value_predicates_by_name(&plan.value_predicates, &meas_idx_map, &mvals) {
                    continue;
                }
                for (m_idx, v_opt) in mvals.into_iter().enumerate() {
                    if let Some(v) = v_opt {
                        filtered_pts[m_idx].push((ts, v));
                    }
                }
            }
            for s in dev_series {
                let idx = col_index[&s.output_name];
                let m_idx = meas_idx_map[&s.measurement];
                let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
                vals[idx] = compute_agg(agg, &filtered_pts[m_idx]);
            }
        }
        let mut row = Vec::with_capacity(col_order.len() + 1);
        row.push(Some(TsValue::Text(Binary::from_str_utf8(&dev))));
        row.extend(vals);
        rows.push(row);
    }

    let mut rs = rows_to_result_set(col_defs, rows);
    if let Some(ref having) = plan.having_clause {
        apply_having_filter(&mut rs, having)?;
    }
    apply_limit_offset_rs(&mut rs, plan.offset, plan.limit);
    Ok(rs)
}

/// Converts row-oriented values into a columnar [`QueryResultSet`].
pub fn rows_to_result_set(
    col_defs: Vec<(String, TSDataType)>,
    rows: Vec<Vec<Option<TsValue>>>,
) -> QueryResultSet {
    let row_count = rows.len();
    let mut columns: Vec<QueryResultColumn> = col_defs
        .into_iter()
        .map(|(name, data_type)| QueryResultColumn {
            name,
            data_type,
            values: Vec::with_capacity(row_count),
        })
        .collect();
    for row in rows {
        for (c, val) in row.into_iter().enumerate() {
            if let Some(col) = columns.get_mut(c) {
                col.values.push(val);
            }
        }
    }
    QueryResultSet { columns, row_count }
}

/// Computes a tree-model aggregation over a `(timestamp, value)` slice.
pub fn compute_agg(agg: &AggFunc, pts: &[(i64, TsValue)]) -> Option<TsValue> {
    match agg {
        AggFunc::Count => Some(TsValue::Int64(pts.len() as i64)),
        AggFunc::Sum => {
            if pts.is_empty() {
                return None;
            }
            let sum: f64 = pts.iter().filter_map(|(_, v)| ts_value_to_f64(v)).sum();
            Some(TsValue::Double(sum))
        }
        AggFunc::Avg => {
            let nums: Vec<f64> = pts.iter().filter_map(|(_, v)| ts_value_to_f64(v)).collect();
            if nums.is_empty() {
                None
            } else {
                Some(TsValue::Double(
                    nums.iter().sum::<f64>() / nums.len() as f64,
                ))
            }
        }
        AggFunc::MinValue => pts
            .iter()
            .min_by(|a, b| cmp_ts_values(&a.1, &b.1))
            .map(|(_, v)| v.clone()),
        AggFunc::MaxValue => pts
            .iter()
            .max_by(|a, b| cmp_ts_values(&a.1, &b.1))
            .map(|(_, v)| v.clone()),
        AggFunc::FirstValue => pts.iter().min_by_key(|(t, _)| *t).map(|(_, v)| v.clone()),
        AggFunc::LastValue => pts.iter().max_by_key(|(t, _)| *t).map(|(_, v)| v.clone()),
        AggFunc::MinTime => pts.iter().map(|(t, _)| *t).min().map(TsValue::Int64),
        AggFunc::MaxTime => pts.iter().map(|(t, _)| *t).max().map(TsValue::Int64),
    }
}

pub fn ts_value_to_f64(v: &TsValue) -> Option<f64> {
    match v {
        TsValue::Int32(i) | TsValue::Date(i) => Some(*i as f64),
        TsValue::Int64(i) | TsValue::Timestamp(i) => Some(*i as f64),
        TsValue::Float(f) => Some(*f as f64),
        TsValue::Double(d) => Some(*d),
        _ => None,
    }
}

fn cmp_ts_values(a: &TsValue, b: &TsValue) -> std::cmp::Ordering {
    match (ts_value_to_f64(a), ts_value_to_f64(b)) {
        (Some(x), Some(y)) => x.total_cmp(&y),
        _ => format!("{a:?}").cmp(&format!("{b:?}")),
    }
}

fn apply_limit_offset<T>(rows: &mut Vec<T>, offset: usize, limit: Option<usize>) {
    if offset > 0 {
        if offset >= rows.len() {
            rows.clear();
            return;
        }
        rows.drain(0..offset);
    }
    if let Some(lim) = limit {
        rows.truncate(lim);
    }
}

fn parse_agg_expr(expr: &str) -> (Option<AggFunc>, String) {
    let trimmed = expr.trim();
    if let Some(open) = trimmed.find('(') {
        if trimmed.ends_with(')') {
            let fn_name = trimmed[..open].trim();
            if let Some(agg) = AggFunc::parse(fn_name) {
                let inner = trimmed[open + 1..trimmed.len() - 1].trim();
                // Clean spaces around dots produced by token re-joining (`root . sg . s1` -> `root.sg.s1`).
                return (Some(agg), compact_path_spaces(inner));
            }
        }
    }
    (None, compact_path_spaces(trimmed))
}

fn compact_path_spaces(s: &str) -> String {
    s.replace(" . ", ".")
        .replace(" .", ".")
        .replace(". ", ".")
        .trim()
        .to_string()
}

fn concat_path_pattern(from_prefix: &str, select_path: &str) -> String {
    let prefix = compact_path_spaces(from_prefix);
    let suffix = compact_path_spaces(select_path);
    if suffix.starts_with("root.") || suffix == "root" {
        suffix
    } else if prefix.ends_with('.') {
        format!("{prefix}{suffix}")
    } else {
        format!("{prefix}.{suffix}")
    }
}

fn parse_order_by(order_by: Option<&str>) -> (bool, bool) {
    let Some(clause) = order_by else {
        return (false, false);
    };
    let upper = clause.to_ascii_uppercase();
    let mut time_desc = false;
    let mut dev_desc = false;
    for part in upper.split(',') {
        let tokens: Vec<&str> = part.split_whitespace().collect();
        if tokens.is_empty() {
            continue;
        }
        let is_desc = tokens.contains(&"DESC");
        if tokens[0] == "TIME" {
            time_desc = is_desc;
        } else if tokens[0] == "DEVICE" {
            dev_desc = is_desc;
        }
    }
    (time_desc, dev_desc)
}

pub(crate) fn apply_limit_offset_rs(rs: &mut QueryResultSet, offset: usize, limit: Option<usize>) {
    if offset > 0 {
        if offset >= rs.row_count {
            for c in &mut rs.columns {
                c.values.clear();
            }
            rs.row_count = 0;
            return;
        }
        for c in &mut rs.columns {
            c.values.drain(0..offset);
        }
        rs.row_count -= offset;
    }
    if let Some(lim) = limit {
        if lim < rs.row_count {
            for c in &mut rs.columns {
                c.values.truncate(lim);
            }
            rs.row_count = lim;
        }
    }
}

/// Evaluates a conjunctive Tree `HAVING` clause against an aggregated [`QueryResultSet`].
/// Rejects unsupported constructs (such as `OR` or unknown syntax) explicitly rather than ignoring.
pub(crate) fn apply_having_filter(rs: &mut QueryResultSet, having_clause: &str) -> Result<()> {
    let trimmed = having_clause.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    let preds = parse_predicate_conjunction(trimmed, false)?;
    if preds.is_empty() {
        return Ok(());
    }
    let mut keep = vec![true; rs.row_count];
    for pred in &preds {
        let raw_col = match pred {
            ValuePredicate::Cmp { col, .. } | ValuePredicate::IsNull { col, .. } => col,
        };
        let norm_target = normalize_having_ident(raw_col);
        let col_idx = rs
            .columns
            .iter()
            .position(|c| {
                let nc = normalize_having_ident(&c.name);
                nc == norm_target || nc.eq_ignore_ascii_case(&norm_target)
            })
            .or_else(|| {
                // Also allow matching short form `count(s1)` against `count(root.db.d1.s1)`
                rs.columns.iter().position(|c| {
                    let nc = normalize_having_ident(&c.name).to_ascii_lowercase();
                    let nt = norm_target.to_ascii_lowercase();
                    if let (Some((f1, inner1)), Some((f2, inner2))) =
                        (split_fn_call(&nc), split_fn_call(&nt))
                    {
                        f1 == f2 && (inner1 == inner2 || inner1.ends_with(&format!(".{inner2}")))
                    } else {
                        false
                    }
                })
            })
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    format!(
                        "HAVING references unknown column or aggregate expression: '{raw_col}'"
                    ),
                )
            })?;
        for (r, k) in keep.iter_mut().enumerate() {
            if *k && !eval_single_pred(pred, rs.columns[col_idx].values[r].as_ref()) {
                *k = false;
            }
        }
    }
    let new_count = keep.iter().filter(|&&k| k).count();
    for col in &mut rs.columns {
        let mut next = Vec::with_capacity(new_count);
        for (r, v) in col.values.drain(..).enumerate() {
            if keep[r] {
                next.push(v);
            }
        }
        col.values = next;
    }
    rs.row_count = new_count;
    Ok(())
}

fn normalize_having_ident(s: &str) -> String {
    compact_path_spaces(s)
        .replace(" ( ", "(")
        .replace("( ", "(")
        .replace(" (", "(")
        .replace(" )", ")")
}

fn split_fn_call(s: &str) -> Option<(&str, &str)> {
    let open = s.find('(')?;
    if !s.ends_with(')') {
        return None;
    }
    Some((s[..open].trim(), s[open + 1..s.len() - 1].trim()))
}

/// Splits a conjunctive `WHERE` clause into a pushed-down TsFile time `Filter`
/// and residual value predicates. Explicitly errors on unsupported syntax (`OR`, `IN`,
/// `BETWEEN`, `LIKE`, `=~`, malformed expressions) instead of silently dropping them.
fn split_where_clause(where_clause: &str) -> Result<(Option<Filter>, Vec<ValuePredicate>)> {
    let mut time_filters: Vec<Filter> = Vec::new();
    let mut value_preds: Vec<ValuePredicate> = Vec::new();

    for raw_part in split_and_clauses_checked(where_clause)? {
        let part = strip_outer_parens(raw_part.trim());
        if part.is_empty() {
            continue;
        }
        reject_unsupported_where_tokens(part)?;
        let upper = part.to_ascii_uppercase();
        if let Some(idx) = upper.find(" IS NOT NULL") {
            let col = compact_path_spaces(&part[..idx]);
            value_preds.push(ValuePredicate::IsNull { col, negated: true });
            continue;
        }
        if let Some(idx) = upper.find(" IS NULL") {
            let col = compact_path_spaces(&part[..idx]);
            value_preds.push(ValuePredicate::IsNull {
                col,
                negated: false,
            });
            continue;
        }

        if let Some((lhs, op, rhs)) = parse_binary_cmp(part) {
            let col = compact_path_spaces(&lhs);
            if col.eq_ignore_ascii_case("time") || col.eq_ignore_ascii_case("timestamp") {
                let ts = parse_tree_time_literal(&rhs)?;
                let f = match op {
                    CmpOp::Eq => Filter::time_eq(ts),
                    CmpOp::Neq => Filter::time_not_eq(ts),
                    CmpOp::Lt => Filter::time_lt(ts),
                    CmpOp::Le => Filter::time_lt_eq(ts),
                    CmpOp::Gt => Filter::time_gt(ts),
                    CmpOp::Ge => Filter::time_gt_eq(ts),
                };
                time_filters.push(f);
            } else {
                let val = parse_pred_value(&rhs);
                value_preds.push(ValuePredicate::Cmp { col, op, rhs: val });
            }
        } else {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported WHERE predicate in Tree SQL: '{part}'"),
            ));
        }
    }

    let combined_time = time_filters.into_iter().reduce(Filter::and);
    Ok((combined_time, value_preds))
}

fn parse_predicate_conjunction(clause: &str, allow_time: bool) -> Result<Vec<ValuePredicate>> {
    let mut preds = Vec::new();
    for raw_part in split_and_clauses_checked(clause)? {
        let part = strip_outer_parens(raw_part.trim());
        if part.is_empty() {
            continue;
        }
        reject_unsupported_where_tokens(part)?;
        let upper = part.to_ascii_uppercase();
        if let Some(idx) = upper.find(" IS NOT NULL") {
            let col = compact_path_spaces(&part[..idx]);
            preds.push(ValuePredicate::IsNull { col, negated: true });
            continue;
        }
        if let Some(idx) = upper.find(" IS NULL") {
            let col = compact_path_spaces(&part[..idx]);
            preds.push(ValuePredicate::IsNull {
                col,
                negated: false,
            });
            continue;
        }
        if let Some((lhs, op, rhs)) = parse_binary_cmp(part) {
            let col = compact_path_spaces(&lhs);
            if !allow_time
                && (col.eq_ignore_ascii_case("time") || col.eq_ignore_ascii_case("timestamp"))
            {
                return Err(IoTDBError::status(
                    TSStatusCode::SemanticError,
                    "HAVING clause cannot filter raw time directly",
                ));
            }
            let val = parse_pred_value(&rhs);
            preds.push(ValuePredicate::Cmp { col, op, rhs: val });
        } else {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported HAVING predicate in Tree SQL: '{part}'"),
            ));
        }
    }
    Ok(preds)
}

fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        let t = s.trim();
        if t.starts_with('(') && t.ends_with(')') {
            let mut depth = 0usize;
            let mut wraps_whole = true;
            for (i, ch) in t.char_indices() {
                match ch {
                    '(' => depth += 1,
                    ')' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 && i + ch.len_utf8() < t.len() {
                            wraps_whole = false;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            if wraps_whole {
                s = &t[1..t.len() - 1];
                continue;
            }
        }
        return t;
    }
}

fn split_and_clauses_checked(s: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut depth = 0usize;
    let chars: Vec<char> = s.chars().collect();
    let n = chars.len();
    let mut i = 0usize;
    while i < n {
        let ch = chars[i];
        if let Some(q) = quote {
            cur.push(ch);
            if ch == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            cur.push(ch);
            i += 1;
            continue;
        }
        if ch == '(' {
            depth += 1;
            cur.push(ch);
            i += 1;
            continue;
        }
        if ch == ')' {
            depth = depth.saturating_sub(1);
            cur.push(ch);
            i += 1;
            continue;
        }
        if depth == 0 {
            // Reject top-level OR / || explicitly instead of silently ignoring!
            if ch == '|' && i + 1 < n && chars[i + 1] == '|' {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    "disjunctive OR (`||`) predicates are not supported in Tree WHERE/HAVING",
                ));
            }
            if ch == '&' && i + 1 < n && chars[i + 1] == '&' {
                if !cur.trim().is_empty() {
                    out.push(cur.trim().to_string());
                    cur.clear();
                }
                i += 2;
                continue;
            }
            if ch.is_ascii_alphabetic() {
                let prev_ws = i == 0 || chars[i - 1].is_whitespace() || chars[i - 1] == ')';
                if prev_ws {
                    let mut j = i;
                    while j < n && (chars[j].is_ascii_alphanumeric() || chars[j] == '_') {
                        j += 1;
                    }
                    let word: String = chars[i..j].iter().collect();
                    let next_ws = j == n || chars[j].is_whitespace() || chars[j] == '(';
                    if next_ws && word.eq_ignore_ascii_case("AND") {
                        if !cur.trim().is_empty() {
                            out.push(cur.trim().to_string());
                            cur.clear();
                        }
                        i = j;
                        continue;
                    }
                    if next_ws && word.eq_ignore_ascii_case("OR") {
                        return Err(IoTDBError::status(
                            TSStatusCode::UnsupportedOperation,
                            "disjunctive OR predicates are not supported in Tree WHERE/HAVING",
                        ));
                    }
                }
            }
        }
        cur.push(ch);
        i += 1;
    }
    if !cur.trim().is_empty() {
        out.push(cur.trim().to_string());
    }
    Ok(out)
}

fn reject_unsupported_where_tokens(part: &str) -> Result<()> {
    let mut quote: Option<char> = None;
    let mut unquoted = String::with_capacity(part.len());
    for ch in part.chars() {
        if let Some(q) = quote {
            if ch == q {
                quote = None;
            }
            continue;
        }
        if ch == '\'' || ch == '"' {
            quote = Some(ch);
            unquoted.push(' ');
            continue;
        }
        unquoted.push(ch);
    }
    if unquoted.contains("=~") || unquoted.contains("||") {
        return Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported operator in Tree WHERE/HAVING: '{part}'"),
        ));
    }
    let words: Vec<String> = unquoted
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .filter(|w| !w.is_empty())
        .map(|w| w.to_ascii_uppercase())
        .collect();
    for kw in ["OR", "IN", "BETWEEN", "LIKE", "ILIKE", "REGEXP", "MATCH"] {
        if words.iter().any(|w| w == kw) {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported keyword `{kw}` in Tree WHERE/HAVING: '{part}'"),
            ));
        }
    }
    Ok(())
}

fn parse_tree_time_literal(raw: &str) -> Result<i64> {
    let trimmed = raw.trim();
    // Collapse accidental space after unary minus (`- 100` -> `-100`).
    let compact = if let Some(rest) = trimmed.strip_prefix('-') {
        format!("-{}", rest.trim())
    } else {
        trimmed.to_string()
    };
    if let Ok(ts) = compact.parse::<i64>() {
        return Ok(ts);
    }
    Err(IoTDBError::status(
        TSStatusCode::SemanticError,
        format!("invalid time literal in WHERE: '{raw}'"),
    ))
}

fn parse_binary_cmp(s: &str) -> Option<(String, CmpOp, String)> {
    // Search operators outside quotes.
    let bytes = s.as_bytes();
    for (sym, op) in [
        (">=", CmpOp::Ge),
        ("<=", CmpOp::Le),
        ("!=", CmpOp::Neq),
        ("<>", CmpOp::Neq),
        ("==", CmpOp::Eq),
        ("=", CmpOp::Eq),
        (">", CmpOp::Gt),
        ("<", CmpOp::Lt),
    ] {
        let sb = sym.as_bytes();
        let mut quote: Option<u8> = None;
        let mut i = 0usize;
        while i + sb.len() <= bytes.len() {
            let b = bytes[i];
            if let Some(q) = quote {
                if b == q {
                    quote = None;
                }
                i += 1;
                continue;
            }
            if b == b'\'' || b == b'"' {
                quote = Some(b);
                i += 1;
                continue;
            }
            if &bytes[i..i + sb.len()] == sb {
                let lhs = s[..i].trim().to_string();
                let rhs = s[i + sb.len()..].trim().to_string();
                if !lhs.is_empty() && !rhs.is_empty() {
                    return Some((lhs, op, rhs));
                }
            }
            i += 1;
        }
    }
    None
}

fn parse_pred_value(raw: &str) -> PredValue {
    let s = raw.trim();
    if s.len() >= 2
        && ((s.starts_with('\'') && s.ends_with('\'')) || (s.starts_with('"') && s.ends_with('"')))
    {
        return PredValue::Str(s[1..s.len() - 1].to_string());
    }
    // Collapse accidental space after unary minus (`- 5` -> `-5`).
    let compact = if let Some(rest) = s.strip_prefix('-') {
        format!("-{}", rest.trim())
    } else {
        s.to_string()
    };
    if compact.eq_ignore_ascii_case("true") {
        return PredValue::Bool(true);
    }
    if compact.eq_ignore_ascii_case("false") {
        return PredValue::Bool(false);
    }
    if let Ok(i) = compact.parse::<i64>() {
        return PredValue::Int(i);
    }
    if let Ok(f) = compact.parse::<f64>() {
        return PredValue::Float(f);
    }
    PredValue::Str(s.to_string())
}

fn eval_value_predicates_refs(
    preds: &[ValuePredicate],
    series: &[&ExpandedSeries],
    vals: &[Option<TsValue>],
) -> bool {
    for pred in preds {
        let target_col = match pred {
            ValuePredicate::Cmp { col, .. } | ValuePredicate::IsNull { col, .. } => col,
        };
        let idx = series.iter().position(|s| {
            s.info.full_path == *target_col
                || s.measurement == *target_col
                || s.output_name == *target_col
        });
        let val = idx.and_then(|i| vals[i].as_ref());
        if !eval_single_pred(pred, val) {
            return false;
        }
    }
    true
}

fn eval_value_predicates_by_name(
    preds: &[ValuePredicate],
    meas_index: &BTreeMap<String, usize>,
    vals: &[Option<TsValue>],
) -> bool {
    for pred in preds {
        let target_col = match pred {
            ValuePredicate::Cmp { col, .. } | ValuePredicate::IsNull { col, .. } => col,
        };
        let short = target_col.rsplit('.').next().unwrap_or(target_col);
        let val = meas_index
            .get(target_col)
            .or_else(|| meas_index.get(short))
            .and_then(|&i| vals[i].as_ref());
        if !eval_single_pred(pred, val) {
            return false;
        }
    }
    true
}

fn eval_single_pred(pred: &ValuePredicate, val: Option<&TsValue>) -> bool {
    match pred {
        ValuePredicate::IsNull { negated, .. } => {
            if *negated {
                val.is_some()
            } else {
                val.is_none()
            }
        }
        ValuePredicate::Cmp { op, rhs, .. } => {
            let Some(v) = val else { return false };
            match (v, rhs) {
                (TsValue::Boolean(b), PredValue::Bool(rb)) => match op {
                    CmpOp::Eq => b == rb,
                    CmpOp::Neq => b != rb,
                    _ => false,
                },
                (TsValue::Text(b) | TsValue::String(b), PredValue::Str(rs)) => {
                    let s = String::from_utf8_lossy(b.values());
                    match op {
                        CmpOp::Eq => s == *rs,
                        CmpOp::Neq => s != *rs,
                        CmpOp::Lt => s.as_ref() < rs.as_str(),
                        CmpOp::Le => s.as_ref() <= rs.as_str(),
                        CmpOp::Gt => s.as_ref() > rs.as_str(),
                        CmpOp::Ge => s.as_ref() >= rs.as_str(),
                    }
                }
                (num, PredValue::Int(ri)) => {
                    let Some(lv) = ts_value_to_f64(num) else {
                        return false;
                    };
                    cmp_f64(lv, *ri as f64, *op)
                }
                (num, PredValue::Float(rf)) => {
                    let Some(lv) = ts_value_to_f64(num) else {
                        return false;
                    };
                    cmp_f64(lv, *rf, *op)
                }
                _ => false,
            }
        }
    }
}

fn cmp_f64(l: f64, r: f64, op: CmpOp) -> bool {
    match op {
        CmpOp::Eq => (l - r).abs() <= f64::EPSILON,
        CmpOp::Neq => (l - r).abs() > f64::EPSILON,
        CmpOp::Lt => l < r,
        CmpOp::Le => l <= r,
        CmpOp::Gt => l > r,
        CmpOp::Ge => l >= r,
    }
}
