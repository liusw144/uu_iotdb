// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/window/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/process/fill/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/process/last/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/sink/IdentitySinkOperator.java

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_schema::{MeasurementSpec, SchemaRegion};
use iotdb_sql::{parse_tree_sql, TreeSelectStatement, TreeStatement};
use parking_lot::RwLock;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;
use tsfile::DeviceID;

use crate::engine::QueryResultSet;
use crate::functions::parse_iotdb_duration_ms;
use crate::signal::{fft, high_pass, low_pass, parse_signal_call, xcorr, SignalCall};

use super::planner::{
    apply_having_filter, apply_limit_offset_rs, compute_agg, execute_tree_plan, plan_tree_select,
    rows_to_result_set, scan_filtered_series_map, ts_value_to_f64, AggFunc, ExpandedSeries,
    TreeDataSource, TreeQueryPlan,
};

/// Maximum number of series retained in [`TreeLastCache`] before oldest entries are evicted
/// (prevents unbounded RAM growth under high-cardinality device workloads).
pub const MAX_TREE_LAST_CACHE_ENTRIES: usize = 100_000;

/// In-memory `LastCache` for tree-model `SELECT LAST` queries (`full_path -> (time, value, data_type)`),
/// with per-database enable/disable switches, bounded capacity, and invalidation versioning.
#[derive(Debug)]
pub struct TreeLastCache {
    entries: RwLock<BTreeMap<String, (i64, TsValue, TSDataType)>>,
    global_enabled: AtomicBool,
    disabled_prefixes: RwLock<BTreeSet<String>>,
    invalidation_version: AtomicU64,
}

impl Default for TreeLastCache {
    fn default() -> Self {
        Self::new()
    }
}

impl TreeLastCache {
    pub fn new() -> Self {
        Self {
            entries: RwLock::new(BTreeMap::new()),
            global_enabled: AtomicBool::new(true),
            disabled_prefixes: RwLock::new(BTreeSet::new()),
            invalidation_version: AtomicU64::new(0),
        }
    }

    pub fn set_global_enabled(&self, enabled: bool) {
        self.global_enabled.store(enabled, Ordering::Relaxed);
        if !enabled {
            self.entries.write().clear();
            self.invalidation_version.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn is_global_enabled(&self) -> bool {
        self.global_enabled.load(Ordering::Relaxed)
    }

    /// Enables or disables Last Cache for a database/path prefix (e.g. `root.sg1`).
    /// Disabling immediately purges all cached entries under that prefix.
    pub fn set_database_enabled(&self, database: &str, enabled: bool) {
        let prefix = database.trim_end_matches('.').to_string();
        if enabled {
            self.disabled_prefixes.write().remove(&prefix);
        } else {
            self.disabled_prefixes.write().insert(prefix.clone());
            self.invalidate_prefix(&prefix);
        }
    }

    pub fn is_enabled_for_path(&self, full_path: &str) -> bool {
        if !self.global_enabled.load(Ordering::Relaxed) {
            return false;
        }
        let guard = self.disabled_prefixes.read();
        !guard.iter().any(|p| {
            full_path == p
                || (full_path.starts_with(p) && full_path.as_bytes().get(p.len()) == Some(&b'.'))
        })
    }

    pub fn invalidation_version(&self) -> u64 {
        self.invalidation_version.load(Ordering::Relaxed)
    }

    /// Updates the cached last point if enabled for `full_path` and `time >= existing_time`.
    pub fn update(&self, full_path: impl Into<String>, time: i64, value: TsValue, dt: TSDataType) {
        let key = full_path.into();
        if !self.is_enabled_for_path(&key) {
            return;
        }
        let mut guard = self.entries.write();
        match guard.get(&key) {
            Some((existing_t, _, _)) if *existing_t > time => {}
            _ => {
                if !guard.contains_key(&key) && guard.len() >= MAX_TREE_LAST_CACHE_ENTRIES {
                    // Evict oldest ~10% of entries by timestamp to keep memory strictly bounded.
                    let drop_n = (MAX_TREE_LAST_CACHE_ENTRIES / 10).max(1);
                    let mut by_time: Vec<(i64, String)> =
                        guard.iter().map(|(k, (t, _, _))| (*t, k.clone())).collect();
                    by_time.sort_by_key(|(t, _)| *t);
                    for (_, victim) in by_time.into_iter().take(drop_n) {
                        guard.remove(&victim);
                    }
                }
                guard.insert(key, (time, value, dt));
            }
        }
    }

    /// Upstream `b8f49d4`: Updates the cache from a query result ONLY when all target regions
    /// participated (`is_complete_region_result == true`), preventing partial-region results from
    /// poisoning the authoritative LAST cache.
    pub fn update_if_complete(
        &self,
        full_path: impl Into<String>,
        time: i64,
        value: TsValue,
        dt: TSDataType,
        is_complete_region_result: bool,
    ) -> bool {
        if !is_complete_region_result {
            return false;
        }
        let key = full_path.into();
        if !self.is_enabled_for_path(&key) {
            return false;
        }
        self.update(key, time, value, dt);
        true
    }

    pub fn get(&self, full_path: &str) -> Option<(i64, TsValue, TSDataType)> {
        if !self.is_enabled_for_path(full_path) {
            return None;
        }
        self.entries.read().get(full_path).cloned()
    }

    pub fn invalidate(&self, full_path: &str) {
        self.entries.write().remove(full_path);
        self.invalidation_version.fetch_add(1, Ordering::Relaxed);
    }

    /// Invalidates every cached entry under `prefix` (e.g. `root.db1` or `root.db1.d1`).
    pub fn invalidate_prefix(&self, prefix: &str) {
        let p = prefix.trim_end_matches('.');
        self.entries.write().retain(|k, _| {
            !(k == p || (k.starts_with(p) && k.as_bytes().get(p.len()) == Some(&b'.')))
        });
        self.invalidation_version.fetch_add(1, Ordering::Relaxed);
    }

    pub fn len(&self) -> usize {
        self.entries.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.read().is_empty()
    }
}

/// Tree-model `FILL` mode (`FILL(PREVIOUS | LINEAR | <constant>)`).
#[derive(Debug, Clone)]
pub enum TreeFillMode {
    Previous,
    Linear,
    Constant(String),
}

/// Executes a full-featured tree-model `SELECT` statement including:
/// - `SELECT LAST ...` (with optional `TreeLastCache`)
/// - `GROUP BY ([start, end), interval [, step])`
/// - `GROUP BY LEVEL = k`
/// - `GROUP BY TAGS(k1, ...)`
/// - Event windows: `GROUP BY VARIATION(...)`, `CONDITION(...)`, `SESSION(...)`, `COUNT(...)`
/// - `FILL(PREVIOUS | LINEAR | value)`
/// - `SELECT ... INTO <target_device>(<cols>)` write-back
pub fn execute_tree_advanced_query_sql(
    sql: &str,
    schema: &SchemaRegion,
    source: &dyn TreeDataSource,
    last_cache: Option<&TreeLastCache>,
) -> Result<QueryResultSet> {
    let stmt = parse_tree_sql(sql)?;
    let TreeStatement::Select(sel) = stmt else {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "expected SELECT statement",
        ));
    };

    if let Some(sig_result) = try_execute_tree_signal_query(&sel, schema, source)? {
        let mut result = sig_result;
        if let Some(ref fill_clause) = sel.fill {
            let mode = parse_tree_fill(fill_clause)?;
            apply_tree_fill(&mut result, &mode);
        }
        if let Some(ref into_clause) = sel.into_clause {
            execute_select_into(into_clause, &result, schema, source)?;
        }
        return Ok(result);
    }

    let plan = plan_tree_select(&sel, schema)?;

    let mut result = if sel.is_last {
        execute_last_query(&plan, source, last_cache)?
    } else if let Some(ref gb) = sel.group_by {
        execute_group_by(&sel, &plan, gb, source)?
    } else {
        execute_tree_plan(&plan, source)?
    };

    if let Some(ref fill_clause) = sel.fill {
        let mode = parse_tree_fill(fill_clause)?;
        apply_tree_fill(&mut result, &mode);
    }

    if let Some(ref into_clause) = sel.into_clause {
        execute_select_into(into_clause, &result, schema, source)?;
    }

    Ok(result)
}

/// Evaluates Tree SQL queries invoking 2.0.12 signal-processing UDFs (`FFT`, `HighPass`,
/// `LowPass`, `XCorr`) when at least one `SELECT` item is a recognized [`SignalCall`].
fn try_execute_tree_signal_query(
    sel: &TreeSelectStatement,
    schema: &SchemaRegion,
    source: &dyn TreeDataSource,
) -> Result<Option<QueryResultSet>> {
    let mut parsed_calls: Vec<(SignalCall, String)> = Vec::new();
    for item in &sel.select_items {
        if let Some(call) = parse_signal_call(&item.expr)? {
            let label = item.alias.clone().unwrap_or_else(|| item.expr.clone());
            parsed_calls.push((call, label));
        }
    }
    if parsed_calls.is_empty() {
        return Ok(None);
    }

    let load_series_pts = |series_expr: &str| -> Result<Vec<(i64, f64)>> {
        let mut sub_sel = sel.clone();
        sub_sel.select_items = vec![iotdb_sql::TreeSelectItem {
            expr: series_expr.to_string(),
            alias: None,
        }];
        sub_sel.group_by = None;
        sub_sel.limit = None;
        sub_sel.offset = None;
        let sub_plan = plan_tree_select(&sub_sel, schema)?;
        let Some(first_series) = sub_plan.series.first() else {
            return Ok(Vec::new());
        };
        let raw_pts = scan_series(first_series, sub_plan.time_filter.as_ref(), source)?;
        let mut out = Vec::with_capacity(raw_pts.len());
        for (t, v) in raw_pts {
            if let Some(f) = ts_value_to_f64(&v) {
                out.push((t, f));
            }
        }
        Ok(out)
    };

    let mut col_defs: Vec<(String, TSDataType)> = vec![("Time".to_string(), TSDataType::Timestamp)];
    let mut merged: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
    let num_cols = parsed_calls.len();

    for (col_idx, (call, label)) in parsed_calls.into_iter().enumerate() {
        col_defs.push((label, TSDataType::Double));
        let out_pts: Vec<(i64, f64)> = match call {
            SignalCall::Fft {
                series,
                mode,
                compress,
            } => {
                let pts = load_series_pts(&series)?;
                let vals: Vec<f64> = pts.into_iter().map(|(_, v)| v).collect();
                fft(&vals, mode, compress)?
            }
            SignalCall::HighPass { series, wpass } => {
                let pts = load_series_pts(&series)?;
                high_pass(&pts, wpass)?
            }
            SignalCall::LowPass { series, wpass } => {
                let pts = load_series_pts(&series)?;
                low_pass(&pts, wpass)?
            }
            SignalCall::XCorr { series1, series2 } => {
                let p1 = load_series_pts(&series1)?;
                let p2 = load_series_pts(&series2)?;
                let mut aligned: BTreeMap<i64, (f64, f64)> = BTreeMap::new();
                for (t, v) in p1 {
                    aligned.entry(t).or_insert((f64::NAN, f64::NAN)).0 = v;
                }
                for (t, v) in p2 {
                    aligned.entry(t).or_insert((f64::NAN, f64::NAN)).1 = v;
                }
                let mut v1 = Vec::with_capacity(aligned.len());
                let mut v2 = Vec::with_capacity(aligned.len());
                for (_, (a, b)) in aligned {
                    v1.push(a);
                    v2.push(b);
                }
                xcorr(&v1, &v2)
            }
        };

        for (t, v) in out_pts {
            let row = merged.entry(t).or_insert_with(|| vec![None; num_cols]);
            row[col_idx] = Some(TsValue::Double(v));
        }
    }

    let mut rows: Vec<Vec<Option<TsValue>>> = merged
        .into_iter()
        .map(|(t, vals)| {
            let mut r = Vec::with_capacity(vals.len() + 1);
            r.push(Some(TsValue::Timestamp(t)));
            r.extend(vals);
            r
        })
        .collect();

    if let Some(off) = sel.offset.filter(|&o| o > 0) {
        let off = off as usize;
        if off >= rows.len() {
            rows.clear();
        } else {
            rows.drain(0..off);
        }
    }
    if let Some(lim) = sel.limit.filter(|&l| l >= 0) {
        rows.truncate(lim as usize);
    }

    Ok(Some(rows_to_result_set(col_defs, rows)))
}

/// 1. `SELECT LAST ...` with `TreeLastCache` acceleration & backfill (and exact `WHERE` value filter support).
fn execute_last_query(
    plan: &TreeQueryPlan,
    source: &dyn TreeDataSource,
    last_cache: Option<&TreeLastCache>,
) -> Result<QueryResultSet> {
    let col_defs = vec![
        ("Time".to_string(), TSDataType::Timestamp),
        ("Timeseries".to_string(), TSDataType::Text),
        ("Value".to_string(), TSDataType::Text),
        ("DataType".to_string(), TSDataType::Text),
    ];

    let mut rows = Vec::new();
    if !plan.value_predicates.is_empty() {
        let filtered = scan_filtered_series_map(plan, source)?;
        for (idx, s) in plan.series.iter().enumerate() {
            if let Some((t, v)) = filtered[idx].iter().max_by_key(|(t, _)| *t) {
                rows.push(vec![
                    Some(TsValue::Timestamp(*t)),
                    Some(TsValue::Text(Binary::from_str_utf8(&s.info.full_path))),
                    Some(TsValue::Text(Binary::from_str_utf8(&format_ts_value(v)))),
                    Some(TsValue::Text(Binary::from_str_utf8(
                        &format!("{:?}", s.info.data_type).to_ascii_uppercase(),
                    ))),
                ]);
            }
        }
        return Ok(rows_to_result_set(col_defs, rows));
    }

    for s in &plan.series {
        let cached = if plan.time_filter.is_none() {
            last_cache.and_then(|c| c.get(&s.info.full_path))
        } else {
            None
        };
        let found = if let Some(hit) = cached {
            Some(hit)
        } else {
            let pts = scan_series_desc_limit(s, plan.time_filter.as_ref(), Some(1), source)?;
            if let Some((t, v)) = pts.into_iter().next() {
                if plan.time_filter.is_none() {
                    if let Some(c) = last_cache {
                        c.update(s.info.full_path.clone(), t, v.clone(), s.info.data_type);
                    }
                }
                Some((t, v, s.info.data_type))
            } else {
                None
            }
        };

        if let Some((t, v, dt)) = found {
            rows.push(vec![
                Some(TsValue::Timestamp(t)),
                Some(TsValue::Text(Binary::from_str_utf8(&s.info.full_path))),
                Some(TsValue::Text(Binary::from_str_utf8(&format_ts_value(&v)))),
                Some(TsValue::Text(Binary::from_str_utf8(
                    &format!("{dt:?}").to_ascii_uppercase(),
                ))),
            ]);
        }
    }

    Ok(rows_to_result_set(col_defs, rows))
}

/// 2. `GROUP BY` dispatcher: time-range, LEVEL, TAGS, VARIATION, CONDITION, SESSION, COUNT.
fn execute_group_by(
    _sel: &TreeSelectStatement,
    plan: &TreeQueryPlan,
    gb_clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let trimmed = gb_clause.trim();
    let upper = trimmed.to_ascii_uppercase();

    let mut rs = if upper.starts_with('(') {
        execute_group_by_time(plan, trimmed, source)?
    } else if upper.starts_with("LEVEL") {
        execute_group_by_level(plan, trimmed, source)?
    } else if upper.starts_with("TAGS") {
        execute_group_by_tags(plan, trimmed, source)?
    } else if upper.starts_with("VARIATION") {
        execute_event_window_variation(plan, trimmed, source)?
    } else if upper.starts_with("CONDITION") {
        execute_event_window_condition(plan, trimmed, source)?
    } else if upper.starts_with("SESSION") {
        execute_event_window_session(plan, trimmed, source)?
    } else if upper.starts_with("COUNT") {
        execute_event_window_count(plan, trimmed, source)?
    } else {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            format!("unsupported tree GROUP BY clause: {gb_clause}"),
        ));
    };

    if let Some(ref having) = plan.having_clause {
        apply_having_filter(&mut rs, having)?;
    }
    apply_limit_offset_rs(&mut rs, plan.offset, plan.limit);
    Ok(rs)
}

/// `GROUP BY ([t_start, t_end), interval [, sliding_step])`
fn execute_group_by_time(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let inner = clause
        .trim()
        .trim_start_matches('(')
        .trim_end_matches(')')
        .trim();
    let close_bracket = inner.find(')').or_else(|| inner.find(']')).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("invalid GROUP BY time range: {clause}"),
        )
    })?;
    let range_str = inner[..close_bracket]
        .trim()
        .trim_start_matches('[')
        .trim_start_matches('(');
    let range_parts: Vec<&str> = range_str.split(',').map(str::trim).collect();
    if range_parts.len() != 2 {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("expected [start, end) in GROUP BY: {clause}"),
        ));
    }
    let start_ms: i64 = range_parts[0].parse().map_err(|_| {
        IoTDBError::status(TSStatusCode::SqlParseError, "invalid GROUP BY start time")
    })?;
    let end_ms: i64 = range_parts[1].parse().map_err(|_| {
        IoTDBError::status(TSStatusCode::SqlParseError, "invalid GROUP BY end time")
    })?;

    let rest = inner[close_bracket + 1..].trim().trim_start_matches(',');
    let step_parts: Vec<&str> = rest
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if step_parts.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "GROUP BY time requires interval",
        ));
    }
    let interval_ms = parse_duration_or_ms(step_parts[0])?;
    let slide_ms = if step_parts.len() >= 2 {
        parse_duration_or_ms(step_parts[1])?
    } else {
        interval_ms
    };
    if interval_ms <= 0 || slide_ms <= 0 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "GROUP BY interval and sliding step must be positive",
        ));
    }

    let all_pts = scan_filtered_series_map(plan, source)?;
    let mut col_defs = vec![("Time".to_string(), TSDataType::Timestamp)];
    for s in &plan.series {
        let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
        col_defs.push((s.output_name.clone(), agg.result_type(s.info.data_type)));
    }

    let mut rows = Vec::new();
    let mut win_start = start_ms;
    while win_start < end_ms {
        let win_end = (win_start + interval_ms).min(end_ms);
        let mut row = Vec::with_capacity(plan.series.len() + 1);
        row.push(Some(TsValue::Timestamp(win_start)));
        for (idx, s) in plan.series.iter().enumerate() {
            let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
            let slice: Vec<(i64, TsValue)> = all_pts[idx]
                .iter()
                .filter(|(t, _)| *t >= win_start && *t < win_end)
                .cloned()
                .collect();
            row.push(compute_agg(agg, &slice));
        }
        rows.push(row);
        win_start += slide_ms;
    }

    Ok(rows_to_result_set(col_defs, rows))
}

/// `GROUP BY LEVEL = k` (aggregates across all series sharing the same node at level `k` and measurement).
fn execute_group_by_level(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let level_str =
        clause.split('=').nth(1).map(str::trim).ok_or_else(|| {
            IoTDBError::status(TSStatusCode::SqlParseError, "expected LEVEL = <n>")
        })?;
    let levels: Vec<usize> = level_str
        .split(',')
        .map(|s| {
            s.trim().parse::<usize>().map_err(|_| {
                IoTDBError::status(TSStatusCode::SqlParseError, format!("invalid level '{s}'"))
            })
        })
        .collect::<Result<_>>()?;

    type LevelGroup = (AggFunc, TSDataType, Vec<(i64, TsValue)>);
    let mut groups: BTreeMap<String, LevelGroup> = BTreeMap::new();
    let all_pts = scan_filtered_series_map(plan, source)?;
    for (s, pts) in plan.series.iter().zip(all_pts) {
        let p = PartialPath::parse(&s.info.full_path)?;
        let nodes = p.nodes();
        let mut masked: Vec<String> = Vec::with_capacity(nodes.len());
        for (i, n) in nodes.iter().enumerate() {
            if i == nodes.len() - 1 || levels.contains(&i) {
                masked.push(n.clone());
            } else {
                masked.push("*".to_string());
            }
        }
        let agg = s.agg.clone().unwrap_or(AggFunc::Count);
        let group_col = format!("{}({})", agg.display_name(), masked.join("."));
        let entry = groups
            .entry(group_col)
            .or_insert_with(|| (agg.clone(), agg.result_type(s.info.data_type), Vec::new()));
        entry.2.extend(pts);
    }

    let mut col_defs = Vec::with_capacity(groups.len());
    let mut row = Vec::with_capacity(groups.len());
    for (name, (agg, dt, pts)) in groups {
        col_defs.push((name, dt));
        row.push(compute_agg(&agg, &pts));
    }
    let rows = if col_defs.is_empty() {
        Vec::new()
    } else {
        vec![row]
    };
    Ok(rows_to_result_set(col_defs, rows))
}

/// `GROUP BY TAGS(tag_k1, tag_k2)`
fn execute_group_by_tags(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let open = clause
        .find('(')
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "expected TAGS(...)"))?;
    let close = clause
        .rfind(')')
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "unclosed TAGS(...)"))?;
    let tag_keys: Vec<String> = clause[open + 1..close]
        .split(',')
        .map(|s| s.trim().trim_matches('\'').trim_matches('"').to_string())
        .filter(|s| !s.is_empty())
        .collect();

    // Group series by tag value tuple.
    type TagTuple = Vec<Option<String>>;
    type TaggedSeriesPts<'a> = (&'a ExpandedSeries, Vec<(i64, TsValue)>);
    let mut grouped: BTreeMap<TagTuple, Vec<TaggedSeriesPts<'_>>> = BTreeMap::new();
    let mut agg_cols: Vec<(String, AggFunc, TSDataType)> = Vec::new();
    let all_pts = scan_filtered_series_map(plan, source)?;
    for (s, pts) in plan.series.iter().zip(all_pts) {
        let agg = s.agg.clone().unwrap_or(AggFunc::Count);
        let key_name = format!("{}({})", agg.display_name(), s.measurement);
        if !agg_cols.iter().any(|(n, _, _)| n == &key_name) {
            agg_cols.push((key_name, agg.clone(), agg.result_type(s.info.data_type)));
        }
        let tuple: TagTuple = tag_keys
            .iter()
            .map(|k| s.info.tags.get(k).cloned())
            .collect();
        grouped.entry(tuple).or_default().push((s, pts));
    }

    let mut col_defs: Vec<(String, TSDataType)> = tag_keys
        .iter()
        .map(|k| (k.clone(), TSDataType::Text))
        .collect();
    for (name, _, dt) in &agg_cols {
        col_defs.push((name.clone(), *dt));
    }

    let mut rows = Vec::new();
    for (tuple, series_pts) in grouped {
        let mut row: Vec<Option<TsValue>> = tuple
            .into_iter()
            .map(|opt| opt.map(|v| TsValue::Text(Binary::from_str_utf8(&v))))
            .collect();
        for (col_name, agg, _) in &agg_cols {
            let mut merged = Vec::new();
            for (s, pts) in &series_pts {
                let candidate = format!("{}({})", agg.display_name(), s.measurement);
                if &candidate == col_name {
                    merged.extend(pts.iter().cloned());
                }
            }
            row.push(compute_agg(agg, &merged));
        }
        rows.push(row);
    }

    Ok(rows_to_result_set(col_defs, rows))
}

/// Resolve which series drives event window boundaries (`col` in `VARIATION(col, ...)`,
/// `CONDITION(col > x, ...)`, or `COUNT(col, ...)`), falling back to index 0.
fn find_event_control_series_idx(plan: &TreeQueryPlan, col_hint: Option<&str>) -> Option<usize> {
    if let Some(hint) = col_hint {
        let clean = hint
            .replace(" . ", ".")
            .replace(" .", ".")
            .replace(". ", ".")
            .trim()
            .to_string();
        if let Some(idx) = plan.series.iter().position(|s| {
            s.info.full_path == clean || s.measurement == clean || s.output_name == clean
        }) {
            return Some(idx);
        }
    }
    if plan.series.is_empty() {
        None
    } else {
        Some(0)
    }
}

/// Event window: `GROUP BY VARIATION(col, delta)`
fn execute_event_window_variation(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let args = extract_paren_args(clause)?;
    let delta: f64 = args
        .get(1)
        .and_then(|s| s.parse::<f64>().ok())
        .unwrap_or(0.0);
    let ctrl_idx = find_event_control_series_idx(plan, args.first().map(String::as_str))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SemanticError, "no series matched"))?;
    let all_pts = scan_filtered_series_map(plan, source)?;
    let pts = &all_pts[ctrl_idx];

    let mut bounds: Vec<(i64, i64)> = Vec::new();
    let mut cur_start: Option<i64> = None;
    let mut cur_end: i64 = 0;
    let mut anchor: Option<f64> = None;
    for (t, v) in pts {
        let num = ts_value_to_f64(v);
        match (anchor, num) {
            (None, Some(x)) => {
                anchor = Some(x);
                cur_start = Some(*t);
                cur_end = *t;
            }
            (Some(a), Some(x)) if (x - a).abs() <= delta => {
                if cur_start.is_none() {
                    cur_start = Some(*t);
                }
                cur_end = *t;
            }
            (_, Some(x)) => {
                if let Some(s) = cur_start {
                    bounds.push((s, cur_end));
                }
                anchor = Some(x);
                cur_start = Some(*t);
                cur_end = *t;
            }
            _ => {
                if cur_start.is_none() {
                    cur_start = Some(*t);
                }
                cur_end = *t;
            }
        }
    }
    if let Some(s) = cur_start {
        bounds.push((s, cur_end));
    }

    aggregate_event_windows_multi(plan, &bounds, &all_pts)
}

/// Event window: `GROUP BY CONDITION(col > threshold, keep >= n)`
fn execute_event_window_condition(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let args = extract_paren_args(clause)?;
    let cond_str = args.first().map(String::as_str).unwrap_or("");
    let keep_min: usize = args
        .get(1)
        .and_then(|s| {
            s.split(|c: char| !c.is_ascii_digit())
                .find(|p| !p.is_empty())
        })
        .and_then(|d| d.parse::<usize>().ok())
        .unwrap_or(1);

    // Parse simple numeric condition `<col> <op> <num>`
    let (lhs_col, op, rhs) = parse_simple_num_cond(cond_str)?;
    let ctrl_idx = find_event_control_series_idx(plan, Some(&lhs_col))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SemanticError, "no series matched"))?;
    let all_pts = scan_filtered_series_map(plan, source)?;
    let pts = &all_pts[ctrl_idx];

    let mut bounds: Vec<(i64, i64)> = Vec::new();
    let mut cur: Vec<i64> = Vec::new();
    for (t, v) in pts {
        let matches = ts_value_to_f64(v).is_some_and(|x| eval_num_op(x, op, rhs));
        if matches {
            cur.push(*t);
        } else if !cur.is_empty() {
            if cur.len() >= keep_min {
                bounds.push((cur[0], *cur.last().unwrap()));
            }
            cur.clear();
        }
    }
    if cur.len() >= keep_min {
        bounds.push((cur[0], *cur.last().unwrap()));
    }
    aggregate_event_windows_multi(plan, &bounds, &all_pts)
}

/// Event window: `GROUP BY SESSION(gap)`
fn execute_event_window_session(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let args = extract_paren_args(clause)?;
    let gap_ms = parse_duration_or_ms(args.first().map(String::as_str).unwrap_or("0"))?;
    if plan.series.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "no series matched",
        ));
    }
    let all_pts = scan_filtered_series_map(plan, source)?;
    // Merge all timestamps across all projected series to form global session windows.
    let mut all_times: BTreeSet<i64> = BTreeSet::new();
    for s_pts in &all_pts {
        for (t, _) in s_pts {
            all_times.insert(*t);
        }
    }

    let mut bounds: Vec<(i64, i64)> = Vec::new();
    let mut cur_start: Option<i64> = None;
    let mut last_t: Option<i64> = None;
    for t in all_times {
        if let Some(prev) = last_t {
            if t - prev > gap_ms {
                if let Some(s) = cur_start {
                    bounds.push((s, prev));
                }
                cur_start = Some(t);
            }
        } else {
            cur_start = Some(t);
        }
        last_t = Some(t);
    }
    if let (Some(s), Some(e)) = (cur_start, last_t) {
        bounds.push((s, e));
    }
    aggregate_event_windows_multi(plan, &bounds, &all_pts)
}

/// Event window: `GROUP BY COUNT(col, n)`
fn execute_event_window_count(
    plan: &TreeQueryPlan,
    clause: &str,
    source: &dyn TreeDataSource,
) -> Result<QueryResultSet> {
    let args = extract_paren_args(clause)?;
    let win_size: usize = args
        .get(1)
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    let ctrl_idx = find_event_control_series_idx(plan, args.first().map(String::as_str))
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SemanticError, "no series matched"))?;
    let all_pts = scan_filtered_series_map(plan, source)?;
    let pts = &all_pts[ctrl_idx];
    let bounds: Vec<(i64, i64)> = pts
        .chunks(win_size)
        .filter(|c| !c.is_empty())
        .map(|c| (c[0].0, c.last().unwrap().0))
        .collect();
    aggregate_event_windows_multi(plan, &bounds, &all_pts)
}

fn aggregate_event_windows_multi(
    plan: &TreeQueryPlan,
    window_bounds: &[(i64, i64)],
    all_series_pts: &[Vec<(i64, TsValue)>],
) -> Result<QueryResultSet> {
    let mut col_defs = vec![("Time".to_string(), TSDataType::Timestamp)];
    for s in &plan.series {
        let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
        col_defs.push((s.output_name.clone(), agg.result_type(s.info.data_type)));
    }
    let mut rows = Vec::with_capacity(window_bounds.len());
    for &(win_start, win_end) in window_bounds {
        let mut row = Vec::with_capacity(plan.series.len() + 1);
        row.push(Some(TsValue::Timestamp(win_start)));
        for (idx, s) in plan.series.iter().enumerate() {
            let agg = s.agg.as_ref().unwrap_or(&AggFunc::Count);
            let slice: Vec<(i64, TsValue)> = all_series_pts[idx]
                .iter()
                .filter(|(t, _)| *t >= win_start && *t <= win_end)
                .cloned()
                .collect();
            row.push(compute_agg(agg, &slice));
        }
        rows.push(row);
    }
    Ok(rows_to_result_set(col_defs, rows))
}

/// 3. `FILL(PREVIOUS | LINEAR | <value>)` post-processing on tree results.
pub fn parse_tree_fill(clause: &str) -> Result<TreeFillMode> {
    let inner = clause
        .trim()
        .trim_start_matches('(')
        .trim_end_matches(')')
        .trim();
    if inner.eq_ignore_ascii_case("PREVIOUS") {
        Ok(TreeFillMode::Previous)
    } else if inner.eq_ignore_ascii_case("LINEAR") {
        Ok(TreeFillMode::Linear)
    } else {
        Ok(TreeFillMode::Constant(
            inner.trim_matches('\'').trim_matches('"').to_string(),
        ))
    }
}

pub fn apply_tree_fill(rs: &mut QueryResultSet, mode: &TreeFillMode) {
    if rs.row_count == 0 || rs.columns.len() < 2 {
        return;
    }
    let times: Vec<i64> = rs.columns[0]
        .values
        .iter()
        .map(|v| match v {
            Some(TsValue::Timestamp(t)) | Some(TsValue::Int64(t)) => *t,
            _ => 0,
        })
        .collect();

    for col in rs.columns.iter_mut().skip(1) {
        if col.name == "Device" {
            continue;
        }
        match mode {
            TreeFillMode::Previous => {
                let mut last: Option<TsValue> = None;
                for v in &mut col.values {
                    if v.is_some() {
                        last = v.clone();
                    } else if let Some(ref prev) = last {
                        *v = Some(prev.clone());
                    }
                }
            }
            TreeFillMode::Linear => {
                let n = col.values.len();
                for i in 0..n {
                    if col.values[i].is_some() {
                        continue;
                    }
                    let prev_idx = (0..i).rev().find(|&j| col.values[j].is_some());
                    let next_idx = ((i + 1)..n).find(|&j| col.values[j].is_some());
                    if let (Some(p), Some(q)) = (prev_idx, next_idx) {
                        if let (Some(pv), Some(qv)) = (
                            col.values[p].as_ref().and_then(ts_value_to_f64),
                            col.values[q].as_ref().and_then(ts_value_to_f64),
                        ) {
                            let dt = (times[q] - times[p]) as f64;
                            if dt != 0.0 {
                                let ratio = (times[i] - times[p]) as f64 / dt;
                                let interp = pv + (qv - pv) * ratio;
                                col.values[i] = Some(f64_to_ts_value(interp, col.data_type));
                            }
                        }
                    }
                }
            }
            TreeFillMode::Constant(raw) => {
                let fill_val = parse_const_ts_value(raw, col.data_type);
                for v in &mut col.values {
                    if v.is_none() {
                        *v = Some(fill_val.clone());
                    }
                }
            }
        }
    }
}

/// 4. `SELECT ... INTO <target_device>(<m1>, <m2>, ...)` write-back.
fn execute_select_into(
    into_clause: &str,
    rs: &QueryResultSet,
    schema: &SchemaRegion,
    source: &dyn TreeDataSource,
) -> Result<()> {
    let cleaned = into_clause
        .replace(" . ", ".")
        .replace(" .", ".")
        .replace(". ", ".")
        .trim()
        .to_string();
    let open = cleaned.find('(').ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("INTO clause must specify target measurements: {into_clause}"),
        )
    })?;
    let close = cleaned
        .rfind(')')
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "unclosed INTO clause"))?;
    let target_device = cleaned[..open].trim().to_string();
    let target_meas: Vec<String> = cleaned[open + 1..close]
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    if rs.columns.is_empty() || target_meas.is_empty() {
        return Ok(());
    }

    let dev_path = PartialPath::parse(&target_device)?;
    let db = match schema.find_database_for_path(&dev_path) {
        Some(db) => db,
        None => {
            let segs = dev_path.nodes();
            let db_path = PartialPath::from_nodes(segs[..2.min(segs.len())].to_vec())?;
            let _ = schema.create_database(&db_path, None);
            db_path.to_string()
        }
    };

    let Some(region) = source.get_region(&db)? else {
        return Err(IoTDBError::status(
            TSStatusCode::DatabaseNotExist,
            format!("no DataRegion for target database {db}"),
        ));
    };

    // Value columns start at index 1 (index 0 is Time).
    let val_cols = &rs.columns[1..];
    let mut schemas = Vec::with_capacity(target_meas.len());
    for (idx, m_name) in target_meas.iter().enumerate() {
        let dt = val_cols
            .get(idx)
            .map(|c| c.data_type)
            .unwrap_or(TSDataType::Double);
        let full = dev_path.concat_node(m_name.clone());
        let _ = schema.create_timeseries(
            &full,
            MeasurementSpec::new(
                m_name.clone(),
                dt,
                TSEncoding::Plain,
                CompressionType::Uncompressed,
            ),
        );
        schemas.push(MeasurementSchema::new(
            m_name.clone(),
            dt,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ));
    }

    let mut reg = region.lock();
    for r in 0..rs.row_count {
        let ts = match rs.columns[0].values[r] {
            Some(TsValue::Timestamp(t)) | Some(TsValue::Int64(t)) => t,
            _ => continue,
        };
        let mut vals = Vec::with_capacity(target_meas.len());
        for idx in 0..target_meas.len() {
            vals.push(val_cols.get(idx).and_then(|c| c.values[r].clone()));
        }
        reg.write(&WritePlanNode::InsertRow(InsertRowNode {
            plan_node_id: "0".into(),
            search_index: 0,
            time: ts,
            device_path: target_device.clone(),
            schemas: schemas.clone(),
            values: vals,
            is_aligned: false,
        }))?;
    }
    Ok(())
}

fn scan_series(
    s: &ExpandedSeries,
    time_filter: Option<&tsfile::Filter>,
    source: &dyn TreeDataSource,
) -> Result<Vec<(i64, TsValue)>> {
    let Some(region) = source.get_region(&s.info.database)? else {
        return Ok(Vec::new());
    };
    let dev_id = DeviceID::from_path_str(&s.device_path)?;
    let snap = {
        region
            .lock()
            .snapshot_series(&dev_id, &s.measurement, time_filter)
    };
    snap.scan_asc(time_filter, None)
}

fn scan_series_desc_limit(
    s: &ExpandedSeries,
    time_filter: Option<&tsfile::Filter>,
    limit: Option<usize>,
    source: &dyn TreeDataSource,
) -> Result<Vec<(i64, TsValue)>> {
    let Some(region) = source.get_region(&s.info.database)? else {
        return Ok(Vec::new());
    };
    let dev_id = DeviceID::from_path_str(&s.device_path)?;
    let snap = {
        region
            .lock()
            .snapshot_series(&dev_id, &s.measurement, time_filter)
    };
    snap.scan_desc(time_filter, limit)
}

fn parse_duration_or_ms(raw: &str) -> Result<i64> {
    let s = raw.trim();
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }
    parse_iotdb_duration_ms(s).map_err(|_| {
        IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("invalid duration literal '{raw}'"),
        )
    })
}

fn extract_paren_args(clause: &str) -> Result<Vec<String>> {
    let open = clause
        .find('(')
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "expected '('"))?;
    let close = clause
        .rfind(')')
        .ok_or_else(|| IoTDBError::status(TSStatusCode::SqlParseError, "expected ')'"))?;
    Ok(clause[open + 1..close]
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect())
}

fn parse_simple_num_cond(s: &str) -> Result<(String, &'static str, f64)> {
    for op in [">=", "<=", "!=", "=", ">", "<"] {
        if let Some(idx) = s.find(op) {
            let lhs = s[..idx].trim().to_string();
            let raw_rhs = s[idx + op.len()..].trim();
            let compact = if let Some(rest) = raw_rhs.strip_prefix('-') {
                format!("-{}", rest.trim())
            } else {
                raw_rhs.to_string()
            };
            let rhs: f64 = compact.parse().map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    format!("invalid condition threshold in '{s}'"),
                )
            })?;
            return Ok((lhs, op, rhs));
        }
    }
    Err(IoTDBError::status(
        TSStatusCode::SqlParseError,
        format!("unsupported CONDITION predicate: '{s}'"),
    ))
}

fn eval_num_op(x: f64, op: &str, rhs: f64) -> bool {
    match op {
        ">=" => x >= rhs,
        "<=" => x <= rhs,
        "!=" => (x - rhs).abs() > f64::EPSILON,
        "=" => (x - rhs).abs() <= f64::EPSILON,
        ">" => x > rhs,
        "<" => x < rhs,
        _ => false,
    }
}

fn f64_to_ts_value(v: f64, dt: TSDataType) -> TsValue {
    match dt {
        TSDataType::Int32 => TsValue::Int32(v.round() as i32),
        TSDataType::Int64 => TsValue::Int64(v.round() as i64),
        TSDataType::Float => TsValue::Float(v as f32),
        _ => TsValue::Double(v),
    }
}

fn parse_const_ts_value(raw: &str, dt: TSDataType) -> TsValue {
    match dt {
        TSDataType::Boolean => TsValue::Boolean(raw.eq_ignore_ascii_case("true")),
        TSDataType::Int32 => TsValue::Int32(raw.parse().unwrap_or(0)),
        TSDataType::Int64 => TsValue::Int64(raw.parse().unwrap_or(0)),
        TSDataType::Float => TsValue::Float(raw.parse().unwrap_or(0.0)),
        TSDataType::Double => TsValue::Double(raw.parse().unwrap_or(0.0)),
        _ => TsValue::Text(Binary::from_str_utf8(raw)),
    }
}

fn format_ts_value(v: &TsValue) -> String {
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
