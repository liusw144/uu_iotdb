// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/planner/RelationalModelPlanner.java

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Date32Array, Date64Array, Decimal128Array, Float32Array,
    Float64Array, Int16Array, Int32Array, Int64Array, Int8Array, LargeBinaryArray,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray, TimestampSecondArray, UInt16Array,
    UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, TimeUnit};
use datafusion::catalog::MemorySchemaProvider;
use datafusion::datasource::TableProvider;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::collect as collect_physical_plan;
use datafusion::physical_plan::display::DisplayableExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::StreamExt;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use sqlparser::ast::{
    Expr as SpExpr, GroupByExpr, OrderByKind, SetExpr, Statement as SpStatement, TableFactor,
    Value as SpValue,
};
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser as SpParser;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::asof::resolve_and_rewrite_asof_joins;
use crate::functions::register_iotdb_functions;
use crate::postprocess::{apply_fill, strip_fill_clause};
use crate::provider::{DescScanHint, IoTDBTableProvider, IOTDB_TYPE_META_KEY};
use crate::signal::{fft, high_pass, low_pass, parse_signal_call, xcorr, SignalCall};
use crate::tvf::{resolve_and_rewrite_tvfs, TvfExecConfig, TvfRegistry};

/// Default DataFusion spillable memory pool budget per query (512 MiB).
pub const DEFAULT_QUERY_MEMORY_LIMIT_BYTES: usize = 512 * 1024 * 1024;

/// Runtime safety options for Table-model SQL query execution.
#[derive(Clone, Debug)]
pub struct QueryExecOptions {
    /// Upper bound on DataFusion `FairSpillPool` memory (in bytes).
    pub memory_limit_bytes: usize,
    /// Optional cooperative cancellation flag (`KILL QUERY` / timeout).
    pub cancel_flag: Option<Arc<AtomicBool>>,
    /// Optional per-table OOM row cap.
    pub max_scan_rows: Option<usize>,
}

impl Default for QueryExecOptions {
    fn default() -> Self {
        Self {
            memory_limit_bytes: DEFAULT_QUERY_MEMORY_LIMIT_BYTES,
            cancel_flag: None,
            max_scan_rows: None,
        }
    }
}

fn build_bounded_session_ctx(memory_limit_bytes: usize) -> Result<SessionContext> {
    let cap = memory_limit_bytes.max(1024 * 1024);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(cap)))
        .build_arc()
        .map_err(df_err)?;
    Ok(SessionContext::new_with_config_rt(
        SessionConfig::new(),
        runtime,
    ))
}

fn check_cancelled(cancel_flag: &Option<Arc<AtomicBool>>) -> Result<()> {
    if cancel_flag
        .as_ref()
        .is_some_and(|f| f.load(Ordering::Relaxed))
    {
        return Err(IoTDBError::status(
            TSStatusCode::QueryTimeout,
            "query execution was cancelled",
        ));
    }
    Ok(())
}

/// One materialized column in a query result set.
#[derive(Debug, Clone)]
pub struct QueryResultColumn {
    pub name: String,
    pub data_type: TSDataType,
    pub values: Vec<Option<TsValue>>,
}

/// Materialized query result ready for `TsBlock` wire encoding.
#[derive(Debug, Clone)]
pub struct QueryResultSet {
    pub columns: Vec<QueryResultColumn>,
    pub row_count: usize,
}

/// Execute a table-model `SELECT` SQL query via DataFusion over the registered [`IoTDBTableProvider`]s.
pub async fn execute_query_sql(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
) -> Result<QueryResultSet> {
    execute_query_sql_with_tvf_config(
        sql,
        tables,
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
    )
    .await
}

/// Execute a table-model `SELECT` SQL query with custom TVF security configuration and registry
/// (allowing DataNode RBAC/path checks and custom extension TVFs such as `FORECAST`).
pub async fn execute_query_sql_with_tvf_config(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
    tvf_config: TvfExecConfig,
    tvf_registry: TvfRegistry,
) -> Result<QueryResultSet> {
    let dyn_tables: Vec<(String, Arc<dyn TableProvider>)> = tables
        .into_iter()
        .map(|(n, p)| (n, p as Arc<dyn TableProvider>))
        .collect();
    execute_query_with_providers_and_tvf(sql, dyn_tables, tvf_config, tvf_registry).await
}

/// Execute a table-model `SELECT` SQL query over arbitrary DataFusion [`TableProvider`]s
/// (used by both standalone `IoTDBTableProvider` and distributed `ExchangeTableProvider`).
pub async fn execute_query_with_providers(
    sql: &str,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
) -> Result<QueryResultSet> {
    execute_query_with_providers_and_tvf(
        sql,
        tables,
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
    )
    .await
}

/// Execute a table-model `SELECT` SQL query with custom TVF security configuration, registry,
/// and runtime memory/cancellation options.
pub async fn execute_query_sql_with_options(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
    tvf_config: TvfExecConfig,
    tvf_registry: TvfRegistry,
    options: QueryExecOptions,
) -> Result<QueryResultSet> {
    let dyn_tables: Vec<(String, Arc<dyn TableProvider>)> = tables
        .into_iter()
        .map(|(n, p)| (n, p as Arc<dyn TableProvider>))
        .collect();
    execute_query_with_providers_and_options(sql, dyn_tables, tvf_config, tvf_registry, options)
        .await
}

/// Execute a table-model `SELECT` SQL query over arbitrary DataFusion [`TableProvider`]s
/// with explicit [`TvfExecConfig`] and [`TvfRegistry`].
pub async fn execute_query_with_providers_and_tvf(
    sql: &str,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
    tvf_config: TvfExecConfig,
    tvf_registry: TvfRegistry,
) -> Result<QueryResultSet> {
    execute_query_with_providers_and_options(
        sql,
        tables,
        tvf_config,
        tvf_registry,
        QueryExecOptions::default(),
    )
    .await
}

/// Execute a table-model `SELECT` SQL query over arbitrary DataFusion [`TableProvider`]s
/// with explicit [`TvfExecConfig`], [`TvfRegistry`], and [`QueryExecOptions`].
pub async fn execute_query_with_providers_and_options(
    sql: &str,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
    tvf_config: TvfExecConfig,
    tvf_registry: TvfRegistry,
    options: QueryExecOptions,
) -> Result<QueryResultSet> {
    check_cancelled(&options.cancel_flag)?;
    let ctx = build_bounded_session_ctx(options.memory_limit_bytes)?;
    register_iotdb_functions(&ctx);

    let (base_sql, fill_method) = strip_fill_clause(sql)?;
    let desc_hint = detect_simple_time_desc_top_k(&base_sql);

    for (name, provider) in tables {
        if let Some(iotdb_p) = provider.as_any().downcast_ref::<IoTDBTableProvider>() {
            if fill_method.is_some() {
                iotdb_p.set_preserve_sparse_null_rows(true);
            }
            if let Some(ref flag) = options.cancel_flag {
                iotdb_p.set_cancel_flag(Some(Arc::clone(flag)));
            }
            if let Some(cap) = options.max_scan_rows {
                iotdb_p.set_max_scan_rows(Some(cap));
            }
            if let Some((ref target_tbl, per_dev_lim)) = desc_hint {
                let short = name.rsplit('.').next().unwrap_or(&name);
                if name.eq_ignore_ascii_case(target_tbl) || short.eq_ignore_ascii_case(target_tbl) {
                    iotdb_p.set_desc_hint(Some(DescScanHint {
                        descending: true,
                        per_device_limit: per_dev_lim,
                    }));
                }
            }
        }
        if let Some((schema_name, tbl_name)) = name.split_once('.') {
            if let Some(cat) = ctx.catalog("datafusion") {
                if cat.schema(schema_name).is_none() {
                    let _ = cat.register_schema(schema_name, Arc::new(MemorySchemaProvider::new()));
                }
            }
            ctx.register_table(format!("{schema_name}.{tbl_name}"), provider)
                .map_err(df_err)?;
        } else {
            ctx.register_table(&name, provider).map_err(df_err)?;
        }
    }

    if let Some(mut sig_result) = try_execute_table_signal_query(&ctx, &base_sql).await? {
        if let Some(method) = fill_method {
            apply_fill(&mut sig_result, &method)?;
        }
        return Ok(sig_result);
    }
    check_cancelled(&options.cancel_flag)?;
    let mut temp_counter = 0usize;
    let tvf_resolved = resolve_and_rewrite_tvfs(
        &ctx,
        &base_sql,
        &tvf_registry,
        &tvf_config,
        &mut temp_counter,
    )
    .await?;
    check_cancelled(&options.cancel_flag)?;
    let mut asof_counter = 0usize;
    let (asof_resolved, _asof_metrics) =
        resolve_and_rewrite_asof_joins(&ctx, &tvf_resolved, &mut asof_counter).await?;
    check_cancelled(&options.cancel_flag)?;
    let rewritten = rewrite_iotdb_query_sql(&asof_resolved);
    let df = ctx.sql(&rewritten).await.map_err(df_err)?;
    let schema = df.schema().as_arrow().clone();

    let mut stream = df.execute_stream().await.map_err(df_err)?;
    let mut batches = Vec::new();
    while let Some(next_batch) = stream.next().await {
        check_cancelled(&options.cancel_flag)?;
        batches.push(next_batch.map_err(df_err)?);
    }

    let mut result = record_batches_to_result_set(&schema, &batches)?;
    if let Some(method) = fill_method {
        apply_fill(&mut result, &method)?;
    }
    Ok(result)
}

/// Return formatted DataFusion logical plan lines for `EXPLAIN <sql>`.
pub async fn explain_query_sql(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
) -> Result<Vec<String>> {
    explain_query_sql_with_options(
        sql,
        tables,
        false,
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
    )
    .await
}

/// Execute the physical plan and return real operator-level metrics (`output_rows`,
/// `elapsed_compute`) for `EXPLAIN ANALYZE <sql>`.
pub async fn explain_analyze_query_sql(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
) -> Result<Vec<String>> {
    explain_query_sql_with_options(
        sql,
        tables,
        true,
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
    )
    .await
}

/// Return formatted DataFusion logical plan lines for `EXPLAIN <sql>` with custom TVF configuration.
pub async fn explain_query_sql_with_tvf_config(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
    tvf_config: TvfExecConfig,
    tvf_registry: TvfRegistry,
) -> Result<Vec<String>> {
    explain_query_sql_with_options(sql, tables, false, tvf_config, tvf_registry).await
}

/// Return either the logical plan (`analyze = false`) or the executed physical plan with real
/// operator-level `output_rows` and `elapsed_compute` metrics (`analyze = true`).
pub async fn explain_query_sql_with_options(
    sql: &str,
    tables: Vec<(String, Arc<IoTDBTableProvider>)>,
    analyze: bool,
    tvf_config: TvfExecConfig,
    tvf_registry: TvfRegistry,
) -> Result<Vec<String>> {
    let ctx = build_bounded_session_ctx(DEFAULT_QUERY_MEMORY_LIMIT_BYTES)?;
    register_iotdb_functions(&ctx);
    for (name, provider) in tables {
        if let Some((schema_name, tbl_name)) = name.split_once('.') {
            if let Some(cat) = ctx.catalog("datafusion") {
                if cat.schema(schema_name).is_none() {
                    let _ = cat.register_schema(schema_name, Arc::new(MemorySchemaProvider::new()));
                }
            }
            ctx.register_table(format!("{schema_name}.{tbl_name}"), provider)
                .map_err(df_err)?;
        } else {
            ctx.register_table(&name, provider).map_err(df_err)?;
        }
    }
    let (base_sql, _) = strip_fill_clause(sql)?;

    // Plain `EXPLAIN` (analyze == false) must NEVER materialize TVF or ASOF JOIN scans.
    if !analyze && sql_contains_tvf_or_asof(&base_sql) {
        return Ok(vec![
            "LogicalPlan (deferred TVF/ASOF rewrite - not executed):".to_string(),
            format!("  SQL: {}", base_sql.trim()),
        ]);
    }

    let mut temp_counter = 0usize;
    let tvf_resolved = resolve_and_rewrite_tvfs(
        &ctx,
        &base_sql,
        &tvf_registry,
        &tvf_config,
        &mut temp_counter,
    )
    .await?;
    let mut asof_counter = 0usize;
    let (asof_resolved, asof_metrics) =
        resolve_and_rewrite_asof_joins(&ctx, &tvf_resolved, &mut asof_counter).await?;
    let rewritten = rewrite_iotdb_query_sql(&asof_resolved);
    let df = ctx.sql(&rewritten).await.map_err(df_err)?;

    if !analyze {
        let mut lines: Vec<String> = df
            .logical_plan()
            .display_indent()
            .to_string()
            .lines()
            .map(|l| l.to_string())
            .collect();
        for m in &asof_metrics {
            lines.push(m.format_plan_line());
        }
        return Ok(lines);
    }

    let started = Instant::now();
    let plan = df.create_physical_plan().await.map_err(df_err)?;
    let batches = collect_physical_plan(Arc::clone(&plan), ctx.task_ctx())
        .await
        .map_err(df_err)?;
    let elapsed = started.elapsed();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();

    let rendered = DisplayableExecutionPlan::with_metrics(plan.as_ref())
        .indent(true)
        .to_string();
    let mut lines: Vec<String> = rendered.lines().map(|l| l.to_string()).collect();
    for m in &asof_metrics {
        lines.push(m.format_plan_line());
    }
    lines.push(format!(
        "Total execution time: {:.3}ms, output_rows: {}",
        elapsed.as_secs_f64() * 1000.0,
        total_rows
    ));
    Ok(lines)
}

/// Intercepts Table-model signal-processing queries of the form
/// `SELECT FFT|HIGHPASS|LOWPASS|XCORR(...) [AS alias] FROM <tbl> [WHERE ...] [LIMIT n] [OFFSET m]`
/// and executes the underlying scan via DataFusion before running the pure-Rust signal operator.
async fn try_execute_table_signal_query(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<QueryResultSet>> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.len() < 7 || !trimmed.as_bytes()[..7].eq_ignore_ascii_case(b"SELECT ") {
        return Ok(None);
    }
    let after_select = trimmed[7..].trim();
    let Some((select_part, from_part)) = split_top_level_keyword(after_select, "FROM") else {
        return Ok(None);
    };
    let select_part = select_part.trim();
    let (expr_str, alias_opt) = split_optional_alias(select_part);
    let Some(call) = parse_signal_call(expr_str)? else {
        return Ok(None);
    };
    let col_label = alias_opt.unwrap_or_else(|| expr_str.to_string());

    // Strip optional trailing LIMIT / OFFSET from the FROM/WHERE clause to apply after transform.
    let (from_where_base, limit_opt, offset_opt) = strip_trailing_limit_offset(from_part.trim());

    let (source_cols, is_xcorr) = match &call {
        SignalCall::Fft { series, .. }
        | SignalCall::HighPass { series, .. }
        | SignalCall::LowPass { series, .. } => (vec![series.clone()], false),
        SignalCall::XCorr { series1, series2 } => (vec![series1.clone(), series2.clone()], true),
    };

    let fetch_sql = format!(
        "SELECT time, {} FROM {} ORDER BY time ASC",
        source_cols.join(", "),
        from_where_base
    );
    let rewritten = rewrite_iotdb_query_sql(&fetch_sql);
    let df = ctx.sql(&rewritten).await.map_err(df_err)?;
    let schema = df.schema().as_arrow().clone();
    let batches = df.collect().await.map_err(df_err)?;
    let raw = record_batches_to_result_set(&schema, &batches)?;

    let ts_col = raw.columns.first();
    let v1_col = raw.columns.get(1);
    let v2_col = raw.columns.get(2);

    let out_pts: Vec<(i64, f64)> = if is_xcorr {
        let mut s1 = Vec::with_capacity(raw.row_count);
        let mut s2 = Vec::with_capacity(raw.row_count);
        for i in 0..raw.row_count {
            let a = v1_col
                .and_then(|c| c.values.get(i))
                .and_then(|v| v.as_ref())
                .and_then(ts_val_to_f64)
                .unwrap_or(f64::NAN);
            let b = v2_col
                .and_then(|c| c.values.get(i))
                .and_then(|v| v.as_ref())
                .and_then(ts_val_to_f64)
                .unwrap_or(f64::NAN);
            s1.push(a);
            s2.push(b);
        }
        xcorr(&s1, &s2)
    } else {
        let mut pts = Vec::with_capacity(raw.row_count);
        for i in 0..raw.row_count {
            let t = ts_col
                .and_then(|c| c.values.get(i))
                .and_then(|v| v.as_ref())
                .and_then(|v| match v {
                    TsValue::Timestamp(t) | TsValue::Int64(t) => Some(*t),
                    TsValue::Int32(t) => Some(*t as i64),
                    _ => None,
                })
                .unwrap_or(i as i64);
            if let Some(f) = v1_col
                .and_then(|c| c.values.get(i))
                .and_then(|v| v.as_ref())
                .and_then(ts_val_to_f64)
            {
                pts.push((t, f));
            }
        }
        match call {
            SignalCall::Fft { mode, compress, .. } => {
                let vals: Vec<f64> = pts.into_iter().map(|(_, v)| v).collect();
                fft(&vals, mode, compress)?
            }
            SignalCall::HighPass { wpass, .. } => high_pass(&pts, wpass)?,
            SignalCall::LowPass { wpass, .. } => low_pass(&pts, wpass)?,
            SignalCall::XCorr { .. } => unreachable!(),
        }
    };

    let mut slice = out_pts;
    if let Some(off) = offset_opt {
        if off >= slice.len() {
            slice.clear();
        } else {
            slice.drain(0..off);
        }
    }
    if let Some(lim) = limit_opt {
        slice.truncate(lim);
    }

    let row_count = slice.len();
    let mut times = Vec::with_capacity(row_count);
    let mut vals = Vec::with_capacity(row_count);
    for (t, v) in slice {
        times.push(Some(TsValue::Timestamp(t)));
        vals.push(Some(TsValue::Double(v)));
    }
    Ok(Some(QueryResultSet {
        columns: vec![
            QueryResultColumn {
                name: "time".to_string(),
                data_type: TSDataType::Timestamp,
                values: times,
            },
            QueryResultColumn {
                name: col_label,
                data_type: TSDataType::Double,
                values: vals,
            },
        ],
        row_count,
    }))
}

fn ts_val_to_f64(v: &TsValue) -> Option<f64> {
    match v {
        TsValue::Int32(i) | TsValue::Date(i) => Some(*i as f64),
        TsValue::Int64(i) | TsValue::Timestamp(i) => Some(*i as f64),
        TsValue::Float(f) => Some(*f as f64),
        TsValue::Double(d) => Some(*d),
        _ => None,
    }
}

fn split_top_level_keyword<'a>(s: &'a str, kw: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let kw_len = kw.len();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i + kw_len <= bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => {
                quote = Some(b);
                i += 1;
            }
            b'(' => {
                depth += 1;
                i += 1;
            }
            b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ => {
                if depth == 0 && bytes[i..i + kw_len].eq_ignore_ascii_case(kw.as_bytes()) {
                    let prev_ok = i == 0 || bytes[i - 1].is_ascii_whitespace();
                    let next_ok =
                        i + kw_len == bytes.len() || bytes[i + kw_len].is_ascii_whitespace();
                    if prev_ok && next_ok {
                        return Some((&s[..i], &s[i + kw_len..]));
                    }
                }
                i += 1;
            }
        }
    }
    None
}

fn split_optional_alias(s: &str) -> (&str, Option<String>) {
    if let Some((lhs, rhs)) = split_top_level_keyword(s, "AS") {
        let alias = rhs
            .trim()
            .trim_matches('"')
            .trim_matches('`')
            .trim_matches('\'')
            .to_string();
        if !alias.is_empty() {
            return (lhs.trim(), Some(alias));
        }
    }
    (s.trim(), None)
}

fn strip_trailing_limit_offset(s: &str) -> (&str, Option<usize>, Option<usize>) {
    let mut cur = s.trim();
    let mut limit = None;
    let mut offset = None;
    if let Some((before, after)) = split_top_level_keyword(cur, "OFFSET") {
        if let Ok(v) = after.trim().parse::<usize>() {
            offset = Some(v);
            cur = before.trim();
        }
    }
    if let Some((before, after)) = split_top_level_keyword(cur, "LIMIT") {
        let parts: Vec<&str> = after.split_whitespace().collect();
        if let Some(first) = parts.first().and_then(|p| p.parse::<usize>().ok()) {
            limit = Some(first);
            if parts.len() >= 3 && parts[1].eq_ignore_ascii_case("OFFSET") {
                if let Ok(off) = parts[2].parse::<usize>() {
                    offset = Some(off);
                }
            }
            cur = before.trim();
        }
    }
    (cur, limit, offset)
}

/// Rewrite IoTDB-specific query syntax (bare duration literals like `5s`, `100ms` and
/// `CAST(... AS INT32/INT64/STRING/TEXT)`) into DataFusion-compatible SQL.
pub(crate) fn rewrite_iotdb_query_sql(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n + 16);
    let mut i = 0;

    while i < n {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            let lit_start = i;
            i += 1;
            while i < n {
                if bytes[i] == q {
                    i += 1;
                    if i < n && bytes[i] == q {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&raw[lit_start..i]);
            continue;
        }
        if b == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            let c_start = i;
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            out.push_str(&raw[c_start..i]);
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            let c_start = i;
            i += 2;
            while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(n);
            out.push_str(&raw[c_start..i]);
            continue;
        }

        // Bare duration literal: e.g. `5s`, `100ms`, `1m`, `1h`, `1d`
        let prev = out.as_bytes().last().copied();
        let at_boundary = prev.is_none_or(|c| !c.is_ascii_alphanumeric() && c != b'_' && c != b'.');
        if b.is_ascii_digit() && at_boundary {
            if let Some(end) = match_duration_lit(bytes, i) {
                out.push('\'');
                out.push_str(&raw[i..end]);
                out.push('\'');
                i = end;
                continue;
            }
        }

        // Rewrite IoTDB CAST target type keywords (INT32 -> INT, INT64 -> BIGINT, STRING/TEXT -> VARCHAR)
        if b.is_ascii_alphabetic() && at_boundary {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &raw[start..i];
            let prev_trimmed = out.trim_end();
            let prev_bytes = prev_trimmed.as_bytes();
            let after_as = prev_bytes.len() >= 2
                && prev_bytes[prev_bytes.len() - 2..].eq_ignore_ascii_case(b"AS")
                && (prev_bytes.len() == 2
                    || !prev_bytes[prev_bytes.len() - 3].is_ascii_alphanumeric());
            if after_as {
                match word.to_ascii_uppercase().as_str() {
                    "INT32" => out.push_str("INT"),
                    "INT64" => out.push_str("BIGINT"),
                    "STRING" | "TEXT" => out.push_str("VARCHAR"),
                    _ => out.push_str(word),
                }
            } else {
                out.push_str(word);
            }
            continue;
        }

        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn match_duration_lit(bytes: &[u8], start: usize) -> Option<usize> {
    let n = bytes.len();
    let mut i = start;
    let mut matched = false;
    while i < n && bytes[i].is_ascii_digit() {
        while i < n && bytes[i].is_ascii_digit() {
            i += 1;
        }
        let rem = &bytes[i..];
        let ulen = if rem.len() >= 2
            && (rem[..2].eq_ignore_ascii_case(b"mo")
                || rem[..2].eq_ignore_ascii_case(b"ms")
                || rem[..2].eq_ignore_ascii_case(b"us")
                || rem[..2].eq_ignore_ascii_case(b"ns"))
        {
            2
        } else if !rem.is_empty()
            && matches!(
                rem[0].to_ascii_lowercase(),
                b'y' | b'w' | b'd' | b'h' | b'm' | b's'
            )
        {
            1
        } else {
            return None;
        };
        i += ulen;
        matched = true;
    }
    if matched && (i == n || (!bytes[i].is_ascii_alphanumeric() && bytes[i] != b'_')) {
        Some(i)
    } else {
        None
    }
}

fn record_batches_to_result_set(
    schema: &arrow_schema::Schema,
    batches: &[RecordBatch],
) -> Result<QueryResultSet> {
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut columns = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let ts_dt = arrow_field_to_ts_data_type(field);
        let mut values = Vec::with_capacity(total_rows);
        for batch in batches {
            let arr = batch.column(col_idx);
            append_arrow_array(arr.as_ref(), ts_dt, &mut values)?;
        }
        columns.push(QueryResultColumn {
            name: field.name().clone(),
            data_type: ts_dt,
            values,
        });
    }

    Ok(QueryResultSet {
        columns,
        row_count: total_rows,
    })
}

fn arrow_field_to_ts_data_type(field: &Field) -> TSDataType {
    let tag = field
        .metadata()
        .get(IOTDB_TYPE_META_KEY)
        .map(|s| s.as_str());
    match field.data_type() {
        DataType::Boolean => TSDataType::Boolean,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::UInt8 | DataType::UInt16 => {
            if tag == Some("DATE") {
                TSDataType::Date
            } else {
                TSDataType::Int32
            }
        }
        DataType::Date32 | DataType::Date64 => TSDataType::Date,
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => {
            if tag == Some("TIMESTAMP") {
                TSDataType::Timestamp
            } else {
                TSDataType::Int64
            }
        }
        DataType::Float32 => TSDataType::Float,
        DataType::Float64 | DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => {
            TSDataType::Double
        }
        DataType::Timestamp(_, _) => TSDataType::Timestamp,
        DataType::Binary | DataType::LargeBinary => TSDataType::Blob,
        DataType::Null => TSDataType::Text,
        _ => {
            if tag == Some("TEXT") {
                TSDataType::Text
            } else {
                TSDataType::String
            }
        }
    }
}

fn append_arrow_array(
    arr: &dyn Array,
    ts_dt: TSDataType,
    out: &mut Vec<Option<TsValue>>,
) -> Result<()> {
    let n = arr.len();
    match arr.data_type() {
        DataType::Null => {
            for _ in 0..n {
                out.push(None);
            }
        }
        DataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Boolean(a.value(i))));
            }
        }
        DataType::Int8 => {
            let a = arr.as_any().downcast_ref::<Int8Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Int32(a.value(i) as i32)));
            }
        }
        DataType::Int16 => {
            let a = arr.as_any().downcast_ref::<Int16Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Int32(a.value(i) as i32)));
            }
        }
        DataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..n {
                if a.is_null(i) {
                    out.push(None);
                } else if ts_dt == TSDataType::Date {
                    out.push(Some(TsValue::Date(a.value(i))));
                } else {
                    out.push(Some(TsValue::Int32(a.value(i))));
                }
            }
        }
        DataType::UInt8 => {
            let a = arr.as_any().downcast_ref::<UInt8Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Int32(a.value(i) as i32)));
            }
        }
        DataType::UInt16 => {
            let a = arr.as_any().downcast_ref::<UInt16Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Int32(a.value(i) as i32)));
            }
        }
        DataType::UInt32 => {
            let a = arr.as_any().downcast_ref::<UInt32Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Int64(a.value(i) as i64)));
            }
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..n {
                if a.is_null(i) {
                    out.push(None);
                } else if ts_dt == TSDataType::Timestamp {
                    out.push(Some(TsValue::Timestamp(a.value(i))));
                } else {
                    out.push(Some(TsValue::Int64(a.value(i))));
                }
            }
        }
        DataType::UInt64 => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Int64(a.value(i) as i64)));
            }
        }
        DataType::Date32 => {
            let a = arr.as_any().downcast_ref::<Date32Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Date(a.value(i))));
            }
        }
        DataType::Date64 => {
            let a = arr.as_any().downcast_ref::<Date64Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Date((a.value(i) / 86_400_000) as i32)));
            }
        }
        DataType::Timestamp(unit, _) => match unit {
            TimeUnit::Second => {
                let a = arr.as_any().downcast_ref::<TimestampSecondArray>().unwrap();
                for i in 0..n {
                    out.push(
                        (!a.is_null(i))
                            .then(|| TsValue::Timestamp(a.value(i).saturating_mul(1000))),
                    );
                }
            }
            TimeUnit::Millisecond => {
                let a = arr
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .unwrap();
                for i in 0..n {
                    out.push((!a.is_null(i)).then(|| TsValue::Timestamp(a.value(i))));
                }
            }
            TimeUnit::Microsecond => {
                let a = arr
                    .as_any()
                    .downcast_ref::<TimestampMicrosecondArray>()
                    .unwrap();
                for i in 0..n {
                    out.push((!a.is_null(i)).then(|| TsValue::Timestamp(a.value(i) / 1_000)));
                }
            }
            TimeUnit::Nanosecond => {
                let a = arr
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .unwrap();
                for i in 0..n {
                    out.push((!a.is_null(i)).then(|| TsValue::Timestamp(a.value(i) / 1_000_000)));
                }
            }
        },
        DataType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Float(a.value(i))));
            }
        }
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Double(a.value(i))));
            }
        }
        DataType::Decimal128(_, scale) => {
            let a = arr.as_any().downcast_ref::<Decimal128Array>().unwrap();
            let div = 10_f64.powi(*scale as i32);
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Double(a.value(i) as f64 / div)));
            }
        }
        DataType::Utf8 => {
            let a = arr.as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..n {
                if a.is_null(i) {
                    out.push(None);
                } else {
                    let bin = Binary::from(a.value(i));
                    out.push(Some(if ts_dt == TSDataType::Text {
                        TsValue::Text(bin)
                    } else {
                        TsValue::String(bin)
                    }));
                }
            }
        }
        DataType::LargeUtf8 => {
            let a = arr.as_any().downcast_ref::<LargeStringArray>().unwrap();
            for i in 0..n {
                if a.is_null(i) {
                    out.push(None);
                } else {
                    out.push(Some(TsValue::String(Binary::from(a.value(i)))));
                }
            }
        }
        DataType::Utf8View => {
            let a = arr.as_any().downcast_ref::<StringViewArray>().unwrap();
            for i in 0..n {
                if a.is_null(i) {
                    out.push(None);
                } else {
                    out.push(Some(TsValue::String(Binary::from(a.value(i)))));
                }
            }
        }
        DataType::Binary => {
            let a = arr.as_any().downcast_ref::<BinaryArray>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Blob(Binary::new(a.value(i).to_vec()))));
            }
        }
        DataType::LargeBinary => {
            let a = arr.as_any().downcast_ref::<LargeBinaryArray>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Blob(Binary::new(a.value(i).to_vec()))));
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported Arrow output type in query result: {other:?}"),
            ));
        }
    }
    Ok(())
}

/// Detects simple single-table `SELECT ... FROM <tbl> [WHERE ...] ORDER BY time DESC [LIMIT n [OFFSET m]]`
/// queries without `GROUP BY`, `HAVING`, `DISTINCT`, `JOIN`, or aggregate/window expressions,
/// returning `(table_name, per_device_limit)` for reverse-time scan pushdown.
fn detect_simple_time_desc_top_k(sql: &str) -> Option<(String, Option<usize>)> {
    let stmts = SpParser::parse_sql(&GenericDialect {}, sql).ok()?;
    let SpStatement::Query(q) = stmts.first()? else {
        return None;
    };
    if q.with.is_some() {
        return None;
    }
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return None;
    };
    if sel.distinct.is_some() || sel.having.is_some() || sel.qualify.is_some() {
        return None;
    }
    match &sel.group_by {
        GroupByExpr::Expressions(v, _) if v.is_empty() => {}
        _ => return None,
    }
    if sel.from.len() != 1 || !sel.from[0].joins.is_empty() {
        return None;
    }
    let TableFactor::Table { name, .. } = &sel.from[0].relation else {
        return None;
    };
    // Ensure projection does not contain aggregate or window functions (simple scan only).
    for item in &sel.projection {
        let s = item.to_string().to_ascii_uppercase();
        if s.contains('(') {
            return None;
        }
    }
    // Check `ORDER BY time DESC` as the primary sort key.
    let order_by = q.order_by.as_ref()?;
    let OrderByKind::Expressions(ref ob_exprs) = order_by.kind else {
        return None;
    };
    let first_ob = ob_exprs.first()?;
    if first_ob.options.asc != Some(false) {
        return None;
    }
    let is_time_col = match &first_ob.expr {
        SpExpr::Identifier(id) => id.value.eq_ignore_ascii_case("time"),
        SpExpr::CompoundIdentifier(ids) => ids
            .last()
            .is_some_and(|id| id.value.eq_ignore_ascii_case("time")),
        _ => false,
    };
    if !is_time_col {
        return None;
    }

    let limit_n = q.limit.as_ref().and_then(|e| match e {
        SpExpr::Value(v) => match &v.value {
            SpValue::Number(n, _) => n.parse::<usize>().ok(),
            _ => None,
        },
        _ => None,
    });
    let offset_m = q
        .offset
        .as_ref()
        .and_then(|o| match &o.value {
            SpExpr::Value(v) => match &v.value {
                SpValue::Number(n, _) => n.parse::<usize>().ok(),
                _ => None,
            },
            _ => None,
        })
        .unwrap_or(0);
    let per_dev = limit_n.map(|l| l.saturating_add(offset_m));
    let raw_tbl = name.to_string().replace(['"', '`'], "");
    Some((raw_tbl, per_dev))
}

fn sql_contains_tvf_or_asof(sql: &str) -> bool {
    let up = sql.to_ascii_uppercase();
    up.contains(" ASOF ")
        || up.contains(" ASOF(")
        || up.contains("TABLE(")
        || up.contains("READ_TSFILE(")
        || up.contains("FORECAST(")
}

fn df_err(e: datafusion::error::DataFusionError) -> IoTDBError {
    let msg = e.to_string();
    let code = if msg.contains("table '") && msg.contains("not found") {
        TSStatusCode::TableNotExists
    } else if msg.contains("No field named") || msg.contains("FieldNotFound") {
        TSStatusCode::ColumnNotExists
    } else if msg.contains("SQL error:") || msg.contains("ParserError") {
        TSStatusCode::SqlParseError
    } else if msg.contains("Invalid function") || msg.contains("Cannot coerce") {
        TSStatusCode::SemanticError
    } else {
        TSStatusCode::ExecuteStatementError
    };
    IoTDBError::status(code, msg)
}
