// Ported from Apache IoTDB 2.0.12 Table-Model ASOF JOIN:
// - iotdb-core/relational-grammar/src/main/antlr4/org/apache/iotdb/db/relational/grammar/sql/RelationalSql.g4
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/process/join/merge/AsofMergeSortJoinOperator.java

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float32Builder, Float64Builder, Int32Builder, Int64Builder,
    StringBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampMillisecondArray,
    UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use iotdb_common::{IoTDBError, Result, TSStatusCode};

use crate::engine::rewrite_iotdb_query_sql;
use crate::tvf::parse_duration_ms;

/// Comparison operator for the ASOF time-inequality predicate (normalized as `left_time <op> right_time`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsofOp {
    /// `left.time >= right.time` (latest right row at or before left time)
    Ge,
    /// `left.time > right.time` (latest right row strictly before left time)
    Gt,
    /// `left.time <= right.time` (earliest right row at or after left time)
    Le,
    /// `left.time < right.time` (earliest right row strictly after left time)
    Lt,
}

impl AsofOp {
    fn flip(self) -> Self {
        match self {
            Self::Ge => Self::Le,
            Self::Gt => Self::Lt,
            Self::Le => Self::Ge,
            Self::Lt => Self::Gt,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ge => ">=",
            Self::Gt => ">",
            Self::Le => "<=",
            Self::Lt => "<",
        }
    }
}

/// Runtime execution metrics recorded by one `AsofJoinExec` evaluation (surfaced in `EXPLAIN ANALYZE`).
#[derive(Debug, Clone)]
pub struct AsofJoinMetrics {
    pub join_type: &'static str,
    pub op: &'static str,
    pub tolerance_ms: Option<i64>,
    pub left_rows: usize,
    pub right_rows: usize,
    pub output_rows: usize,
    pub elapsed: Duration,
}

impl AsofJoinMetrics {
    /// Format metrics in DataFusion-compatible operator line syntax.
    pub fn format_plan_line(&self) -> String {
        let tol = match self.tolerance_ms {
            Some(ms) => format!("{ms}ms"),
            None => "none".to_string(),
        };
        format!(
            "AsofJoinExec: type={}, op={}, tolerance={}, metrics=[left_rows={}, right_rows={}, output_rows={}, elapsed_compute={:.3}ms]",
            self.join_type,
            self.op,
            tol,
            self.left_rows,
            self.right_rows,
            self.output_rows,
            self.elapsed.as_secs_f64() * 1000.0
        )
    }
}

#[derive(Debug, Clone)]
struct ParsedAsofJoin {
    /// Byte span in `sql` covering `<left_rel> ASOF ... JOIN <right_rel> ON <cond> [WITHIN ...]`.
    replace_start: usize,
    replace_end: usize,
    left_source: String,
    left_alias: String,
    left_raw_name: Option<String>,
    right_source: String,
    right_alias: String,
    right_raw_name: Option<String>,
    is_left_join: bool,
    tolerance_ms: Option<i64>,
    on_expr: String,
}

#[derive(Debug, Clone)]
struct ColumnRef {
    qualifier: Option<String>,
    column: String,
}

#[derive(Debug, Clone)]
struct ParsedOnPredicates {
    /// Equi-join column pairs `(left_col, right_col)`.
    equi_pairs: Vec<(String, String)>,
    /// Normalized time inequality `(left_time_col, op, right_time_col)`.
    time_pred: (String, AsofOp, String),
    /// Optional tolerance extracted from `WITHIN` or inline `ABS(l.t - r.t) <= tol`.
    inline_tolerance_ms: Option<i64>,
}

/// Detect, execute via $O(N+M)$ sort-merge two-pointer join, and rewrite all `ASOF JOIN` clauses in `sql`.
///
/// Registers each materialized join result as a temporary `MemTable` (`__iotdb_asof_<i>`) inside `ctx`
/// and rewrites qualified column references (`left_alias.col`, `right_alias.col`) so DataFusion executes
/// outer `SELECT`, `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, and `LIMIT` seamlessly.
pub async fn resolve_and_rewrite_asof_joins(
    ctx: &SessionContext,
    sql: &str,
    temp_counter: &mut usize,
) -> Result<(String, Vec<AsofJoinMetrics>)> {
    let mut current = sql.to_string();
    let mut all_metrics = Vec::new();

    for _ in 0..16 {
        let Some(parsed) = find_first_asof_join(&current)? else {
            return Ok((current, all_metrics));
        };

        let left_sql = relation_to_select_sql(&parsed.left_source);
        let right_sql = relation_to_select_sql(&parsed.right_source);

        let left_df = ctx
            .sql(&rewrite_iotdb_query_sql(&left_sql))
            .await
            .map_err(asof_df_err)?;
        let left_schema = Arc::new(left_df.schema().as_arrow().clone());
        let left_batches = left_df.collect().await.map_err(asof_df_err)?;
        let left_batch = concat_batches(&left_schema, &left_batches)?;

        let right_df = ctx
            .sql(&rewrite_iotdb_query_sql(&right_sql))
            .await
            .map_err(asof_df_err)?;
        let right_schema = Arc::new(right_df.schema().as_arrow().clone());
        let right_batches = right_df.collect().await.map_err(asof_df_err)?;
        let right_batch = concat_batches(&right_schema, &right_batches)?;

        let on_preds = parse_on_clause(
            &parsed.on_expr,
            &parsed.left_alias,
            parsed.left_raw_name.as_deref(),
            &parsed.right_alias,
            parsed.right_raw_name.as_deref(),
            &left_schema,
            &right_schema,
        )?;
        let tolerance_ms = parsed.tolerance_ms.or(on_preds.inline_tolerance_ms);
        if let Some(tol) = tolerance_ms {
            if tol < 0 {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("ASOF JOIN tolerance must be >= 0, got {tol}ms"),
                ));
            }
        }

        let (out_schema, left_col_map, right_col_map) =
            build_joined_schema(&left_schema, &right_schema, &parsed.right_alias);

        let (joined_batch, metrics) = execute_asof_join_batch(
            &left_batch,
            &right_batch,
            Arc::clone(&out_schema),
            &on_preds.equi_pairs,
            &on_preds.time_pred,
            parsed.is_left_join,
            tolerance_ms,
        )?;
        all_metrics.push(metrics);

        let temp_name = format!("__iotdb_asof_{}", *temp_counter);
        *temp_counter += 1;
        let mem = MemTable::try_new(out_schema, vec![vec![joined_batch]]).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("failed to materialize ASOF JOIN table '{temp_name}': {e}"),
            )
        })?;
        ctx.register_table(&temp_name, Arc::new(mem)).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("failed to register ASOF JOIN table '{temp_name}': {e}"),
            )
        })?;

        // Splice temp table name in place of `<left> ASOF ... JOIN <right> ON ... [WITHIN ...]`.
        let mut spliced = String::with_capacity(current.len() + 64);
        spliced.push_str(&current[..parsed.replace_start]);
        spliced.push_str(&temp_name);
        let tail = &current[parsed.replace_end..];
        if !tail.is_empty()
            && !tail.starts_with(|c: char| c.is_ascii_whitespace() || matches!(c, ')' | ';' | ','))
        {
            spliced.push(' ');
        }
        spliced.push_str(tail);

        // Rewrite qualified references (`left_alias.col`, `right_alias.col`, and table names if distinct).
        let mut left_quals = vec![parsed.left_alias.clone()];
        if let Some(ref raw) = parsed.left_raw_name {
            if !raw.eq_ignore_ascii_case(&parsed.left_alias) {
                left_quals.push(raw.clone());
            }
        }
        let mut right_quals = vec![parsed.right_alias.clone()];
        if let Some(ref raw) = parsed.right_raw_name {
            if !raw.eq_ignore_ascii_case(&parsed.right_alias) {
                right_quals.push(raw.clone());
            }
        }
        current = rewrite_qualified_refs(
            &spliced,
            &temp_name,
            &left_quals,
            &left_col_map,
            &right_quals,
            &right_col_map,
        );
    }

    Err(IoTDBError::status(
        TSStatusCode::SemanticError,
        "exceeded maximum chained ASOF JOIN depth (16)",
    ))
}

fn relation_to_select_sql(source: &str) -> String {
    let trimmed = source.trim();
    if trimmed.starts_with('(') {
        format!("SELECT * FROM {trimmed} AS __asof_sub")
    } else {
        format!("SELECT * FROM {trimmed}")
    }
}

type ColumnNameMapping = Vec<(String, String)>;

fn build_joined_schema(
    left: &SchemaRef,
    right: &SchemaRef,
    right_alias: &str,
) -> (SchemaRef, ColumnNameMapping, ColumnNameMapping) {
    let mut fields = Vec::with_capacity(left.fields().len() + right.fields().len());
    let mut used_lower: HashSet<String> = HashSet::new();
    let mut left_map = Vec::with_capacity(left.fields().len());
    let mut right_map = Vec::with_capacity(right.fields().len());

    for f in left.fields() {
        let name = f.name().clone();
        used_lower.insert(name.to_ascii_lowercase());
        left_map.push((name.clone(), name.clone()));
        fields.push(f.as_ref().clone());
    }

    let prefix = right_alias
        .trim_matches('"')
        .trim_matches('`')
        .to_ascii_lowercase();
    for f in right.fields() {
        let orig = f.name().clone();
        let out_name = if !used_lower.contains(&orig.to_ascii_lowercase()) {
            orig.clone()
        } else {
            let mut candidate = format!("{prefix}_{orig}");
            let mut suffix = 1usize;
            while used_lower.contains(&candidate.to_ascii_lowercase()) {
                candidate = format!("{prefix}_{orig}_{suffix}");
                suffix += 1;
            }
            candidate
        };
        used_lower.insert(out_name.to_ascii_lowercase());
        right_map.push((orig, out_name.clone()));
        // Right side must be nullable for ASOF LEFT JOIN unmatched rows.
        let right_field =
            Field::new(&out_name, f.data_type().clone(), true).with_metadata(f.metadata().clone());
        fields.push(right_field);
    }

    (Arc::new(Schema::new(fields)), left_map, right_map)
}

/// Core $O(N + M)$ sort-merge two-pointer ASOF JOIN over Arrow `RecordBatch`es.
fn execute_asof_join_batch(
    left: &RecordBatch,
    right: &RecordBatch,
    out_schema: SchemaRef,
    equi_pairs: &[(String, String)],
    time_pred: &(String, AsofOp, String),
    is_left_join: bool,
    tolerance_ms: Option<i64>,
) -> Result<(RecordBatch, AsofJoinMetrics)> {
    let started = Instant::now();
    let left_rows = left.num_rows();
    let right_rows = right.num_rows();

    let (ref l_time_name, op, ref r_time_name) = *time_pred;
    let l_time_idx = find_col_idx(&left.schema(), l_time_name)?;
    let r_time_idx = find_col_idx(&right.schema(), r_time_name)?;

    let mut eq_indices = Vec::with_capacity(equi_pairs.len());
    for (lc, rc) in equi_pairs {
        eq_indices.push((
            find_col_idx(&left.schema(), lc)?,
            find_col_idx(&right.schema(), rc)?,
        ));
    }

    let l_times = extract_timestamps(left.column(l_time_idx).as_ref())?;
    let r_times = extract_timestamps(right.column(r_time_idx).as_ref())?;

    // Partition right rows by non-null equi-keys and sort each partition by (right_time, row_idx).
    let mut right_parts: BTreeMap<Vec<String>, Vec<(i64, usize)>> = BTreeMap::new();
    for (ri, &rt_opt) in r_times.iter().enumerate() {
        let Some(rt) = rt_opt else {
            continue;
        };
        let Some(key) = extract_equi_key(right, ri, &eq_indices, false) else {
            continue;
        };
        right_parts.entry(key).or_default().push((rt, ri));
    }
    for rows in right_parts.values_mut() {
        rows.sort_unstable_by_key(|&(t, ri)| (t, ri));
    }

    // Partition left rows by equi-key; rows with NULL equi-key or NULL left_time cannot match.
    let mut left_parts: BTreeMap<Vec<String>, Vec<(i64, usize)>> = BTreeMap::new();
    let mut matched_pairs: Vec<(usize, Option<usize>)> = Vec::with_capacity(left_rows);

    for (li, &lt_opt) in l_times.iter().enumerate() {
        let Some(lt) = lt_opt else {
            if is_left_join {
                matched_pairs.push((li, None));
            }
            continue;
        };
        let Some(key) = extract_equi_key(left, li, &eq_indices, true) else {
            if is_left_join {
                matched_pairs.push((li, None));
            }
            continue;
        };
        left_parts.entry(key).or_default().push((lt, li));
    }

    // O(N + M) two-pointer sort-merge per partition.
    for (key, mut l_part) in left_parts {
        l_part.sort_unstable_by_key(|&(t, li)| (t, li));
        let Some(r_part) = right_parts.get(&key) else {
            if is_left_join {
                for &(_, li) in &l_part {
                    matched_pairs.push((li, None));
                }
            }
            continue;
        };

        let m = r_part.len();
        let mut j = 0usize;

        match op {
            AsofOp::Ge => {
                // Largest r_time <= l_time within tolerance (l_time - r_time <= tol).
                for &(lt, li) in &l_part {
                    while j < m && r_part[j].0 <= lt {
                        j += 1;
                    }
                    let matched = if j > 0 {
                        let (rt, ri) = r_part[j - 1];
                        let delta = lt.saturating_sub(rt);
                        tolerance_ms.is_none_or(|tol| delta <= tol).then_some(ri)
                    } else {
                        None
                    };
                    if matched.is_some() || is_left_join {
                        matched_pairs.push((li, matched));
                    }
                }
            }
            AsofOp::Gt => {
                // Largest r_time < l_time within tolerance (l_time - r_time <= tol).
                for &(lt, li) in &l_part {
                    while j < m && r_part[j].0 < lt {
                        j += 1;
                    }
                    let matched = if j > 0 {
                        let (rt, ri) = r_part[j - 1];
                        let delta = lt.saturating_sub(rt);
                        tolerance_ms.is_none_or(|tol| delta <= tol).then_some(ri)
                    } else {
                        None
                    };
                    if matched.is_some() || is_left_join {
                        matched_pairs.push((li, matched));
                    }
                }
            }
            AsofOp::Le => {
                // Smallest r_time >= l_time within tolerance (r_time - l_time <= tol).
                for &(lt, li) in &l_part {
                    while j < m && r_part[j].0 < lt {
                        j += 1;
                    }
                    let matched = if j < m {
                        let (rt, ri) = r_part[j];
                        let delta = rt.saturating_sub(lt);
                        tolerance_ms.is_none_or(|tol| delta <= tol).then_some(ri)
                    } else {
                        None
                    };
                    if matched.is_some() || is_left_join {
                        matched_pairs.push((li, matched));
                    }
                }
            }
            AsofOp::Lt => {
                // Smallest r_time > l_time within tolerance (r_time - l_time <= tol).
                for &(lt, li) in &l_part {
                    while j < m && r_part[j].0 <= lt {
                        j += 1;
                    }
                    let matched = if j < m {
                        let (rt, ri) = r_part[j];
                        let delta = rt.saturating_sub(lt);
                        tolerance_ms.is_none_or(|tol| delta <= tol).then_some(ri)
                    } else {
                        None
                    };
                    if matched.is_some() || is_left_join {
                        matched_pairs.push((li, matched));
                    }
                }
            }
        }
    }

    // Preserve deterministic left input row ordering.
    matched_pairs.sort_unstable_by_key(|&(li, _)| li);

    let output_rows = matched_pairs.len();
    let left_indices: Vec<Option<usize>> = matched_pairs.iter().map(|&(li, _)| Some(li)).collect();
    let right_indices: Vec<Option<usize>> = matched_pairs.iter().map(|&(_, ri)| ri).collect();

    let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(left.num_columns() + right.num_columns());
    for ci in 0..left.num_columns() {
        out_cols.push(take_array_nullable(
            left.column(ci).as_ref(),
            &left_indices,
        )?);
    }
    for ci in 0..right.num_columns() {
        out_cols.push(take_array_nullable(
            right.column(ci).as_ref(),
            &right_indices,
        )?);
    }

    let batch = RecordBatch::try_new(out_schema, out_cols)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;

    let metrics = AsofJoinMetrics {
        join_type: if is_left_join { "LEFT" } else { "INNER" },
        op: op.as_str(),
        tolerance_ms,
        left_rows,
        right_rows,
        output_rows,
        elapsed: started.elapsed(),
    };
    Ok((batch, metrics))
}

fn extract_equi_key(
    batch: &RecordBatch,
    row_idx: usize,
    eq_indices: &[(usize, usize)],
    is_left: bool,
) -> Option<Vec<String>> {
    if eq_indices.is_empty() {
        return Some(Vec::new());
    }
    let mut key = Vec::with_capacity(eq_indices.len());
    for &(l_ci, r_ci) in eq_indices {
        let ci = if is_left { l_ci } else { r_ci };
        let v = array_key_string(batch.column(ci).as_ref(), row_idx)?;
        key.push(v);
    }
    Some(key)
}

// ===========================================================================
// SQL ASOF JOIN Pre-Parser & Qualified Reference Rewriter
// ===========================================================================

fn find_first_asof_join(sql: &str) -> Result<Option<ParsedAsofJoin>> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;

    while i < n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            i += 1;
            continue;
        }

        if i + 4 <= n
            && bytes[i..i + 4].eq_ignore_ascii_case(b"FROM")
            && is_word_boundary(bytes, i, 4)
        {
            let rel_start = skip_ws(bytes, i + 4);
            if let Some(parsed) = try_parse_asof_after_from(sql, rel_start)? {
                return Ok(Some(parsed));
            }
            i += 4;
            continue;
        }
        i += 1;
    }

    Ok(None)
}

fn try_parse_asof_after_from(sql: &str, rel_start: usize) -> Result<Option<ParsedAsofJoin>> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    if rel_start >= n {
        return Ok(None);
    }

    // 1. Parse left relation + optional alias.
    let Some((left_source, left_raw_name, left_alias, after_left)) =
        parse_table_factor(sql, rel_start)
    else {
        return Ok(None);
    };

    let mut pos = skip_ws(bytes, after_left);
    let mut is_left_join = false;
    let mut saw_asof = false;
    let mut tolerance_ms = None;

    // Support both `ASOF [(TOLERANCE ...)] [LEFT|INNER] JOIN` and `[LEFT|INNER] ASOF [(TOLERANCE ...)] JOIN`.
    if let Some(after_kw) = match_kw(sql, pos, "LEFT") {
        let next = skip_ws(bytes, after_kw);
        let next = match_kw(sql, next, "OUTER")
            .map(|p| skip_ws(bytes, p))
            .unwrap_or(next);
        if let Some(after_asof) = match_kw(sql, next, "ASOF") {
            is_left_join = true;
            saw_asof = true;
            pos = skip_ws(bytes, after_asof);
        }
    } else if let Some(after_kw) = match_kw(sql, pos, "INNER") {
        let next = skip_ws(bytes, after_kw);
        if let Some(after_asof) = match_kw(sql, next, "ASOF") {
            saw_asof = true;
            pos = skip_ws(bytes, after_asof);
        }
    } else if let Some(after_asof) = match_kw(sql, pos, "ASOF") {
        saw_asof = true;
        pos = skip_ws(bytes, after_asof);
    }

    if !saw_asof {
        return Ok(None);
    }

    // Optional `(TOLERANCE <duration_or_ms>)` right after `ASOF`.
    if pos < n && bytes[pos] == b'(' {
        let close = find_matching_paren(sql, pos).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SqlParseError,
                "unterminated ASOF(...) tolerance clause",
            )
        })?;
        let inner = sql[pos + 1..close].trim();
        let tol_str = if let Some(after_tol) = match_kw(inner, 0, "TOLERANCE") {
            inner[after_tol..].trim()
        } else {
            inner
        };
        tolerance_ms = Some(parse_duration_ms(tol_str)?);
        pos = skip_ws(bytes, close + 1);
    }

    // Optional `LEFT [OUTER]` or `INNER` after `ASOF [(TOLERANCE ...)]`.
    if let Some(after_left_kw) = match_kw(sql, pos, "LEFT") {
        is_left_join = true;
        pos = skip_ws(bytes, after_left_kw);
        if let Some(after_outer) = match_kw(sql, pos, "OUTER") {
            pos = skip_ws(bytes, after_outer);
        }
    } else if let Some(after_inner_kw) = match_kw(sql, pos, "INNER") {
        pos = skip_ws(bytes, after_inner_kw);
    }

    let Some(after_join) = match_kw(sql, pos, "JOIN") else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected JOIN keyword after ASOF",
        ));
    };
    pos = skip_ws(bytes, after_join);

    // 2. Parse right relation + optional alias.
    let Some((right_source, right_raw_name, right_alias, after_right)) =
        parse_table_factor(sql, pos)
    else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected right table or subquery after ASOF JOIN",
        ));
    };
    pos = skip_ws(bytes, after_right);

    // 3. Parse `ON <predicate> [WITHIN <duration>]` up to the next clause boundary.
    let Some(after_on) = match_kw(sql, pos, "ON") else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "ASOF JOIN requires an ON clause with a time comparison predicate",
        ));
    };
    let on_start = skip_ws(bytes, after_on);
    let on_end = find_clause_end(sql, on_start);
    let raw_on = sql[on_start..on_end].trim();
    if raw_on.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "empty ON clause in ASOF JOIN",
        ));
    }

    let (on_expr, within_tol) = extract_trailing_within(raw_on)?;
    let final_tol = tolerance_ms.or(within_tol);

    Ok(Some(ParsedAsofJoin {
        replace_start: rel_start,
        replace_end: on_end,
        left_source,
        left_alias,
        left_raw_name,
        right_source,
        right_alias,
        right_raw_name,
        is_left_join,
        tolerance_ms: final_tol,
        on_expr: on_expr.to_string(),
    }))
}

fn parse_table_factor(sql: &str, start: usize) -> Option<(String, Option<String>, String, usize)> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    if start >= n {
        return None;
    }

    let (source, raw_name, mut pos) = if bytes[start] == b'(' {
        let close = find_matching_paren(sql, start)?;
        (sql[start..=close].to_string(), None, close + 1)
    } else {
        let (first, p1) = read_ident_or_quoted(sql, start)?;
        if p1 < n && bytes[p1] == b'.' {
            let (second, p2) = read_ident_or_quoted(sql, p1 + 1)?;
            let full = sql[start..p2].to_string();
            (full, Some(second.to_string()), p2)
        } else {
            (sql[start..p1].to_string(), Some(first.to_string()), p1)
        }
    };

    pos = skip_ws(bytes, pos);
    let mut alias = raw_name.clone().unwrap_or_else(|| "__sub".to_string());

    // Optional `[AS] <alias>` (do not consume SQL clause/join keywords as an alias!).
    if let Some(after_as) = match_kw(sql, pos, "AS") {
        let p = skip_ws(bytes, after_as);
        if let Some((a, next_p)) = read_ident_or_quoted(sql, p) {
            alias = a.to_string();
            pos = next_p;
        }
    } else if let Some((cand, next_p)) = read_ident_or_quoted(sql, pos) {
        if !is_join_or_clause_keyword(cand) {
            alias = cand.to_string();
            pos = next_p;
        }
    }

    Some((source, raw_name, alias, pos))
}

fn is_join_or_clause_keyword(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "ASOF"
            | "JOIN"
            | "LEFT"
            | "RIGHT"
            | "INNER"
            | "OUTER"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "ON"
            | "USING"
            | "WHERE"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "FILL"
            | "WITHIN"
    )
}

fn find_clause_end(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = start;
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;

    const STOP_WORDS: &[&str] = &[
        "WHERE",
        "GROUP",
        "HAVING",
        "ORDER",
        "LIMIT",
        "OFFSET",
        "UNION",
        "INTERSECT",
        "EXCEPT",
        "FILL",
        "ASOF",
        "JOIN",
        "LEFT",
        "RIGHT",
        "INNER",
        "CROSS",
        "FULL",
    ];

    while i < n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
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
                if depth == 0 {
                    return i;
                }
                depth -= 1;
                i += 1;
            }
            b';' if depth == 0 => return i,
            _ => {
                if depth == 0 {
                    for &kw in STOP_WORDS {
                        if match_kw(sql, i, kw).is_some() {
                            return i;
                        }
                    }
                }
                i += 1;
            }
        }
    }
    n
}

fn extract_trailing_within(raw_on: &str) -> Result<(&str, Option<i64>)> {
    let bytes = raw_on.as_bytes();
    let n = bytes.len();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0 => {
                if let Some(after_within) = match_kw(raw_on, i, "WITHIN") {
                    let before = raw_on[..i].trim();
                    let tol_raw = raw_on[after_within..].trim();
                    let tol_ms = parse_duration_ms(tol_raw)?;
                    return Ok((before, Some(tol_ms)));
                }
            }
            _ => {}
        }
        i += 1;
    }
    Ok((raw_on, None))
}

fn parse_on_clause(
    on_expr: &str,
    left_alias: &str,
    left_raw_name: Option<&str>,
    right_alias: &str,
    right_raw_name: Option<&str>,
    left_schema: &SchemaRef,
    right_schema: &SchemaRef,
) -> Result<ParsedOnPredicates> {
    let parts = split_top_level_and(on_expr);
    let mut equi_pairs: Vec<(String, String)> = Vec::new();
    let mut time_pred: Option<(String, AsofOp, String)> = None;
    let mut inline_tolerance_ms: Option<i64> = None;

    for raw_part in parts {
        let part = strip_outer_parens(raw_part.trim());
        if part.is_empty() {
            continue;
        }

        // Check for inline tolerance predicate like `ABS(l.time - r.time) <= 5000` or `l.time - r.time <= 5s`.
        if let Some(tol) = try_parse_inline_tolerance(part)? {
            inline_tolerance_ms = Some(tol);
            continue;
        }

        // Split binary comparison operator (`>=`, `<=`, `>`, `<`, `=`).
        let Some((lhs_str, op_str, rhs_str)) = split_comparison(part) else {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("unsupported predicate in ASOF JOIN ON clause: '{part}'"),
            ));
        };

        let lhs = parse_column_ref(lhs_str)?;
        let rhs = parse_column_ref(rhs_str)?;

        let (lhs_is_left, rhs_is_left) = resolve_sides(
            &lhs,
            &rhs,
            left_alias,
            left_raw_name,
            right_alias,
            right_raw_name,
            left_schema,
            right_schema,
        )?;

        if lhs_is_left == rhs_is_left {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("ASOF JOIN ON predicate '{part}' must compare left and right columns"),
            ));
        }

        match op_str {
            "=" => {
                if lhs_is_left {
                    equi_pairs.push((lhs.column, rhs.column));
                } else {
                    equi_pairs.push((rhs.column, lhs.column));
                }
            }
            ">=" | ">" | "<=" | "<" => {
                let raw_op = match op_str {
                    ">=" => AsofOp::Ge,
                    ">" => AsofOp::Gt,
                    "<=" => AsofOp::Le,
                    "<" => AsofOp::Lt,
                    _ => unreachable!(),
                };
                let normalized = if lhs_is_left {
                    (lhs.column, raw_op, rhs.column)
                } else {
                    (rhs.column, raw_op.flip(), lhs.column)
                };
                if time_pred.is_some() {
                    return Err(IoTDBError::status(
                        TSStatusCode::SemanticError,
                        "ASOF JOIN ON clause supports at most one time inequality predicate",
                    ));
                }
                time_pred = Some(normalized);
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    format!("unsupported operator '{other}' in ASOF JOIN ON clause"),
                ));
            }
        }
    }

    let time_pred = time_pred.ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::SemanticError,
            "ASOF JOIN ON clause must include a time inequality predicate (e.g. l.time >= r.time)",
        )
    })?;

    Ok(ParsedOnPredicates {
        equi_pairs,
        time_pred,
        inline_tolerance_ms,
    })
}

fn try_parse_inline_tolerance(part: &str) -> Result<Option<i64>> {
    let Some((lhs, op, rhs)) = split_comparison(part) else {
        return Ok(None);
    };
    if op != "<=" && op != "<" {
        return Ok(None);
    }
    let lhs_up = lhs.to_ascii_uppercase();
    if lhs_up.contains('-') && (lhs_up.starts_with("ABS(") || lhs.contains('.')) {
        let mut ms = parse_duration_ms(rhs)?;
        if op == "<" && ms > 0 {
            ms -= 1;
        }
        return Ok(Some(ms));
    }
    Ok(None)
}

#[allow(clippy::too_many_arguments)]
fn resolve_sides(
    lhs: &ColumnRef,
    rhs: &ColumnRef,
    left_alias: &str,
    left_raw_name: Option<&str>,
    right_alias: &str,
    right_raw_name: Option<&str>,
    left_schema: &SchemaRef,
    right_schema: &SchemaRef,
) -> Result<(bool, bool)> {
    let classify = |c: &ColumnRef| -> Option<bool> {
        if let Some(ref q) = c.qualifier {
            if q.eq_ignore_ascii_case(left_alias)
                || left_raw_name.is_some_and(|n| q.eq_ignore_ascii_case(n))
            {
                return Some(true);
            }
            if q.eq_ignore_ascii_case(right_alias)
                || right_raw_name.is_some_and(|n| q.eq_ignore_ascii_case(n))
            {
                return Some(false);
            }
            return None;
        }
        let in_left = left_schema
            .fields()
            .iter()
            .any(|f| f.name().eq_ignore_ascii_case(&c.column));
        let in_right = right_schema
            .fields()
            .iter()
            .any(|f| f.name().eq_ignore_ascii_case(&c.column));
        match (in_left, in_right) {
            (true, false) => Some(true),
            (false, true) => Some(false),
            _ => None,
        }
    };

    match (classify(lhs), classify(rhs)) {
        (Some(l), Some(r)) => Ok((l, r)),
        (Some(l), None) => Ok((l, !l)),
        (None, Some(r)) => Ok((!r, r)),
        (None, None) => Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            format!(
                "ambiguous column qualifiers in ASOF JOIN ON clause ('{}' vs '{}'); qualify with table aliases '{}' and '{}'",
                lhs.column, rhs.column, left_alias, right_alias
            ),
        )),
    }
}

fn parse_column_ref(raw: &str) -> Result<ColumnRef> {
    let trimmed = raw.trim();
    if let Some((q, c)) = trimmed.rsplit_once('.') {
        let qual = q.trim().trim_matches('"').trim_matches('`').to_string();
        let col = c.trim().trim_matches('"').trim_matches('`').to_string();
        if col.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("invalid column reference '{trimmed}'"),
            ));
        }
        Ok(ColumnRef {
            qualifier: Some(qual),
            column: col,
        })
    } else {
        let col = trimmed.trim_matches('"').trim_matches('`').to_string();
        if col.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("invalid column reference '{trimmed}'"),
            ));
        }
        Ok(ColumnRef {
            qualifier: None,
            column: col,
        })
    }
}

fn rewrite_qualified_refs(
    sql: &str,
    temp_table: &str,
    left_quals: &[String],
    left_map: &[(String, String)],
    right_quals: &[String],
    right_map: &[(String, String)],
) -> String {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n + 64);
    let mut i = 0usize;

    while i < n {
        let b = bytes[i];
        // Preserve single-quoted string literals verbatim (UTF-8 safe).
        if b == b'\'' {
            let lit_start = i;
            i += 1;
            while i < n {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < n && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
            out.push_str(&sql[lit_start..i]);
            continue;
        }

        // Attempt to match `<qual>.<col>` or `<qual>.*` at identifier boundary.
        let prev_is_boundary = i == 0 || (!is_ident_char(bytes[i - 1]) && bytes[i - 1] != b'.');
        if prev_is_boundary {
            if let Some((qual, after_qual)) = read_ident_or_quoted(sql, i) {
                if after_qual < n && bytes[after_qual] == b'.' {
                    let matched_map = if left_quals.iter().any(|q| q.eq_ignore_ascii_case(qual)) {
                        Some(left_map)
                    } else if right_quals.iter().any(|q| q.eq_ignore_ascii_case(qual)) {
                        Some(right_map)
                    } else {
                        None
                    };
                    if let Some(col_map) = matched_map {
                        let col_start = after_qual + 1;
                        if col_start < n && bytes[col_start] == b'*' {
                            let expanded: Vec<String> = col_map
                                .iter()
                                .map(|(_, mapped)| format!("{temp_table}.\"{mapped}\""))
                                .collect();
                            out.push_str(&expanded.join(", "));
                            i = col_start + 1;
                            continue;
                        }
                        if let Some((col, after_col)) = read_ident_or_quoted(sql, col_start) {
                            if let Some((_, mapped)) = col_map
                                .iter()
                                .find(|(orig, _)| orig.eq_ignore_ascii_case(col))
                            {
                                out.push_str(&format!("{temp_table}.\"{mapped}\""));
                                i = after_col;
                                continue;
                            }
                        }
                    }
                }
            }
        }

        let ch = sql[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

// ===========================================================================
// Low-level Parsing & Arrow Helpers
// ===========================================================================

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn is_word_boundary(bytes: &[u8], start: usize, len: usize) -> bool {
    let prev_ok = start == 0 || !is_ident_char(bytes[start - 1]);
    let next_ok = start + len >= bytes.len() || !is_ident_char(bytes[start + len]);
    prev_ok && next_ok
}

fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

fn match_kw(sql: &str, start: usize, kw: &str) -> Option<usize> {
    let bytes = sql.as_bytes();
    let end = start + kw.len();
    if end <= bytes.len()
        && bytes[start..end].eq_ignore_ascii_case(kw.as_bytes())
        && is_word_boundary(bytes, start, kw.len())
    {
        Some(end)
    } else {
        None
    }
}

fn read_ident_or_quoted(sql: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    if start >= n {
        return None;
    }
    if bytes[start] == b'"' || bytes[start] == b'`' {
        let q = bytes[start];
        let mut i = start + 1;
        while i < n {
            if bytes[i] == q {
                return Some((&sql[start + 1..i], i + 1));
            }
            i += 1;
        }
        return None;
    }
    if bytes[start].is_ascii_alphabetic() || bytes[start] == b'_' {
        let mut end = start + 1;
        while end < n && is_ident_char(bytes[end]) {
            end += 1;
        }
        return Some((&sql[start..end], end));
    }
    None
}

fn find_matching_paren(s: &str, lparen: usize) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = lparen;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        let t = s.trim();
        if t.starts_with('(') && t.ends_with(')') {
            if let Some(close) = find_matching_paren(t, 0) {
                if close == t.len() - 1 {
                    s = &t[1..close];
                    continue;
                }
            }
        }
        return t;
    }
}

fn split_top_level_and(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    let mut i = 0usize;
    while i < n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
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
                if depth == 0 {
                    if let Some(after_and) = match_kw(s, i, "AND") {
                        out.push(&s[start..i]);
                        start = after_and;
                        i = after_and;
                        continue;
                    }
                }
                i += 1;
            }
        }
    }
    if start <= n {
        out.push(&s[start..]);
    }
    out
}

fn split_comparison(s: &str) -> Option<(&str, &'static str, &str)> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i < n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'>' if depth == 0 => {
                if i + 1 < n && bytes[i + 1] == b'=' {
                    return Some((s[..i].trim(), ">=", s[i + 2..].trim()));
                }
                return Some((s[..i].trim(), ">", s[i + 1..].trim()));
            }
            b'<' if depth == 0 => {
                if i + 1 < n && bytes[i + 1] == b'=' {
                    return Some((s[..i].trim(), "<=", s[i + 2..].trim()));
                }
                return Some((s[..i].trim(), "<", s[i + 1..].trim()));
            }
            b'=' if depth == 0 => {
                return Some((s[..i].trim(), "=", s[i + 1..].trim()));
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn find_col_idx(schema: &SchemaRef, name: &str) -> Result<usize> {
    let target = name.trim().trim_matches('"').trim_matches('`');
    schema
        .fields()
        .iter()
        .position(|f| f.name().eq_ignore_ascii_case(target))
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ColumnNotExists,
                format!("column '{target}' not found in ASOF JOIN input schema"),
            )
        })
}

fn extract_timestamps(arr: &dyn Array) -> Result<Vec<Option<i64>>> {
    let n = arr.len();
    let mut out = Vec::with_capacity(n);
    match arr.data_type() {
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i)));
            }
        }
        DataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i) as i64));
            }
        }
        DataType::Timestamp(_, _) => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("unsupported ASOF timestamp type: {:?}", arr.data_type()),
                    )
                })?;
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i)));
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("ASOF JOIN time column must be TIMESTAMP/INT64, got {other:?}"),
            ));
        }
    }
    Ok(out)
}

fn array_key_string(arr: &dyn Array, idx: usize) -> Option<String> {
    if arr.is_null(idx) {
        return None;
    }
    match arr.data_type() {
        DataType::Utf8 => Some(
            arr.as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::LargeUtf8 => Some(
            arr.as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::Utf8View => Some(
            arr.as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::Int64 => Some(
            arr.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::Int32 => Some(
            arr.as_any()
                .downcast_ref::<Int32Array>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::Boolean => Some(
            arr.as_any()
                .downcast_ref::<BooleanArray>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::Float64 => Some(
            arr.as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        DataType::Float32 => Some(
            arr.as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .value(idx)
                .to_string(),
        ),
        _ => None,
    }
}

fn concat_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if batches.len() == 1 {
        return Ok(batches[0].clone());
    }
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    for ci in 0..schema.fields().len() {
        let mut idxs_per_batch = Vec::with_capacity(total_rows);
        for (bi, b) in batches.iter().enumerate() {
            for ri in 0..b.num_rows() {
                idxs_per_batch.push((bi, ri));
            }
        }
        cols.push(concat_column_by_pairs(
            schema.field(ci).data_type(),
            batches,
            ci,
            &idxs_per_batch,
        )?);
    }
    RecordBatch::try_new(Arc::clone(schema), cols)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
}

fn concat_column_by_pairs(
    dt: &DataType,
    batches: &[RecordBatch],
    col_idx: usize,
    pairs: &[(usize, usize)],
) -> Result<ArrayRef> {
    let cap = pairs.len();
    match dt {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(cap);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap();
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(cap);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(cap);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(cap);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(cap);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let mut b = StringBuilder::with_capacity(cap, cap * 16);
            for &(bi, ri) in pairs {
                if let Some(s) = array_key_string(batches[bi].column(col_idx).as_ref(), ri) {
                    b.append_value(&s);
                } else {
                    b.append_null();
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::with_capacity(cap, cap * 16);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(_, _) => {
            let mut b = Int64Builder::with_capacity(cap);
            for &(bi, ri) in pairs {
                let a = batches[bi]
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::UnsupportedOperation,
                            format!("unsupported timestamp type in ASOF JOIN: {dt:?}"),
                        )
                    })?;
                if a.is_null(ri) {
                    b.append_null();
                } else {
                    b.append_value(a.value(ri));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported Arrow column type in ASOF JOIN: {other:?}"),
        )),
    }
}

fn take_array_nullable(arr: &dyn Array, indices: &[Option<usize>]) -> Result<ArrayRef> {
    let cap = indices.len();
    match arr.data_type() {
        DataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            let mut b = BooleanBuilder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let mut b = Int32Builder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let mut b = Int64Builder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::UInt64 => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let mut b = Int64Builder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i) as i64),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            let mut b = Float32Builder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            let mut b = Float64Builder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let mut b = StringBuilder::with_capacity(cap, cap * 16);
            for &opt in indices {
                match opt.and_then(|i| array_key_string(arr, i)) {
                    Some(s) => b.append_value(&s),
                    None => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let a = arr.as_any().downcast_ref::<BinaryArray>().unwrap();
            let mut b = BinaryBuilder::with_capacity(cap, cap * 16);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(_, _) => {
            let a = arr
                .as_any()
                .downcast_ref::<TimestampMillisecondArray>()
                .ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!(
                            "unsupported timestamp type in ASOF JOIN: {:?}",
                            arr.data_type()
                        ),
                    )
                })?;
            let mut b = Int64Builder::with_capacity(cap);
            for &opt in indices {
                match opt {
                    Some(i) if !a.is_null(i) => b.append_value(a.value(i)),
                    _ => b.append_null(),
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported Arrow type in ASOF JOIN take: {other:?}"),
        )),
    }
}

fn asof_df_err(e: datafusion::error::DataFusionError) -> IoTDBError {
    let msg = e.to_string();
    let code = if msg.contains("table '") && msg.contains("not found") {
        TSStatusCode::TableNotExists
    } else if msg.contains("No field named") || msg.contains("FieldNotFound") {
        TSStatusCode::ColumnNotExists
    } else {
        TSStatusCode::ExecuteStatementError
    };
    IoTDBError::status(code, msg)
}
