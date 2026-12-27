// Ported from Apache IoTDB 2.0.12 Table-Valued Functions (TVF):
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/tvf/ReadTsFileTableFunction.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/tvf/M4TableFunction.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/tvf/HOPTableFunction.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/tvf/SessionTableFunction.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/function/tvf/CapacityTableFunction.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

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
use async_trait::async_trait;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::enums::TSDataType;
use tsfile::reader::{
    AlignedChunkReader, DeviceTableModelReader, Pagination, TsFileSequenceReader, TsValue,
};

use crate::engine::rewrite_iotdb_query_sql;
use crate::provider::{ts_data_type_tag, ts_data_type_to_arrow, IOTDB_TYPE_META_KEY};

/// Request passed by the built-in `FORECAST` TVF to the configured [`ForecastBackend`].
#[derive(Debug, Clone)]
pub struct ForecastTvfRequest {
    pub model_id: String,
    pub times: Vec<i64>,
    /// Target series columns (column-major; each column has length `times.len()`).
    pub columns: Vec<(TSDataType, Vec<Option<TsValue>>)>,
    pub output_length: usize,
    pub output_start_time: Option<i64>,
    pub output_interval: Option<i64>,
    pub options: BTreeMap<String, String>,
}

/// Predicted time-series curves returned by a [`ForecastBackend`].
#[derive(Debug, Clone)]
pub struct ForecastTvfResponse {
    pub times: Vec<i64>,
    /// Predicted `f64` values per target column (each length `times.len()`).
    pub columns: Vec<Vec<Option<f64>>>,
}

/// Pluggable backend for Table `FORECAST(...)` TVF execution.
pub trait ForecastBackend: Send + Sync {
    fn forecast(&self, req: &ForecastTvfRequest) -> Result<ForecastTvfResponse>;
}

/// Runtime security and environment configuration passed to TVF handlers.
#[derive(Clone)]
pub struct TvfExecConfig {
    /// Directories forbidden for filesystem TVFs (e.g., DataNode active `data/` directory).
    pub forbidden_tsfile_dirs: Vec<PathBuf>,
    /// Whether the caller has admin (`SYSTEM` / `MAINTAIN`) privilege for `read_tsfile`.
    pub allow_read_tsfile: bool,
    /// Optional pluggable backend for Table `FORECAST(...)` TVF (defaults to pure-Rust statistical fallback).
    pub forecast_backend: Option<Arc<dyn ForecastBackend>>,
}

impl std::fmt::Debug for TvfExecConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TvfExecConfig")
            .field("forbidden_tsfile_dirs", &self.forbidden_tsfile_dirs)
            .field("allow_read_tsfile", &self.allow_read_tsfile)
            .field("has_forecast_backend", &self.forecast_backend.is_some())
            .finish()
    }
}

impl Default for TvfExecConfig {
    fn default() -> Self {
        Self::allow_all()
    }
}

impl TvfExecConfig {
    /// Unrestricted configuration for standalone engine calls without RBAC.
    pub fn allow_all() -> Self {
        Self {
            forbidden_tsfile_dirs: Vec::new(),
            allow_read_tsfile: true,
            forecast_backend: None,
        }
    }

    /// Restricted configuration wired by DataNode with active `data_dir` and RBAC check.
    pub fn restricted(forbidden_tsfile_dirs: Vec<PathBuf>, allow_read_tsfile: bool) -> Self {
        Self {
            forbidden_tsfile_dirs,
            allow_read_tsfile,
            forecast_backend: None,
        }
    }

    /// Attach a custom [`ForecastBackend`] (e.g. DataNode routing to live AINode Thrift RPC).
    pub fn with_forecast_backend(mut self, backend: Arc<dyn ForecastBackend>) -> Self {
        self.forecast_backend = Some(backend);
        self
    }
}

/// Parsed argument to a SQL:2016 Table-Valued Function invocation.
#[derive(Debug, Clone)]
pub enum TvfArg {
    /// Table or subquery source (with optional `PARTITION BY` / `ORDER BY` inside `TABLE(...)`).
    Table {
        source_sql: String,
        partition_by: Vec<String>,
        order_by: Vec<(String, bool)>,
    },
    /// Single-quoted string literal.
    String(String),
    /// Signed 64-bit integer literal.
    Int(i64),
    /// 64-bit floating-point literal.
    Float(f64),
    /// Boolean literal.
    Bool(bool),
    /// Unquoted identifier or duration literal (e.g. `10s`, `100ms`, `sensor`).
    Raw(String),
}

/// Collection of named (`KEY => VALUE`) and positional arguments for a TVF call.
#[derive(Debug, Clone, Default)]
pub struct TvfArgs {
    pub named: BTreeMap<String, TvfArg>,
    pub positional: Vec<TvfArg>,
}

/// Parsed table argument tuple: `(source_sql, partition_by_cols, order_by_specs)`.
pub type TvfTableDescriptor = (String, Vec<String>, Vec<(String, bool)>);

impl TvfArgs {
    /// Look up an argument by any of the candidate lowercase names, falling back to `pos`.
    pub fn get(&self, names: &[&str], pos: Option<usize>) -> Option<&TvfArg> {
        for name in names {
            if let Some(v) = self.named.get(&name.to_ascii_lowercase()) {
                return Some(v);
            }
        }
        pos.and_then(|i| self.positional.get(i))
    }

    /// Extract a `DATA` table/subquery argument, returning `(source_sql, partition_by, order_by)`.
    pub fn get_table(&self, names: &[&str], pos: Option<usize>) -> Result<TvfTableDescriptor> {
        let Some(arg) = self.get(names, pos) else {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("missing required table argument '{}'", names[0]),
            ));
        };
        match arg {
            TvfArg::Table {
                source_sql,
                partition_by,
                order_by,
            } => Ok((source_sql.clone(), partition_by.clone(), order_by.clone())),
            TvfArg::Raw(raw) => Ok((raw.clone(), Vec::new(), Vec::new())),
            TvfArg::String(s) => Ok((s.clone(), Vec::new(), Vec::new())),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "expected table or subquery for '{}', got {other:?}",
                    names[0]
                ),
            )),
        }
    }

    /// Extract an optional string argument.
    pub fn get_string(&self, names: &[&str], pos: Option<usize>) -> Option<String> {
        self.get(names, pos).and_then(|a| match a {
            TvfArg::String(s) | TvfArg::Raw(s) => Some(s.clone()),
            TvfArg::Int(v) => Some(v.to_string()),
            TvfArg::Float(v) => Some(v.to_string()),
            TvfArg::Bool(b) => Some(b.to_string()),
            TvfArg::Table { .. } => None,
        })
    }

    /// Extract an optional duration argument in milliseconds (accepts integer ms or duration strings like `10s`, `'5m'`, `100ms`).
    pub fn get_duration_ms(&self, names: &[&str], pos: Option<usize>) -> Result<Option<i64>> {
        let Some(arg) = self.get(names, pos) else {
            return Ok(None);
        };
        match arg {
            TvfArg::Int(v) => Ok(Some(*v)),
            TvfArg::String(s) | TvfArg::Raw(s) => parse_duration_ms(s).map(Some),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "expected duration or integer ms for '{}', got {other:?}",
                    names[0]
                ),
            )),
        }
    }

    /// Extract an optional signed 64-bit integer argument.
    pub fn get_i64(&self, names: &[&str], pos: Option<usize>) -> Result<Option<i64>> {
        let Some(arg) = self.get(names, pos) else {
            return Ok(None);
        };
        match arg {
            TvfArg::Int(v) => Ok(Some(*v)),
            TvfArg::String(s) | TvfArg::Raw(s) => s.trim().parse::<i64>().map(Some).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid integer '{}' for '{}'", s, names[0]),
                )
            }),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("expected integer for '{}', got {other:?}", names[0]),
            )),
        }
    }

    /// Extract an optional floating-point argument.
    pub fn get_f64(&self, names: &[&str], pos: Option<usize>) -> Result<Option<f64>> {
        let Some(arg) = self.get(names, pos) else {
            return Ok(None);
        };
        match arg {
            TvfArg::Float(v) => Ok(Some(*v)),
            TvfArg::Int(v) => Ok(Some(*v as f64)),
            TvfArg::String(s) | TvfArg::Raw(s) => s.trim().parse::<f64>().map(Some).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid float '{}' for '{}'", s, names[0]),
                )
            }),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("expected number for '{}', got {other:?}", names[0]),
            )),
        }
    }

    /// Extract an optional positive `usize` argument.
    pub fn get_usize(&self, names: &[&str], pos: Option<usize>) -> Result<Option<usize>> {
        match self.get_i64(names, pos)? {
            None => Ok(None),
            Some(v) if v >= 0 => Ok(Some(v as usize)),
            Some(v) => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("argument '{}' must be non-negative, got {v}", names[0]),
            )),
        }
    }

    /// Extract an optional boolean argument.
    pub fn get_bool(&self, names: &[&str], pos: Option<usize>) -> Result<Option<bool>> {
        let Some(arg) = self.get(names, pos) else {
            return Ok(None);
        };
        match arg {
            TvfArg::Bool(b) => Ok(Some(*b)),
            TvfArg::String(s) | TvfArg::Raw(s) => {
                if s.eq_ignore_ascii_case("true") {
                    Ok(Some(true))
                } else if s.eq_ignore_ascii_case("false") {
                    Ok(Some(false))
                } else {
                    Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid boolean '{}' for '{}'", s, names[0]),
                    ))
                }
            }
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("expected boolean for '{}', got {other:?}", names[0]),
            )),
        }
    }
}

/// Pluggable Table-Valued Function handler trait.
///
/// Designed so both built-in 2.0.12 TVFs (`READ_TSFILE`, `M4`, `TUMBLE`, `HOP`, `SESSION`,
/// `CAPACITY`, `TREND_MATCH`) and future AI/extension TVFs (e.g. Milestone 4 `FORECAST`)
/// plug into the same SQL:2016 pre-parser and DataFusion execution pipeline.
#[async_trait]
pub trait TvfHandler: Send + Sync {
    /// Canonical uppercase name (e.g., `"READ_TSFILE"`, `"M4"`, `"HOP"`).
    fn name(&self) -> &str;

    /// Optional uppercase aliases (e.g., `"PATTERN_MATCH"`, `"MATCH_TREND"`).
    fn aliases(&self) -> &[&str] {
        &[]
    }

    /// Execute the TVF against the current DataFusion `SessionContext` and return Arrow results.
    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)>;
}

/// Registry of available Table-Valued Functions.
#[derive(Clone, Default)]
pub struct TvfRegistry {
    handlers: HashMap<String, Arc<dyn TvfHandler>>,
}

impl TvfRegistry {
    /// Construct a registry pre-populated with all built-in IoTDB 2.0.12 TVFs.
    pub fn with_builtins() -> Self {
        let mut reg = Self::default();
        reg.register(Arc::new(ReadTsFileTvf));
        reg.register(Arc::new(M4Tvf));
        reg.register(Arc::new(TumbleTvf));
        reg.register(Arc::new(HopTvf));
        reg.register(Arc::new(SessionTvf));
        reg.register(Arc::new(CapacityTvf));
        reg.register(Arc::new(TrendMatchTvf));
        reg.register(Arc::new(ForecastTvf));
        reg
    }

    /// Register a new TVF handler under its canonical name and all aliases (case-insensitive).
    pub fn register(&mut self, handler: Arc<dyn TvfHandler>) {
        self.handlers
            .insert(handler.name().to_ascii_uppercase(), Arc::clone(&handler));
        for alias in handler.aliases() {
            self.handlers
                .insert(alias.to_ascii_uppercase(), Arc::clone(&handler));
        }
    }

    /// Look up a registered TVF handler by name (case-insensitive).
    pub fn get(&self, name: &str) -> Option<Arc<dyn TvfHandler>> {
        self.handlers.get(&name.to_ascii_uppercase()).cloned()
    }
}

/// One detected TVF call span inside a SQL query.
#[derive(Debug, Clone)]
struct TvfMatch {
    /// Byte span in `sql` covering `<func>(...)` or `TABLE(<func>(...))`.
    replace_start: usize,
    replace_end: usize,
    func_name: String,
    args_str: String,
}

/// Rewrite all registered TVF invocations in `sql` by executing each handler, registering its
/// materialized output as a temporary `MemTable` in `ctx`, and returning standard DataFusion SQL.
pub async fn resolve_and_rewrite_tvfs(
    ctx: &SessionContext,
    sql: &str,
    registry: &TvfRegistry,
    config: &TvfExecConfig,
    temp_counter: &mut usize,
) -> Result<String> {
    let mut current = sql.to_string();
    for _ in 0..32 {
        let Some(m) = find_first_tvf_invocation(&current, registry) else {
            return Ok(current);
        };
        let handler = registry.get(&m.func_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unknown table-valued function '{}'", m.func_name),
            )
        })?;
        let args = parse_tvf_args(&m.args_str)?;
        let (schema, batches) = handler
            .execute(ctx, &args, registry, config, temp_counter)
            .await?;
        let temp_name = format!("__iotdb_tvf_{}", *temp_counter);
        *temp_counter += 1;
        let mem = MemTable::try_new(schema, vec![batches]).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("failed to materialize TVF '{}' output: {e}", m.func_name),
            )
        })?;
        ctx.register_table(&temp_name, Arc::new(mem)).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("failed to register temporary TVF table '{temp_name}': {e}"),
            )
        })?;

        let mut next = String::with_capacity(current.len());
        next.push_str(&current[..m.replace_start]);
        next.push_str(&temp_name);
        next.push_str(&current[m.replace_end..]);
        current = next;
    }
    Err(IoTDBError::status(
        TSStatusCode::SemanticError,
        "exceeded maximum nested TVF resolution depth (32)",
    ))
}

/// Scan `sql` for the first `FROM`/`JOIN` invocation of a registered TVF (either `fn(...)` or `TABLE(fn(...))`).
fn find_first_tvf_invocation(sql: &str, registry: &TvfRegistry) -> Option<TvfMatch> {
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

        // Check for FROM or JOIN keyword boundary (byte-slice safe for multi-byte UTF-8).
        let is_from_or_join = i + 4 <= n
            && (bytes[i..i + 4].eq_ignore_ascii_case(b"FROM")
                || bytes[i..i + 4].eq_ignore_ascii_case(b"JOIN"))
            && is_word_boundary(bytes, i, 4);

        if is_from_or_join {
            let pos = skip_ws(bytes, i + 4);
            if let Some(m) = try_match_tvf_at(sql, pos, registry) {
                return Some(m);
            }
            i += 4;
            continue;
        }
        i += 1;
    }
    None
}

fn try_match_tvf_at(sql: &str, start: usize, registry: &TvfRegistry) -> Option<TvfMatch> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    if start >= n {
        return None;
    }

    // Check optional `TABLE( ... )` outer wrapper.
    let (ident_start, outer_table_close) = if start + 5 <= n
        && bytes[start..start + 5].eq_ignore_ascii_case(b"TABLE")
        && (start + 5 == n || !is_ident_char(bytes[start + 5]))
    {
        let after_kw = skip_ws(bytes, start + 5);
        if after_kw < n && bytes[after_kw] == b'(' {
            let close = find_matching_paren(sql, after_kw)?;
            let inner = skip_ws(bytes, after_kw + 1);
            (inner, Some(close))
        } else {
            (start, None)
        }
    } else {
        (start, None)
    };

    let (ident, after_ident) = read_ident(sql, ident_start)?;
    registry.get(ident)?;
    let lparen = skip_ws(bytes, after_ident);
    if lparen >= n || bytes[lparen] != b'(' {
        return None;
    }
    let rparen = find_matching_paren(sql, lparen)?;
    let args_str = sql[lparen + 1..rparen].to_string();

    let (replace_start, replace_end) = if let Some(close) = outer_table_close {
        // Ensure nothing except whitespace sits between `rparen` and `close`.
        if sql[rparen + 1..close].trim().is_empty() {
            (start, close + 1)
        } else {
            (ident_start, rparen + 1)
        }
    } else {
        (start, rparen + 1)
    };

    Some(TvfMatch {
        replace_start,
        replace_end,
        func_name: ident.to_ascii_uppercase(),
        args_str,
    })
}

/// Parse a comma-separated TVF argument list supporting both named (`KEY => VAL`) and positional args.
fn parse_tvf_args(raw: &str) -> Result<TvfArgs> {
    let mut out = TvfArgs::default();
    if raw.trim().is_empty() {
        return Ok(out);
    }
    let items = split_top_level_commas(raw);
    for item in items {
        let trimmed = item.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Some((key, val)) = split_top_level_fat_arrow(trimmed) {
            let key_norm = key
                .trim()
                .trim_matches('"')
                .trim_matches('`')
                .to_ascii_lowercase();
            if key_norm.is_empty() {
                return Err(IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    format!("empty TVF named argument key in '{trimmed}'"),
                ));
            }
            let parsed = parse_tvf_arg_value(&key_norm, val.trim())?;
            out.named.insert(key_norm, parsed);
        } else {
            let parsed = parse_tvf_arg_value("", trimmed)?;
            out.positional.push(parsed);
        }
    }
    Ok(out)
}

fn parse_tvf_arg_value(key: &str, raw: &str) -> Result<TvfArg> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "empty TVF argument value",
        ));
    }

    // `TABLE(<tbl_or_subquery> [PARTITION BY ...] [ORDER BY ...])`
    if trimmed.len() >= 6
        && trimmed.as_bytes()[..5].eq_ignore_ascii_case(b"TABLE")
        && trimmed[5..].trim_start().starts_with('(')
        && trimmed.ends_with(')')
    {
        let lparen = trimmed.find('(').unwrap();
        let inner = trimmed[lparen + 1..trimmed.len() - 1].trim();
        return parse_table_descriptor(inner);
    }

    // Parenthesized subquery `(SELECT ...)` or `(WITH ...)`
    if trimmed.starts_with('(') && trimmed.ends_with(')') {
        if let Some(close) = find_matching_paren(trimmed, 0) {
            if close == trimmed.len() - 1 {
                let inner = trimmed[1..close].trim();
                let upper = inner.to_ascii_uppercase();
                if upper.starts_with("SELECT ")
                    || upper.starts_with("WITH ")
                    || upper.starts_with("VALUES")
                {
                    return Ok(TvfArg::Table {
                        source_sql: trimmed.to_string(),
                        partition_by: Vec::new(),
                        order_by: Vec::new(),
                    });
                }
            }
        }
    }

    // Single-quoted string literal
    if trimmed.starts_with('\'') && trimmed.ends_with('\'') && trimmed.len() >= 2 {
        let inner = &trimmed[1..trimmed.len() - 1];
        return Ok(TvfArg::String(inner.replace("''", "'")));
    }

    // Boolean literal
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return Ok(TvfArg::Bool(true));
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return Ok(TvfArg::Bool(false));
    }

    // Integer / Float literal (unless key is explicitly `data` / `input` / `targets`)
    if key != "data" && key != "input" && key != "targets" {
        if let Ok(v) = trimmed.parse::<i64>() {
            return Ok(TvfArg::Int(v));
        }
        if let Ok(v) = trimmed.parse::<f64>() {
            return Ok(TvfArg::Float(v));
        }
    }

    if key == "data" || key == "input" || key == "targets" {
        return parse_table_descriptor(trimmed);
    }

    Ok(TvfArg::Raw(trimmed.to_string()))
}

fn parse_table_descriptor(inner: &str) -> Result<TvfArg> {
    let mut rest = inner.trim();
    let mut order_by = Vec::new();
    let mut partition_by = Vec::new();

    if let Some((before, after)) = split_top_level_two_words(rest, "ORDER", "BY") {
        rest = before.trim();
        for item in split_top_level_commas(after) {
            let parts: Vec<&str> = item.split_whitespace().collect();
            if let Some(col) = parts.first() {
                let col_name = col.trim_matches('"').trim_matches('`').to_string();
                let asc = !parts.get(1).is_some_and(|d| d.eq_ignore_ascii_case("DESC"));
                order_by.push((col_name, asc));
            }
        }
    }
    if let Some((before, after)) = split_top_level_two_words(rest, "PARTITION", "BY") {
        rest = before.trim();
        for item in split_top_level_commas(after) {
            let col = item.trim().trim_matches('"').trim_matches('`');
            if !col.is_empty() {
                partition_by.push(col.to_string());
            }
        }
    }
    if rest.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "empty table source inside TABLE(...) argument",
        ));
    }
    Ok(TvfArg::Table {
        source_sql: rest.to_string(),
        partition_by,
        order_by,
    })
}

/// Execute an input `DATA` table or subquery through DataFusion (recursively resolving any nested TVFs).
async fn execute_data_source(
    ctx: &SessionContext,
    source_sql: &str,
    registry: &TvfRegistry,
    config: &TvfExecConfig,
    temp_counter: &mut usize,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let fetch_sql = if source_sql.trim_start().starts_with('(') {
        format!("SELECT * FROM {source_sql} AS __iotdb_tvf_src")
    } else {
        format!("SELECT * FROM {source_sql}")
    };
    let resolved = Box::pin(resolve_and_rewrite_tvfs(
        ctx,
        &fetch_sql,
        registry,
        config,
        temp_counter,
    ))
    .await?;
    let rewritten = rewrite_iotdb_query_sql(&resolved);
    let df = ctx.sql(&rewritten).await.map_err(|e| {
        IoTDBError::status(
            TSStatusCode::ExecuteStatementError,
            format!("failed to plan TVF input query: {e}"),
        )
    })?;
    let schema = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await.map_err(|e| {
        IoTDBError::status(
            TSStatusCode::ExecuteStatementError,
            format!("failed to execute TVF input query: {e}"),
        )
    })?;
    Ok((schema, batches))
}

// ===========================================================================
// 1. READ_TSFILE TVF
// ===========================================================================

struct ReadTsFileTvf;

#[async_trait]
impl TvfHandler for ReadTsFileTvf {
    fn name(&self) -> &str {
        "READ_TSFILE"
    }

    async fn execute(
        &self,
        _ctx: &SessionContext,
        args: &TvfArgs,
        _registry: &TvfRegistry,
        config: &TvfExecConfig,
        _temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        if !config.allow_read_tsfile {
            return Err(IoTDBError::status(
                TSStatusCode::NoPermission,
                "No permissions to execute read_tsfile: requires SYSTEM or MAINTAIN privilege",
            ));
        }

        let raw_paths = args
            .get_string(&["filepath", "paths", "path"], Some(0))
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "read_tsfile requires 'filepath' (or 'paths') argument",
                )
            })?;
        let table_name_opt = args.get_string(&["table_name", "table"], Some(1));

        let files = collect_and_validate_tsfiles(&raw_paths, &config.forbidden_tsfile_dirs)?;
        if files.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("no .tsfile found at '{raw_paths}'"),
            ));
        }

        let first_reader = TsFileSequenceReader::open(&files[0]).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("failed to open TsFile '{}': {e}", files[0].display()),
            )
        })?;

        if !first_reader.table_schema_map().is_empty() {
            read_table_model_tsfiles(&files, table_name_opt.as_deref())
        } else {
            read_tree_model_tsfiles(&files)
        }
    }
}

fn collect_and_validate_tsfiles(
    raw_paths: &str,
    forbidden_dirs: &[PathBuf],
) -> Result<Vec<PathBuf>> {
    let mut canonical_forbidden = Vec::new();
    for dir in forbidden_dirs {
        if let Ok(c) = std::fs::canonicalize(dir) {
            canonical_forbidden.push(c);
        }
    }

    let mut out = Vec::new();
    for entry in raw_paths.split(',') {
        let p_str = entry.trim();
        if p_str.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "read_tsfile received an empty file path",
            ));
        }
        let path = Path::new(p_str);
        if path.components().any(|c| matches!(c, Component::ParentDir)) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("path traversal '..' is not allowed in read_tsfile: '{p_str}'"),
            ));
        }
        if !path.exists() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("TsFile path does not exist: '{p_str}'"),
            ));
        }
        if path.is_dir() {
            collect_dir_tsfiles(path, &mut out)?;
        } else {
            let is_tsfile = path
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|ext| ext.eq_ignore_ascii_case("tsfile"));
            if !is_tsfile {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("read_tsfile only supports .tsfile files, got '{p_str}'"),
                ));
            }
            out.push(path.to_path_buf());
        }
    }

    out.sort();
    for f in &out {
        let canon = std::fs::canonicalize(f).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("cannot resolve TsFile path '{}': {e}", f.display()),
            )
        })?;
        for forbidden in &canonical_forbidden {
            if canon.starts_with(forbidden) {
                return Err(IoTDBError::status(
                    TSStatusCode::NoPermission,
                    format!(
                        "read_tsfile is forbidden from reading files inside DataNode data directory: '{}'",
                        f.display()
                    ),
                ));
            }
        }
    }

    Ok(out)
}

fn collect_dir_tsfiles(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
    let entries = std::fs::read_dir(dir).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::ExecuteStatementError,
            format!("failed to read directory '{}': {e}", dir.display()),
        )
    })?;
    for entry in entries {
        let entry = entry
            .map_err(|e| IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string()))?;
        let p = entry.path();
        if p.is_dir() {
            collect_dir_tsfiles(&p, out)?;
        } else if p
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|ext| ext.eq_ignore_ascii_case("tsfile"))
        {
            out.push(p);
        }
    }
    Ok(())
}

fn read_table_model_tsfiles(
    files: &[PathBuf],
    table_name_opt: Option<&str>,
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let first_reader = TsFileSequenceReader::open(&files[0])
        .map_err(|e| IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string()))?;
    let table_name = if let Some(req) = table_name_opt {
        let lower = req.to_ascii_lowercase();
        if !first_reader.table_schema_map().contains_key(&lower) {
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("table '{req}' not found in TsFile '{}'", files[0].display()),
            ));
        }
        lower
    } else {
        first_reader
            .table_schema_map()
            .keys()
            .next()
            .cloned()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "TsFile has no table schemas",
                )
            })?
    };

    let tschema = first_reader
        .table_schema_map()
        .get(&table_name)
        .unwrap()
        .clone();
    let col_names: Vec<String> = tschema
        .column_schemas
        .iter()
        .map(|c| c.measurement_name.clone())
        .collect();
    let col_types: Vec<TSDataType> = tschema.column_schemas.iter().map(|c| c.data_type).collect();

    let mut fields = Vec::with_capacity(1 + col_names.len());
    fields.push(iotdb_field("time", TSDataType::Timestamp, false));
    for (name, &dt) in col_names.iter().zip(&col_types) {
        fields.push(iotdb_field(name, dt, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let mut all_rows: Vec<(i64, Vec<Option<TsValue>>)> = Vec::new();
    let col_refs: Vec<&str> = col_names.iter().map(|s| s.as_str()).collect();
    for file in files {
        let reader = DeviceTableModelReader::open(file)
            .map_err(|e| IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string()))?;
        if reader.get_table_schema(&table_name).is_none() {
            continue;
        }
        let rs = reader
            .query(&table_name, &col_refs, i64::MIN, i64::MAX)
            .map_err(|e| IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string()))?;
        for row in rs.rows() {
            all_rows.push((row.time, row.values.clone()));
        }
    }
    all_rows.sort_by_key(|(t, _)| *t);

    let batch = build_table_tsfile_batch(Arc::clone(&schema), &col_types, &all_rows)?;
    Ok((schema, vec![batch]))
}

fn build_table_tsfile_batch(
    schema: SchemaRef,
    col_types: &[TSDataType],
    rows: &[(i64, Vec<Option<TsValue>>)],
) -> Result<RecordBatch> {
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(1 + col_types.len());
    let mut time_b = Int64Builder::with_capacity(rows.len());
    for (t, _) in rows {
        time_b.append_value(*t);
    }
    arrays.push(Arc::new(time_b.finish()));

    for (ci, &dt) in col_types.iter().enumerate() {
        arrays.push(build_tsvalue_array(
            dt,
            rows.iter()
                .map(|(_, vals)| vals.get(ci).and_then(|v| v.as_ref())),
            rows.len(),
        ));
    }
    RecordBatch::try_new(schema, arrays)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
}

fn read_tree_model_tsfiles(files: &[PathBuf]) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut meas_types: BTreeMap<String, TSDataType> = BTreeMap::new();
    // (time, device_str) -> map of measurement_name -> TsValue
    let mut row_map: BTreeMap<(i64, String), HashMap<String, TsValue>> = BTreeMap::new();

    for file in files {
        let reader = TsFileSequenceReader::open(file)
            .map_err(|e| IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string()))?;
        let devices = reader
            .all_devices_with_is_aligned()
            .map_err(|e| IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string()))?;

        for (dev_id, is_aligned) in devices {
            let dev_str = dev_id.to_string();
            if !is_aligned {
                let ts_metas = reader
                    .read_device_timeseries_metadata(&dev_id, false)
                    .map_err(|e| {
                        IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string())
                    })?;
                for tsm in ts_metas {
                    let m_name = tsm.measurement_id.clone();
                    meas_types.entry(m_name.clone()).or_insert(tsm.data_type);
                    let res = reader
                        .query_series(&dev_id, &m_name, None, Pagination::unlimited())
                        .map_err(|e| {
                            IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string())
                        })?;
                    for (t, val_opt) in res.points {
                        if let Some(v) = val_opt {
                            row_map
                                .entry((t, dev_str.clone()))
                                .or_default()
                                .insert(m_name.clone(), v);
                        }
                    }
                }
            } else {
                let acms = reader
                    .get_aligned_chunk_metadata(&dev_id, false)
                    .map_err(|e| {
                        IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string())
                    })?;
                for acm in acms {
                    let time_chunk =
                        reader
                            .read_mem_chunk(&acm.time_chunk_metadata)
                            .map_err(|e| {
                                IoTDBError::status(
                                    TSStatusCode::ExecuteStatementError,
                                    e.to_string(),
                                )
                            })?;
                    let mut val_chunks = Vec::with_capacity(acm.value_chunk_metadata_list.len());
                    let mut val_names = Vec::with_capacity(acm.value_chunk_metadata_list.len());
                    for vcm_opt in &acm.value_chunk_metadata_list {
                        if let Some(vcm) = vcm_opt {
                            let vc = reader.read_mem_chunk(vcm).map_err(|e| {
                                IoTDBError::status(
                                    TSStatusCode::ExecuteStatementError,
                                    e.to_string(),
                                )
                            })?;
                            meas_types
                                .entry(vc.header.measurement_id.clone())
                                .or_insert(vc.header.data_type);
                            val_names.push(Some(vc.header.measurement_id.clone()));
                            val_chunks.push(Some(vc));
                        } else {
                            val_names.push(None);
                            val_chunks.push(None);
                        }
                    }
                    let mut acr = AlignedChunkReader::with_options(&time_chunk, &val_chunks, false)
                        .map_err(|e| {
                            IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string())
                        })?;
                    while let Some(bd) = acr.next_page_data().map_err(|e| {
                        IoTDBError::status(TSStatusCode::ExecuteStatementError, e.to_string())
                    })? {
                        for (ri, &t) in bd.times.iter().enumerate() {
                            let entry = row_map.entry((t, dev_str.clone())).or_default();
                            for (ci, col_vals) in bd.columns.iter().enumerate() {
                                if let (Some(Some(m_name)), Some(v)) =
                                    (val_names.get(ci), col_vals.get(ri).and_then(|o| o.as_ref()))
                                {
                                    entry.insert(m_name.clone(), v.clone());
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    let meas_list: Vec<(String, TSDataType)> = meas_types.into_iter().collect();
    let mut fields = Vec::with_capacity(2 + meas_list.len());
    fields.push(iotdb_field("time", TSDataType::Timestamp, false));
    fields.push(iotdb_field("device", TSDataType::String, false));
    for (m_name, dt) in &meas_list {
        fields.push(iotdb_field(m_name, *dt, true));
    }
    let schema = Arc::new(Schema::new(fields));

    let row_count = row_map.len();
    let mut time_b = Int64Builder::with_capacity(row_count);
    let mut dev_b = StringBuilder::with_capacity(row_count, row_count * 16);
    for (t, dev) in row_map.keys() {
        time_b.append_value(*t);
        dev_b.append_value(dev);
    }
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(2 + meas_list.len());
    arrays.push(Arc::new(time_b.finish()));
    arrays.push(Arc::new(dev_b.finish()));

    for (m_name, dt) in &meas_list {
        arrays.push(build_tsvalue_array(
            *dt,
            row_map.values().map(|vals| vals.get(m_name)),
            row_count,
        ));
    }

    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
    Ok((schema, vec![batch]))
}

// ===========================================================================
// 2. M4 TVF (Lossless Visual Extrema Downsampling)
// ===========================================================================

struct M4Tvf;

#[async_trait]
impl TvfHandler for M4Tvf {
    fn name(&self) -> &str {
        "M4"
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, partition_by, _order_by) = args.get_table(&["data", "input"], Some(0))?;
        let time_col_name = args
            .get_string(&["timecol", "time_col"], None)
            .unwrap_or_else(|| "time".to_string());
        let val_col_opt = args.get_string(&["valuecol", "value_col"], None);
        let window_size = args
            .get_duration_ms(&["window_size", "size", "window_interval"], Some(1))?
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "M4 requires 'WINDOW_SIZE' (or 'SIZE') parameter",
                )
            })?;
        if window_size <= 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("M4 WINDOW_SIZE must be > 0, got {window_size}"),
            ));
        }
        let slide = args
            .get_duration_ms(&["slide", "window_step", "step"], None)?
            .unwrap_or(window_size);
        if slide <= 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("M4 SLIDE must be > 0, got {slide}"),
            ));
        }
        let origin = args.get_i64(&["origin", "start_time"], None)?.unwrap_or(0);

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;
        if merged.num_rows() == 0 {
            return Ok((schema, vec![merged]));
        }

        let time_idx = find_column_index(&schema, &time_col_name)?;
        let val_idx = match val_col_opt {
            Some(ref name) => find_column_index(&schema, name)?,
            None => find_first_numeric_column(&schema, Some(time_idx)).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "M4 could not infer a numeric VALUECOL; specify VALUECOL => '<col>'",
                )
            })?,
        };
        let part_indices = resolve_column_indices(&schema, &partition_by)?;

        let times = extract_timestamps(merged.column(time_idx).as_ref())?;
        let values = extract_f64_values(merged.column(val_idx).as_ref())?;
        let partitions = group_rows_by_partition(&merged, &part_indices);

        let mut kept_rows: Vec<usize> = Vec::new();
        for mut row_indices in partitions.into_values() {
            // Keep only rows with non-null timestamps, sorted by (time, row_idx).
            row_indices.retain(|&ri| times[ri].is_some());
            row_indices.sort_by_key(|&ri| (times[ri].unwrap(), ri));

            // Map window_start -> list of row indices in that window.
            let mut windows: BTreeMap<i64, Vec<usize>> = BTreeMap::new();
            for &ri in &row_indices {
                let t = times[ri].unwrap();
                for w_start in containing_window_starts(t, origin, window_size, slide)? {
                    windows.entry(w_start).or_default().push(ri);
                }
            }

            let mut part_kept: BTreeSet<usize> = BTreeSet::new();
            for win_rows in windows.values() {
                if win_rows.is_empty() {
                    continue;
                }
                let mut first_ri: Option<usize> = None;
                let mut last_ri: Option<usize> = None;
                let mut min_ri: Option<(f64, usize)> = None;
                let mut max_ri: Option<(f64, usize)> = None;

                for &ri in win_rows {
                    if let Some(v) = values[ri] {
                        if v.is_nan() {
                            continue;
                        }
                        if first_ri.is_none() {
                            first_ri = Some(ri);
                        }
                        last_ri = Some(ri);
                        if min_ri.is_none_or(|(mv, _)| v < mv) {
                            min_ri = Some((v, ri));
                        }
                        if max_ri.is_none_or(|(mv, _)| v > mv) {
                            max_ri = Some((v, ri));
                        }
                    }
                }
                if let Some(r) = first_ri {
                    part_kept.insert(r);
                }
                if let Some(r) = last_ri {
                    part_kept.insert(r);
                }
                if let Some((_, r)) = min_ri {
                    part_kept.insert(r);
                }
                if let Some((_, r)) = max_ri {
                    part_kept.insert(r);
                }
            }
            let mut sorted_part: Vec<usize> = part_kept.into_iter().collect();
            sorted_part.sort_by_key(|&ri| (times[ri].unwrap(), ri));
            kept_rows.extend(sorted_part);
        }

        let out_batch = take_rows(&merged, &kept_rows)?;
        Ok((schema, vec![out_batch]))
    }
}

// ===========================================================================
// 3. TUMBLE Window TVF
// ===========================================================================

struct TumbleTvf;

#[async_trait]
impl TvfHandler for TumbleTvf {
    fn name(&self) -> &str {
        "TUMBLE"
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, _partition_by, _order_by) = args.get_table(&["data", "input"], Some(0))?;
        let time_col_name = args
            .get_string(&["timecol", "time_col"], None)
            .unwrap_or_else(|| "time".to_string());
        let size = args
            .get_duration_ms(&["size", "window_size"], Some(1))?
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "TUMBLE requires 'SIZE' parameter",
                )
            })?;
        if size <= 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("TUMBLE SIZE must be > 0, got {size}"),
            ));
        }
        let origin = args.get_i64(&["origin", "start_time"], None)?.unwrap_or(0);

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;
        let out_schema = append_window_start_end_schema(&schema);
        if merged.num_rows() == 0 {
            return Ok((
                Arc::clone(&out_schema),
                vec![RecordBatch::new_empty(out_schema)],
            ));
        }

        let time_idx = find_column_index(&schema, &time_col_name)?;
        let times = extract_timestamps(merged.column(time_idx).as_ref())?;

        let mut kept_rows = Vec::with_capacity(merged.num_rows());
        let mut w_starts = Vec::with_capacity(merged.num_rows());
        let mut w_ends = Vec::with_capacity(merged.num_rows());

        for (ri, t_opt) in times.iter().enumerate() {
            if let Some(t) = *t_opt {
                let ws_128 = (origin as i128)
                    + ((t as i128) - (origin as i128)).div_euclid(size as i128) * (size as i128);
                let we_128 = ws_128 + (size as i128);
                let ws = ws_128.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
                let we = we_128.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
                kept_rows.push(ri);
                w_starts.push(ws);
                w_ends.push(we);
            }
        }

        let out_batch = take_rows_with_window_bounds(&merged, &kept_rows, &w_starts, &w_ends)?;
        Ok((out_schema, vec![out_batch]))
    }
}

// ===========================================================================
// 4. HOP Window TVF
// ===========================================================================

struct HopTvf;

#[async_trait]
impl TvfHandler for HopTvf {
    fn name(&self) -> &str {
        "HOP"
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, _partition_by, _order_by) = args.get_table(&["data", "input"], Some(0))?;
        let time_col_name = args
            .get_string(&["timecol", "time_col"], None)
            .unwrap_or_else(|| "time".to_string());
        let size = args
            .get_duration_ms(&["size", "window_size"], Some(1))?
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "HOP requires 'SIZE' parameter",
                )
            })?;
        let slide = args
            .get_duration_ms(&["slide", "step"], Some(2))?
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "HOP requires 'SLIDE' parameter",
                )
            })?;
        if size <= 0 || slide <= 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("HOP requires SIZE > 0 and SLIDE > 0, got size={size}, slide={slide}"),
            ));
        }
        let origin = args.get_i64(&["origin", "start_time"], None)?.unwrap_or(0);

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;
        let out_schema = append_window_start_end_schema(&schema);
        if merged.num_rows() == 0 {
            return Ok((
                Arc::clone(&out_schema),
                vec![RecordBatch::new_empty(out_schema)],
            ));
        }

        let time_idx = find_column_index(&schema, &time_col_name)?;
        let times = extract_timestamps(merged.column(time_idx).as_ref())?;

        let mut kept_rows = Vec::new();
        let mut w_starts = Vec::new();
        let mut w_ends = Vec::new();

        for (ri, t_opt) in times.iter().enumerate() {
            if let Some(t) = *t_opt {
                for ws in containing_window_starts(t, origin, size, slide)? {
                    kept_rows.push(ri);
                    w_starts.push(ws);
                    w_ends.push(ws.saturating_add(size));
                }
            }
        }

        let out_batch = take_rows_with_window_bounds(&merged, &kept_rows, &w_starts, &w_ends)?;
        Ok((out_schema, vec![out_batch]))
    }
}

// ===========================================================================
// 5. SESSION Window TVF
// ===========================================================================

struct SessionTvf;

#[async_trait]
impl TvfHandler for SessionTvf {
    fn name(&self) -> &str {
        "SESSION"
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, partition_by, _order_by) = args.get_table(&["data", "input"], Some(0))?;
        let time_col_name = args
            .get_string(&["timecol", "time_col"], None)
            .unwrap_or_else(|| "time".to_string());
        let gap = args
            .get_duration_ms(&["gap", "max_gap", "session_gap"], Some(1))?
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "SESSION requires 'GAP' parameter",
                )
            })?;
        if gap < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("SESSION GAP must be >= 0, got {gap}"),
            ));
        }

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;
        let out_schema = append_window_start_end_schema(&schema);
        if merged.num_rows() == 0 {
            return Ok((
                Arc::clone(&out_schema),
                vec![RecordBatch::new_empty(out_schema)],
            ));
        }

        let time_idx = find_column_index(&schema, &time_col_name)?;
        let part_indices = resolve_column_indices(&schema, &partition_by)?;
        let times = extract_timestamps(merged.column(time_idx).as_ref())?;
        let partitions = group_rows_by_partition(&merged, &part_indices);

        let mut kept_rows = Vec::new();
        let mut w_starts = Vec::new();
        let mut w_ends = Vec::new();

        for mut row_indices in partitions.into_values() {
            row_indices.retain(|&ri| times[ri].is_some());
            row_indices.sort_by_key(|&ri| (times[ri].unwrap(), ri));

            let mut session_start = 0usize;
            while session_start < row_indices.len() {
                let first_t = times[row_indices[session_start]].unwrap();
                let mut last_t = first_t;
                let mut session_end = session_start + 1;
                while session_end < row_indices.len() {
                    let cur_t = times[row_indices[session_end]].unwrap();
                    if (cur_t as i128) - (last_t as i128) <= (gap as i128) {
                        last_t = cur_t;
                        session_end += 1;
                    } else {
                        break;
                    }
                }
                for &ri in &row_indices[session_start..session_end] {
                    kept_rows.push(ri);
                    w_starts.push(first_t);
                    w_ends.push(last_t);
                }
                session_start = session_end;
            }
        }

        let out_batch = take_rows_with_window_bounds(&merged, &kept_rows, &w_starts, &w_ends)?;
        Ok((out_schema, vec![out_batch]))
    }
}

// ===========================================================================
// 6. CAPACITY Window TVF
// ===========================================================================

struct CapacityTvf;

#[async_trait]
impl TvfHandler for CapacityTvf {
    fn name(&self) -> &str {
        "CAPACITY"
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, partition_by, _order_by) = args.get_table(&["data", "input"], Some(0))?;
        let size = args
            .get_usize(&["size", "capacity"], Some(1))?
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "CAPACITY requires 'SIZE' parameter",
                )
            })?;
        if size == 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "CAPACITY SIZE must be > 0",
            ));
        }
        let slide = args.get_usize(&["slide", "step"], Some(2))?.unwrap_or(size);
        if slide == 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "CAPACITY SLIDE must be > 0",
            ));
        }

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;

        let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
        fields.push(iotdb_field("window_index", TSDataType::Int64, false));
        let out_schema = Arc::new(Schema::new(fields));

        if merged.num_rows() == 0 {
            return Ok((
                Arc::clone(&out_schema),
                vec![RecordBatch::new_empty(out_schema)],
            ));
        }

        let part_indices = resolve_column_indices(&schema, &partition_by)?;
        let partitions = group_rows_by_partition(&merged, &part_indices);

        let mut kept_rows = Vec::new();
        let mut window_indices = Vec::new();

        for row_indices in partitions.into_values() {
            let n = row_indices.len();
            let mut start = 0usize;
            let mut w_idx = 0i64;
            while start < n {
                let end = (start + size).min(n);
                for &ri in &row_indices[start..end] {
                    kept_rows.push(ri);
                    window_indices.push(w_idx);
                }
                w_idx += 1;
                start = start.saturating_add(slide);
            }
        }

        let taken = take_rows(&merged, &kept_rows)?;
        let mut cols: Vec<ArrayRef> = taken.columns().to_vec();
        cols.push(Arc::new(Int64Array::from(window_indices)));
        let out_batch = RecordBatch::try_new(Arc::clone(&out_schema), cols)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        Ok((out_schema, vec![out_batch]))
    }
}

// ===========================================================================
// 7. TREND_MATCH / PATTERN_MATCH TVF (Z-Normalized Sliding Window Matching)
// ===========================================================================

struct TrendMatchTvf;

#[async_trait]
impl TvfHandler for TrendMatchTvf {
    fn name(&self) -> &str {
        "TREND_MATCH"
    }

    fn aliases(&self) -> &[&str] {
        &["PATTERN_MATCH", "MATCH_TREND"]
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, partition_by, _order_by) = args.get_table(&["data", "input"], Some(0))?;
        let time_col_name = args
            .get_string(&["timecol", "time_col"], None)
            .unwrap_or_else(|| "time".to_string());
        let val_col_opt = args.get_string(&["valuecol", "value_col"], None);
        let pattern_str = args
            .get_string(&["pattern", "template"], Some(1))
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "TREND_MATCH requires 'PATTERN' comma-separated numeric template",
                )
            })?;
        let pattern = parse_f64_pattern(&pattern_str)?;
        if pattern.len() < 2 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "TREND_MATCH PATTERN must contain at least 2 numeric values",
            ));
        }

        let metric = args
            .get_string(&["metric"], None)
            .unwrap_or_else(|| "euclidean".to_string())
            .to_ascii_lowercase();
        if metric != "euclidean" && metric != "pearson" {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "unsupported TREND_MATCH metric '{metric}' (expected 'euclidean' or 'pearson')"
                ),
            ));
        }
        let default_threshold = if metric == "pearson" { 0.85 } else { 0.5 };
        let threshold = args
            .get_f64(&["threshold"], None)?
            .unwrap_or(default_threshold);
        let top_k = args.get_usize(&["top_k", "limit"], None)?;

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;

        let part_indices = resolve_column_indices(&schema, &partition_by)?;
        let mut out_fields: Vec<Field> = part_indices
            .iter()
            .map(|&pi| schema.field(pi).clone())
            .collect();
        out_fields.push(iotdb_field("window_start", TSDataType::Timestamp, false));
        out_fields.push(iotdb_field("window_end", TSDataType::Timestamp, false));
        out_fields.push(iotdb_field("distance", TSDataType::Double, false));
        out_fields.push(iotdb_field("correlation", TSDataType::Double, false));
        let out_schema = Arc::new(Schema::new(out_fields));

        if merged.num_rows() < pattern.len() {
            return Ok((
                Arc::clone(&out_schema),
                vec![RecordBatch::new_empty(out_schema)],
            ));
        }

        let time_idx = find_column_index(&schema, &time_col_name)?;
        let val_idx = match val_col_opt {
            Some(ref name) => find_column_index(&schema, name)?,
            None => find_first_numeric_column(&schema, Some(time_idx)).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "TREND_MATCH could not infer a numeric VALUECOL; specify VALUECOL => '<col>'",
                )
            })?,
        };

        let times = extract_timestamps(merged.column(time_idx).as_ref())?;
        let values = extract_f64_values(merged.column(val_idx).as_ref())?;
        let partitions = group_rows_by_partition(&merged, &part_indices);

        let (z_pat, pat_const) = z_normalize(&pattern);
        let win_len = pattern.len();

        struct MatchRow {
            sample_row_idx: usize,
            w_start: i64,
            w_end: i64,
            distance: f64,
            correlation: f64,
        }

        let mut matches: Vec<MatchRow> = Vec::new();
        for mut row_indices in partitions.into_values() {
            row_indices
                .retain(|&ri| times[ri].is_some() && values[ri].is_some_and(|v| v.is_finite()));
            row_indices.sort_by_key(|&ri| (times[ri].unwrap(), ri));
            if row_indices.len() < win_len {
                continue;
            }
            let series: Vec<f64> = row_indices.iter().map(|&ri| values[ri].unwrap()).collect();
            for start in 0..=(row_indices.len() - win_len) {
                let slice = &series[start..start + win_len];
                let (z_win, win_const) = z_normalize(slice);
                let (distance, correlation) = if pat_const && win_const {
                    (0.0, 1.0)
                } else if pat_const || win_const {
                    (f64::INFINITY, 0.0)
                } else {
                    let mut sq_err = 0.0;
                    let mut dot = 0.0;
                    for (a, b) in z_win.iter().zip(&z_pat) {
                        let d = a - b;
                        sq_err += d * d;
                        dot += a * b;
                    }
                    let dist = (sq_err / win_len as f64).sqrt();
                    let corr = (dot / win_len as f64).clamp(-1.0, 1.0);
                    (dist, corr)
                };

                let passes = if metric == "pearson" {
                    correlation >= threshold
                } else {
                    distance <= threshold
                };
                if passes {
                    matches.push(MatchRow {
                        sample_row_idx: row_indices[start],
                        w_start: times[row_indices[start]].unwrap(),
                        w_end: times[row_indices[start + win_len - 1]].unwrap(),
                        distance,
                        correlation,
                    });
                }
            }
        }

        matches.sort_by(|a, b| {
            a.distance
                .total_cmp(&b.distance)
                .then_with(|| a.w_start.cmp(&b.w_start))
        });
        if let Some(k) = top_k {
            matches.truncate(k);
        }

        let sample_indices: Vec<usize> = matches.iter().map(|m| m.sample_row_idx).collect();
        let mut out_cols: Vec<ArrayRef> = Vec::with_capacity(part_indices.len() + 4);
        for &pi in &part_indices {
            out_cols.push(take_array(merged.column(pi).as_ref(), &sample_indices)?);
        }
        out_cols.push(Arc::new(Int64Array::from(
            matches.iter().map(|m| m.w_start).collect::<Vec<_>>(),
        )));
        out_cols.push(Arc::new(Int64Array::from(
            matches.iter().map(|m| m.w_end).collect::<Vec<_>>(),
        )));
        out_cols.push(Arc::new(Float64Array::from(
            matches.iter().map(|m| m.distance).collect::<Vec<_>>(),
        )));
        out_cols.push(Arc::new(Float64Array::from(
            matches.iter().map(|m| m.correlation).collect::<Vec<_>>(),
        )));

        let out_batch = RecordBatch::try_new(Arc::clone(&out_schema), out_cols)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        Ok((out_schema, vec![out_batch]))
    }
}

fn parse_f64_pattern(s: &str) -> Result<Vec<f64>> {
    let trimmed = s.trim().trim_start_matches('[').trim_end_matches(']');
    let mut vals = Vec::new();
    for tok in trimmed.split(',') {
        let t = tok.trim();
        if t.is_empty() {
            continue;
        }
        let v = t.parse::<f64>().map_err(|_| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid numeric value '{t}' in TREND_MATCH PATTERN"),
            )
        })?;
        if !v.is_finite() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "TREND_MATCH PATTERN cannot contain NaN or Inf",
            ));
        }
        vals.push(v);
    }
    Ok(vals)
}

fn z_normalize(vals: &[f64]) -> (Vec<f64>, bool) {
    let n = vals.len() as f64;
    let mean = vals.iter().sum::<f64>() / n;
    let var = vals.iter().map(|v| (v - mean) * (v - mean)).sum::<f64>() / n;
    let std = var.sqrt();
    if std < 1e-12 {
        (vec![0.0; vals.len()], true)
    } else {
        (vals.iter().map(|v| (v - mean) / std).collect(), false)
    }
}

// ===========================================================================
// 6. `FORECAST(...)` TVF (Apache IoTDB 2.0.12 ForecastTableFunction)
// ===========================================================================

const FORECAST_MAX_INPUT_LEN: usize = 2880;
const FORECAST_DEFAULT_OUTPUT_LEN: usize = 96;

struct ForecastTvf;

#[async_trait]
impl TvfHandler for ForecastTvf {
    fn name(&self) -> &str {
        "FORECAST"
    }

    async fn execute(
        &self,
        ctx: &SessionContext,
        args: &TvfArgs,
        registry: &TvfRegistry,
        config: &TvfExecConfig,
        temp_counter: &mut usize,
    ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
        let (source_sql, partition_by, _order_by) =
            args.get_table(&["targets", "data", "input"], Some(0))?;
        let model_id = args
            .get_string(&["model_id", "model"], Some(1))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    "FORECAST requires non-empty 'MODEL_ID' parameter",
                )
            })?;
        let output_length = args
            .get_usize(&["output_length"], Some(2))?
            .unwrap_or(FORECAST_DEFAULT_OUTPUT_LEN);
        if output_length == 0 || output_length > 100_000 {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("FORECAST OUTPUT_LENGTH must be in 1..=100000, got {output_length}"),
            ));
        }
        let output_start_time = args.get_i64(&["output_start_time"], None)?;
        let output_interval = match args.get_duration_ms(&["output_interval"], None)? {
            Some(v) if v < 0 => {
                return Err(IoTDBError::status(
                    TSStatusCode::SemanticError,
                    format!("FORECAST OUTPUT_INTERVAL must be >= 0, got {v}"),
                ));
            }
            Some(0) => None,
            other => other,
        };
        let time_col_name = args
            .get_string(&["timecol", "time_col"], None)
            .unwrap_or_else(|| "time".to_string());
        let preserve_input = args
            .get_bool(&["preserve_input", "keep_input"], None)?
            .unwrap_or(false);
        let options_raw = args
            .get_string(&["model_options", "options"], None)
            .unwrap_or_default();
        let options = parse_forecast_options(&options_raw);

        let (schema, batches) =
            execute_data_source(ctx, &source_sql, registry, config, temp_counter).await?;
        let merged = concat_batches(&schema, &batches)?;

        let time_idx = find_column_index(&schema, &time_col_name)?;
        let part_indices = resolve_column_indices(&schema, &partition_by)?;
        let mut excluded: BTreeSet<usize> = part_indices.iter().copied().collect();
        excluded.insert(time_idx);

        // Target columns = all columns except timecol and partition columns; must be numeric.
        let mut target_indices = Vec::new();
        let mut target_ts_types = Vec::new();
        for (i, f) in schema.fields().iter().enumerate() {
            if excluded.contains(&i) {
                continue;
            }
            let ts_dt = arrow_to_forecast_ts_type(f.data_type()).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    format!(
                        "FORECAST target column '{}' has unsupported type {:?} (only INT32, INT64, FLOAT, DOUBLE allowed)",
                        f.name(),
                        f.data_type()
                    ),
                )
            })?;
            target_indices.push(i);
            target_ts_types.push(ts_dt);
        }
        if target_indices.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                "FORECAST TARGETS must contain at least one numeric target column",
            ));
        }

        // Build output schema: [partition_cols..., timecol, target_cols..., optional is_input].
        let mut out_fields: Vec<Field> = Vec::new();
        for &pi in &part_indices {
            out_fields.push(schema.field(pi).clone());
        }
        out_fields.push(
            Field::new(
                schema.field(time_idx).name(),
                ts_data_type_to_arrow(TSDataType::Timestamp),
                false,
            )
            .with_metadata(HashMap::from([(
                IOTDB_TYPE_META_KEY.to_string(),
                ts_data_type_tag(TSDataType::Timestamp).to_string(),
            )])),
        );
        for (&ti, &dt) in target_indices.iter().zip(target_ts_types.iter()) {
            out_fields.push(
                Field::new(schema.field(ti).name(), ts_data_type_to_arrow(dt), true).with_metadata(
                    HashMap::from([(
                        IOTDB_TYPE_META_KEY.to_string(),
                        ts_data_type_tag(dt).to_string(),
                    )]),
                ),
            );
        }
        if preserve_input {
            out_fields.push(
                Field::new("is_input", DataType::Boolean, false).with_metadata(HashMap::from([(
                    IOTDB_TYPE_META_KEY.to_string(),
                    ts_data_type_tag(TSDataType::Boolean).to_string(),
                )])),
            );
        }
        let out_schema = Arc::new(Schema::new(out_fields));

        if merged.num_rows() == 0 {
            return Ok((out_schema.clone(), vec![RecordBatch::new_empty(out_schema)]));
        }

        let times = extract_timestamps(merged.column(time_idx).as_ref())?;
        let partitions = group_rows_by_partition(&merged, &part_indices);

        // Per-output-column accumulators across all partitions.
        let mut out_part_row_refs: Vec<usize> = Vec::new();
        let mut out_times: Vec<i64> = Vec::new();
        let mut out_targets: Vec<Vec<Option<TsValue>>> = vec![Vec::new(); target_indices.len()];
        let mut out_is_input: Vec<bool> = Vec::new();

        let fallback_backend = DefaultStatForecastBackend;
        let backend: &dyn ForecastBackend = config
            .forecast_backend
            .as_deref()
            .unwrap_or(&fallback_backend);

        for mut row_indices in partitions.into_values() {
            row_indices.retain(|&ri| times[ri].is_some());
            if row_indices.is_empty() {
                continue;
            }
            row_indices.sort_by_key(|&ri| (times[ri].unwrap(), ri));
            let rep_row = row_indices[0];

            // Extract full partition series for preserve_input, and tail(2880) for inference.
            let full_times: Vec<i64> = row_indices.iter().map(|&ri| times[ri].unwrap()).collect();
            let full_cols: Vec<Vec<Option<TsValue>>> = target_indices
                .iter()
                .zip(target_ts_types.iter())
                .map(|(&ci, &dt)| {
                    extract_ts_numeric_values(merged.column(ci).as_ref(), dt, &row_indices)
                })
                .collect::<Result<Vec<_>>>()?;

            let tail_start = full_times.len().saturating_sub(FORECAST_MAX_INPUT_LEN);
            let req = ForecastTvfRequest {
                model_id: model_id.clone(),
                times: full_times[tail_start..].to_vec(),
                columns: target_ts_types
                    .iter()
                    .copied()
                    .zip(full_cols.iter().map(|c| c[tail_start..].to_vec()))
                    .collect(),
                output_length,
                output_start_time,
                output_interval,
                options: options.clone(),
            };

            let pred = backend.forecast(&req)?;

            if preserve_input {
                for i in 0..full_times.len() {
                    out_part_row_refs.push(rep_row);
                    out_times.push(full_times[i]);
                    for (ci, col) in full_cols.iter().enumerate() {
                        out_targets[ci].push(col[i].clone());
                    }
                    out_is_input.push(true);
                }
            }

            let pred_rows = pred.times.len();
            for i in 0..pred_rows {
                out_part_row_refs.push(rep_row);
                out_times.push(pred.times[i]);
                for (ci, &dt) in target_ts_types.iter().enumerate() {
                    let v = pred
                        .columns
                        .get(ci)
                        .and_then(|c| c.get(i))
                        .copied()
                        .flatten()
                        .map(|f| cast_f64_to_ts_value(f, dt));
                    out_targets[ci].push(v);
                }
                if preserve_input {
                    out_is_input.push(false);
                }
            }
        }

        // Assemble Arrow RecordBatch.
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(out_schema.fields().len());
        for &pi in &part_indices {
            arrays.push(take_array(merged.column(pi).as_ref(), &out_part_row_refs)?);
        }
        arrays.push(Arc::new(Int64Array::from(out_times)));
        for (vals, &dt) in out_targets.into_iter().zip(target_ts_types.iter()) {
            arrays.push(build_numeric_arrow_array(dt, &vals));
        }
        if preserve_input {
            let mut b = BooleanBuilder::with_capacity(out_is_input.len());
            for v in out_is_input {
                b.append_value(v);
            }
            arrays.push(Arc::new(b.finish()));
        }

        let batch = RecordBatch::try_new(Arc::clone(&out_schema), arrays).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("FORECAST TVF failed to build output batch: {e}"),
            )
        })?;
        Ok((out_schema, vec![batch]))
    }
}

fn parse_forecast_options(raw: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for pair in raw.split(',') {
        let p = pair.trim();
        if let Some((k, v)) = p.split_once('=') {
            let kk = k.trim();
            let vv = v.trim();
            if !kk.is_empty() {
                map.insert(kk.to_string(), vv.to_string());
            }
        }
    }
    map
}

fn arrow_to_forecast_ts_type(dt: &DataType) -> Option<TSDataType> {
    match dt {
        DataType::Int32 => Some(TSDataType::Int32),
        DataType::Int64 => Some(TSDataType::Int64),
        DataType::Float32 => Some(TSDataType::Float),
        DataType::Float64 => Some(TSDataType::Double),
        _ => None,
    }
}

fn extract_ts_numeric_values(
    col: &dyn Array,
    dt: TSDataType,
    row_indices: &[usize],
) -> Result<Vec<Option<TsValue>>> {
    let mut out = Vec::with_capacity(row_indices.len());
    match dt {
        TSDataType::Int32 => {
            let a = col.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                IoTDBError::status(TSStatusCode::InternalServerError, "expected Int32Array")
            })?;
            for &ri in row_indices {
                out.push((!a.is_null(ri)).then(|| TsValue::Int32(a.value(ri))));
            }
        }
        TSDataType::Int64 => {
            let a = col.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                IoTDBError::status(TSStatusCode::InternalServerError, "expected Int64Array")
            })?;
            for &ri in row_indices {
                out.push((!a.is_null(ri)).then(|| TsValue::Int64(a.value(ri))));
            }
        }
        TSDataType::Float => {
            let a = col.as_any().downcast_ref::<Float32Array>().ok_or_else(|| {
                IoTDBError::status(TSStatusCode::InternalServerError, "expected Float32Array")
            })?;
            for &ri in row_indices {
                out.push((!a.is_null(ri)).then(|| TsValue::Float(a.value(ri))));
            }
        }
        TSDataType::Double => {
            let a = col.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
                IoTDBError::status(TSStatusCode::InternalServerError, "expected Float64Array")
            })?;
            for &ri in row_indices {
                out.push((!a.is_null(ri)).then(|| TsValue::Double(a.value(ri))));
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("unsupported FORECAST target type {other:?}"),
            ));
        }
    }
    Ok(out)
}

fn cast_f64_to_ts_value(v: f64, dt: TSDataType) -> TsValue {
    match dt {
        TSDataType::Int32 => TsValue::Int32(v.round() as i32),
        TSDataType::Int64 => TsValue::Int64(v.round() as i64),
        TSDataType::Float => TsValue::Float(v as f32),
        _ => TsValue::Double(v),
    }
}

fn build_numeric_arrow_array(dt: TSDataType, vals: &[Option<TsValue>]) -> ArrayRef {
    match dt {
        TSDataType::Int32 => {
            let mut b = Int32Builder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Some(TsValue::Int32(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Int64 => {
            let mut b = Int64Builder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Some(TsValue::Int64(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Float => {
            let mut b = Float32Builder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Some(TsValue::Float(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        _ => {
            let mut b = Float64Builder::with_capacity(vals.len());
            for v in vals {
                match v {
                    Some(TsValue::Double(x)) => b.append_value(*x),
                    Some(TsValue::Float(x)) => b.append_value(f64::from(*x)),
                    Some(TsValue::Int32(x)) => b.append_value(f64::from(*x)),
                    Some(TsValue::Int64(x)) => b.append_value(*x as f64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    }
}

/// Built-in zero-dependency pure-Rust statistical forecast backend used when no external
/// [`ForecastBackend`] is injected on [`TvfExecConfig`].
struct DefaultStatForecastBackend;

impl ForecastBackend for DefaultStatForecastBackend {
    fn forecast(&self, req: &ForecastTvfRequest) -> Result<ForecastTvfResponse> {
        if req.times.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                "FORECAST input cannot be empty",
            ));
        }
        let interval = match req.output_interval {
            Some(iv) if iv > 0 => iv,
            _ if req.times.len() > 1 => {
                let span = i128::from(*req.times.last().unwrap()) - i128::from(req.times[0]);
                let iv = (span / ((req.times.len() - 1) as i128)).max(1);
                iv as i64
            }
            _ => 1,
        };
        let start_time = req
            .output_start_time
            .unwrap_or_else(|| req.times.last().unwrap().saturating_add(interval));
        let mut pred_times = Vec::with_capacity(req.output_length);
        for i in 0..req.output_length {
            pred_times.push(start_time.saturating_add((i as i64).saturating_mul(interval)));
        }

        let mid = req.model_id.to_ascii_lowercase();
        let mut pred_cols = Vec::with_capacity(req.columns.len());
        for (_, vals) in &req.columns {
            let nums: Vec<f64> = vals
                .iter()
                .filter_map(|v| match v {
                    Some(TsValue::Int32(x)) => Some(f64::from(*x)),
                    Some(TsValue::Int64(x)) => Some(*x as f64),
                    Some(TsValue::Float(x)) => Some(f64::from(*x)),
                    Some(TsValue::Double(x)) => Some(*x),
                    _ => None,
                })
                .collect();
            if nums.is_empty() {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "FORECAST input series is entirely NULL",
                ));
            }
            let preds = if mid.contains("linear") || mid == "ols" {
                stat_ols_linear(&nums, req.output_length)
            } else if mid == "naive_forecaster" || mid.contains("naive") {
                let p = req
                    .options
                    .get("season_length")
                    .or_else(|| req.options.get("period"))
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(1)
                    .max(1);
                let tail_start = nums.len().saturating_sub(p);
                let pat = &nums[tail_start..];
                (0..req.output_length).map(|i| pat[i % pat.len()]).collect()
            } else {
                let alpha = req
                    .options
                    .get("alpha")
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.4)
                    .clamp(0.01, 0.99);
                let beta = req
                    .options
                    .get("beta")
                    .and_then(|s| s.parse::<f64>().ok())
                    .unwrap_or(0.2)
                    .clamp(0.0, 0.99);
                stat_holt_double_exp(&nums, req.output_length, alpha, beta)
            };
            pred_cols.push(preds.into_iter().map(Some).collect());
        }

        Ok(ForecastTvfResponse {
            times: pred_times,
            columns: pred_cols,
        })
    }
}

fn stat_ols_linear(vals: &[f64], out_len: usize) -> Vec<f64> {
    let n = vals.len();
    if n == 1 {
        return vec![vals[0]; out_len];
    }
    let nf = n as f64;
    let sum_x = (n as f64 - 1.0) * nf / 2.0;
    let sum_x2 = (n as f64 - 1.0) * nf * (2.0 * nf - 1.0) / 6.0;
    let sum_y: f64 = vals.iter().sum();
    let sum_xy: f64 = vals.iter().enumerate().map(|(i, &y)| i as f64 * y).sum();
    let denom = nf * sum_x2 - sum_x * sum_x;
    let slope = if denom.abs() < 1e-12 {
        0.0
    } else {
        (nf * sum_xy - sum_x * sum_y) / denom
    };
    let intercept = (sum_y - slope * sum_x) / nf;
    (0..out_len)
        .map(|h| intercept + slope * (n + h) as f64)
        .collect()
}

fn stat_holt_double_exp(vals: &[f64], out_len: usize, alpha: f64, beta: f64) -> Vec<f64> {
    if vals.len() == 1 {
        return vec![vals[0]; out_len];
    }
    let mut level = vals[0];
    let mut trend = vals[1] - vals[0];
    for &y in &vals[1..] {
        let prev = level;
        level = alpha * y + (1.0 - alpha) * (level + trend);
        trend = beta * (level - prev) + (1.0 - beta) * trend;
    }
    (1..=out_len).map(|h| level + (h as f64) * trend).collect()
}

// ===========================================================================
// Shared Window, Arrow, & SQL Scanning Utilities
// ===========================================================================

fn containing_window_starts(t: i64, origin: i64, size: i64, slide: i64) -> Result<Vec<i64>> {
    let t128 = t as i128;
    let o128 = origin as i128;
    let sz128 = size as i128;
    let sl128 = slide as i128;
    let k_max = (t128 - o128).div_euclid(sl128);
    let k_min = (t128 - sz128 - o128).div_euclid(sl128) + 1;
    let count = (k_max - k_min + 1).max(0);
    if count > 10_000 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("window expansion too large ({count} windows per row); increase SLIDE"),
        ));
    }
    let mut starts = Vec::with_capacity(count as usize);
    for k in k_min..=k_max {
        let ws = o128 + k * sl128;
        if ws <= t128 && t128 < ws + sz128 && ws >= i64::MIN as i128 && ws <= i64::MAX as i128 {
            starts.push(ws as i64);
        }
    }
    Ok(starts)
}

/// Parse an IoTDB duration string (`10s`, `100ms`, `5m`, `1h30m`, `1d`) or raw integer ms into `i64` ms.
pub fn parse_duration_ms(raw: &str) -> Result<i64> {
    let s = raw.trim().trim_matches('\'').trim_matches('"').trim();
    if s.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "empty duration literal",
        ));
    }
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut total_ms: i64 = 0;
    let mut parsed_any = false;
    while i < n {
        while i < n && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= n {
            break;
        }
        let num_start = i;
        while i < n && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == num_start {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid duration literal '{raw}'"),
            ));
        }
        let val: i64 = s[num_start..i].parse().map_err(|_| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid duration number in '{raw}'"),
            )
        })?;
        let unit_start = i;
        while i < n && bytes[i].is_ascii_alphabetic() {
            i += 1;
        }
        let unit = s[unit_start..i].to_ascii_lowercase();
        let mult: i64 = match unit.as_str() {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            "mo" => 2_592_000_000,
            "y" => 31_536_000_000,
            "" => 1,
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("unsupported duration unit '{other}' in '{raw}'"),
                ));
            }
        };
        total_ms = total_ms
            .checked_add(val.saturating_mul(mult))
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("duration overflow in '{raw}'"),
                )
            })?;
        parsed_any = true;
    }
    if !parsed_any {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid duration literal '{raw}'"),
        ));
    }
    Ok(total_ms)
}

fn iotdb_field(name: &str, dt: TSDataType, nullable: bool) -> Field {
    let mut meta = HashMap::new();
    meta.insert(
        IOTDB_TYPE_META_KEY.to_string(),
        ts_data_type_tag(dt).to_string(),
    );
    Field::new(name, ts_data_type_to_arrow(dt), nullable).with_metadata(meta)
}

fn append_window_start_end_schema(schema: &SchemaRef) -> SchemaRef {
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(iotdb_field("window_start", TSDataType::Timestamp, false));
    fields.push(iotdb_field("window_end", TSDataType::Timestamp, false));
    Arc::new(Schema::new(fields))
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
    for (ci, field) in schema.fields().iter().enumerate() {
        cols.push(concat_column(field.data_type(), batches, ci, total_rows)?);
    }
    RecordBatch::try_new(Arc::clone(schema), cols)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
}

fn concat_column(
    dt: &DataType,
    batches: &[RecordBatch],
    col_idx: usize,
    total_rows: usize,
) -> Result<ArrayRef> {
    match dt {
        DataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(total_rows);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let mut b = Int32Builder::with_capacity(total_rows);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int32Array>()
                    .unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let mut b = Int64Builder::with_capacity(total_rows);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let mut b = Float32Builder::with_capacity(total_rows);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let mut b = Float64Builder::with_capacity(total_rows);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let mut b = StringBuilder::with_capacity(total_rows, total_rows * 16);
            for batch in batches {
                let col = batch.column(col_idx);
                for i in 0..col.len() {
                    if let Some(s) = array_str_at(col.as_ref(), i) {
                        b.append_value(&s);
                    } else {
                        b.append_null();
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let mut b = BinaryBuilder::with_capacity(total_rows, total_rows * 16);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<BinaryArray>()
                    .unwrap();
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Timestamp(_, _) => {
            let mut b = Int64Builder::with_capacity(total_rows);
            for batch in batches {
                let a = batch
                    .column(col_idx)
                    .as_any()
                    .downcast_ref::<TimestampMillisecondArray>()
                    .ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::UnsupportedOperation,
                            format!("unsupported timestamp array in TVF: {dt:?}"),
                        )
                    })?;
                for i in 0..a.len() {
                    if a.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(a.value(i));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported Arrow column type in TVF: {other:?}"),
        )),
    }
}

fn take_rows(batch: &RecordBatch, indices: &[usize]) -> Result<RecordBatch> {
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(batch.num_columns());
    for ci in 0..batch.num_columns() {
        cols.push(take_array(batch.column(ci).as_ref(), indices)?);
    }
    RecordBatch::try_new(batch.schema(), cols)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
}

fn take_rows_with_window_bounds(
    batch: &RecordBatch,
    indices: &[usize],
    w_starts: &[i64],
    w_ends: &[i64],
) -> Result<RecordBatch> {
    let taken = take_rows(batch, indices)?;
    let out_schema = append_window_start_end_schema(&batch.schema());
    let mut cols: Vec<ArrayRef> = taken.columns().to_vec();
    cols.push(Arc::new(Int64Array::from(w_starts.to_vec())));
    cols.push(Arc::new(Int64Array::from(w_ends.to_vec())));
    RecordBatch::try_new(out_schema, cols)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))
}

fn take_array(arr: &dyn Array, indices: &[usize]) -> Result<ArrayRef> {
    match arr.data_type() {
        DataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            let mut b = BooleanBuilder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            let mut b = Int32Builder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            let mut b = Int64Builder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::UInt64 => {
            let a = arr.as_any().downcast_ref::<UInt64Array>().unwrap();
            let mut b = Int64Builder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i) as i64);
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            let mut b = Float32Builder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            let mut b = Float64Builder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => {
            let mut b = StringBuilder::with_capacity(indices.len(), indices.len() * 16);
            for &i in indices {
                if let Some(s) = array_str_at(arr, i) {
                    b.append_value(&s);
                } else {
                    b.append_null();
                }
            }
            Ok(Arc::new(b.finish()))
        }
        DataType::Binary => {
            let a = arr.as_any().downcast_ref::<BinaryArray>().unwrap();
            let mut b = BinaryBuilder::with_capacity(indices.len(), indices.len() * 16);
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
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
                        format!("unsupported timestamp type in TVF: {:?}", arr.data_type()),
                    )
                })?;
            let mut b = Int64Builder::with_capacity(indices.len());
            for &i in indices {
                if a.is_null(i) {
                    b.append_null();
                } else {
                    b.append_value(a.value(i));
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported Arrow column type in TVF take: {other:?}"),
        )),
    }
}

fn build_tsvalue_array<'a, I>(dt: TSDataType, iter: I, cap: usize) -> ArrayRef
where
    I: Iterator<Item = Option<&'a TsValue>>,
{
    match dt {
        TSDataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(cap);
            for v in iter {
                match v {
                    Some(TsValue::Boolean(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Int32 | TSDataType::Date => {
            let mut b = Int32Builder::with_capacity(cap);
            for v in iter {
                match v {
                    Some(TsValue::Int32(x) | TsValue::Date(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Int64 | TSDataType::Timestamp => {
            let mut b = Int64Builder::with_capacity(cap);
            for v in iter {
                match v {
                    Some(TsValue::Int64(x) | TsValue::Timestamp(x)) => b.append_value(*x),
                    Some(TsValue::Int32(x)) => b.append_value(*x as i64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Float => {
            let mut b = Float32Builder::with_capacity(cap);
            for v in iter {
                match v {
                    Some(TsValue::Float(x)) => b.append_value(*x),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Double => {
            let mut b = Float64Builder::with_capacity(cap);
            for v in iter {
                match v {
                    Some(TsValue::Double(x)) => b.append_value(*x),
                    Some(TsValue::Float(x)) => b.append_value(*x as f64),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        TSDataType::Blob | TSDataType::Object => {
            let mut b = BinaryBuilder::with_capacity(cap, cap * 16);
            for v in iter {
                match v {
                    Some(TsValue::Blob(x)) => b.append_value(x.values()),
                    _ => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
        _ => {
            let mut b = StringBuilder::with_capacity(cap, cap * 16);
            for v in iter {
                match v {
                    Some(TsValue::Text(x) | TsValue::String(x)) => {
                        b.append_value(String::from_utf8_lossy(x.values()));
                    }
                    Some(other) => b.append_value(other.to_canonical_json().to_string()),
                    None => b.append_null(),
                }
            }
            Arc::new(b.finish())
        }
    }
}

fn find_column_index(schema: &SchemaRef, name: &str) -> Result<usize> {
    let target = name.trim().trim_matches('"').trim_matches('`');
    schema
        .fields()
        .iter()
        .position(|f| f.name().eq_ignore_ascii_case(target))
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ColumnNotExists,
                format!("column '{target}' not found in TVF input schema"),
            )
        })
}

fn resolve_column_indices(schema: &SchemaRef, names: &[String]) -> Result<Vec<usize>> {
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        out.push(find_column_index(schema, name)?);
    }
    Ok(out)
}

fn find_first_numeric_column(schema: &SchemaRef, skip_idx: Option<usize>) -> Option<usize> {
    schema.fields().iter().enumerate().find_map(|(i, f)| {
        if skip_idx == Some(i) {
            return None;
        }
        let is_ts = f
            .metadata()
            .get(IOTDB_TYPE_META_KEY)
            .is_some_and(|t| t == "TIMESTAMP");
        if is_ts {
            return None;
        }
        matches!(
            f.data_type(),
            DataType::Int32 | DataType::Int64 | DataType::Float32 | DataType::Float64
        )
        .then_some(i)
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
                        format!("unsupported timestamp column type: {:?}", arr.data_type()),
                    )
                })?;
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i)));
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("TIMECOL must be TIMESTAMP/INT64, got {other:?}"),
            ));
        }
    }
    Ok(out)
}

fn extract_f64_values(arr: &dyn Array) -> Result<Vec<Option<f64>>> {
    let n = arr.len();
    let mut out = Vec::with_capacity(n);
    match arr.data_type() {
        DataType::Float64 => {
            let a = arr.as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i)));
            }
        }
        DataType::Float32 => {
            let a = arr.as_any().downcast_ref::<Float32Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i) as f64));
            }
        }
        DataType::Int64 => {
            let a = arr.as_any().downcast_ref::<Int64Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i) as f64));
            }
        }
        DataType::Int32 => {
            let a = arr.as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| a.value(i) as f64));
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("VALUECOL must be numeric, got {other:?}"),
            ));
        }
    }
    Ok(out)
}

fn group_rows_by_partition(
    batch: &RecordBatch,
    part_indices: &[usize],
) -> BTreeMap<Vec<Option<String>>, Vec<usize>> {
    let mut groups: BTreeMap<Vec<Option<String>>, Vec<usize>> = BTreeMap::new();
    if part_indices.is_empty() {
        groups.insert(Vec::new(), (0..batch.num_rows()).collect());
        return groups;
    }
    for ri in 0..batch.num_rows() {
        let mut key = Vec::with_capacity(part_indices.len());
        for &ci in part_indices {
            key.push(array_key_string(batch.column(ci).as_ref(), ri));
        }
        groups.entry(key).or_default().push(ri);
    }
    groups
}

fn array_str_at(arr: &dyn Array, idx: usize) -> Option<String> {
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
        _ => None,
    }
}

fn array_key_string(arr: &dyn Array, idx: usize) -> Option<String> {
    if arr.is_null(idx) {
        return None;
    }
    match arr.data_type() {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => array_str_at(arr, idx),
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

fn read_ident(sql: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    if start >= bytes.len() || !(bytes[start].is_ascii_alphabetic() || bytes[start] == b'_') {
        return None;
    }
    let mut end = start + 1;
    while end < bytes.len() && is_ident_char(bytes[end]) {
        end += 1;
    }
    Some((&sql[start..end], end))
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

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    let mut i = 0usize;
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
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start <= s.len() {
        out.push(&s[start..]);
    }
    out
}

fn split_top_level_fat_arrow(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i + 1 < bytes.len() {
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
            b')' => depth = depth.saturating_sub(1),
            b'=' if depth == 0 && bytes[i + 1] == b'>' => {
                return Some((&s[..i], &s[i + 2..]));
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn split_top_level_two_words<'a>(s: &'a str, w1: &str, w2: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i + w1.len() <= n {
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
                if depth == 0
                    && bytes[i..i + w1.len()].eq_ignore_ascii_case(w1.as_bytes())
                    && is_word_boundary(bytes, i, w1.len())
                {
                    let after_w1 = skip_ws(bytes, i + w1.len());
                    if after_w1 + w2.len() <= n
                        && bytes[after_w1..after_w1 + w2.len()].eq_ignore_ascii_case(w2.as_bytes())
                        && is_word_boundary(bytes, after_w1, w2.len())
                    {
                        return Some((&s[..i], &s[after_w1 + w2.len()..]));
                    }
                }
                i += 1;
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::execute_query_sql_with_tvf_config;

    struct CustomForecastStubTvf;

    #[async_trait]
    impl TvfHandler for CustomForecastStubTvf {
        fn name(&self) -> &str {
            "FORECAST"
        }

        async fn execute(
            &self,
            _ctx: &SessionContext,
            args: &TvfArgs,
            _registry: &TvfRegistry,
            _config: &TvfExecConfig,
            _temp_counter: &mut usize,
        ) -> Result<(SchemaRef, Vec<RecordBatch>)> {
            let model = args
                .get_string(&["model_id"], Some(0))
                .unwrap_or_else(|| "default".to_string());
            let horizon = args.get_i64(&["output_length"], None)?.unwrap_or(2);
            let schema = Arc::new(Schema::new(vec![
                Field::new("step", DataType::Int64, false),
                Field::new("model", DataType::Utf8, false),
            ]));
            let steps: Vec<i64> = (1..=horizon).collect();
            let models: Vec<&str> = vec![model.as_str(); steps.len()];
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(steps)) as ArrayRef,
                    Arc::new(StringArray::from(models)) as ArrayRef,
                ],
            )
            .unwrap();
            Ok((schema, vec![batch]))
        }
    }

    #[tokio::test]
    async fn tvf_registry_supports_custom_extension_handlers() {
        let mut reg = TvfRegistry::with_builtins();
        reg.register(Arc::new(CustomForecastStubTvf));
        let rs = execute_query_sql_with_tvf_config(
            "SELECT step, model FROM FORECAST(MODEL_ID => 'timer_xl', OUTPUT_LENGTH => 3) ORDER BY step",
            vec![],
            TvfExecConfig::allow_all(),
            reg,
        )
        .await
        .unwrap();
        assert_eq!(rs.row_count, 3);
        assert_eq!(rs.columns[0].values[2], Some(TsValue::Int64(3)));
        assert_eq!(
            rs.columns[1].values[0],
            Some(TsValue::String(tsfile::utils::Binary::from("timer_xl")))
        );
    }

    #[test]
    fn parse_duration_ms_handles_units_and_compounds() {
        assert_eq!(parse_duration_ms("1000").unwrap(), 1000);
        assert_eq!(parse_duration_ms("500ms").unwrap(), 500);
        assert_eq!(parse_duration_ms("10s").unwrap(), 10_000);
        assert_eq!(parse_duration_ms("2m").unwrap(), 120_000);
        assert_eq!(parse_duration_ms("1h30m").unwrap(), 5_400_000);
    }
}
