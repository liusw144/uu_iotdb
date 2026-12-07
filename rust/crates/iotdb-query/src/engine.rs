// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/planner/RelationalModelPlanner.java

use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    LargeStringArray, RecordBatch, StringArray, StringViewArray, TimestampMillisecondArray,
    UInt64Array,
};
use arrow_schema::{DataType, Field};
use datafusion::catalog::MemorySchemaProvider;
use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::functions::register_iotdb_functions;
use crate::postprocess::{apply_fill, strip_fill_clause};
use crate::provider::{IoTDBTableProvider, IOTDB_TYPE_META_KEY};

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
    let dyn_tables: Vec<(String, Arc<dyn TableProvider>)> = tables
        .into_iter()
        .map(|(n, p)| (n, p as Arc<dyn TableProvider>))
        .collect();
    execute_query_with_providers(sql, dyn_tables).await
}

/// Execute a table-model `SELECT` SQL query over arbitrary DataFusion [`TableProvider`]s
/// (used by both standalone `IoTDBTableProvider` and distributed `ExchangeTableProvider`).
pub async fn execute_query_with_providers(
    sql: &str,
    tables: Vec<(String, Arc<dyn TableProvider>)>,
) -> Result<QueryResultSet> {
    let ctx = SessionContext::new();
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

    let (base_sql, fill_method) = strip_fill_clause(sql)?;
    let rewritten = rewrite_iotdb_query_sql(&base_sql);
    let df = ctx.sql(&rewritten).await.map_err(df_err)?;
    let schema = df.schema().as_arrow().clone();
    let batches = df.collect().await.map_err(df_err)?;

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
    let ctx = SessionContext::new();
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
    let rewritten = rewrite_iotdb_query_sql(&base_sql);
    let df = ctx.sql(&rewritten).await.map_err(df_err)?;
    let plan_str = df.logical_plan().display_indent().to_string();
    Ok(plan_str.lines().map(|l| l.to_string()).collect())
}

/// Rewrite IoTDB-specific query syntax (bare duration literals like `5s`, `100ms` and
/// `CAST(... AS INT32/INT64/STRING/TEXT)`) into DataFusion-compatible SQL.
fn rewrite_iotdb_query_sql(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n + 16);
    let mut i = 0;

    while i < n {
        let b = bytes[i];
        if b == b'\'' || b == b'"' || b == b'`' {
            let q = b;
            out.push(b as char);
            i += 1;
            while i < n {
                let c = bytes[i];
                out.push(c as char);
                i += 1;
                if c == q {
                    if i < n && bytes[i] == q {
                        out.push(bytes[i] as char);
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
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
            let after_as = prev_trimmed.len() >= 2
                && prev_trimmed[prev_trimmed.len() - 2..].eq_ignore_ascii_case("AS")
                && (prev_trimmed.len() == 2
                    || !prev_trimmed.as_bytes()[prev_trimmed.len() - 3].is_ascii_alphanumeric());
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
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => {
            if tag == Some("TIMESTAMP") {
                TSDataType::Timestamp
            } else {
                TSDataType::Int64
            }
        }
        DataType::Float32 => TSDataType::Float,
        DataType::Float64 => TSDataType::Double,
        DataType::Timestamp(_, _) => TSDataType::Timestamp,
        DataType::Binary | DataType::LargeBinary => TSDataType::Blob,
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
        DataType::Boolean => {
            let a = arr.as_any().downcast_ref::<BooleanArray>().unwrap();
            for i in 0..n {
                out.push((!a.is_null(i)).then(|| TsValue::Boolean(a.value(i))));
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
        DataType::Timestamp(_, _) => {
            if let Some(a) = arr.as_any().downcast_ref::<TimestampMillisecondArray>() {
                for i in 0..n {
                    out.push((!a.is_null(i)).then(|| TsValue::Timestamp(a.value(i))));
                }
            } else {
                for _ in 0..n {
                    out.push(None);
                }
            }
        }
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
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported Arrow output type in query result: {other:?}"),
            ));
        }
    }
    Ok(())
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
