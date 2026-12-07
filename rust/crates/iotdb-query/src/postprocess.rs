// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/execution/operator/process/fill/*.java

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::engine::QueryResultSet;

/// Parsed IoTDB `FILL METHOD (...)` clause.
#[derive(Debug, Clone, PartialEq)]
pub enum FillMethod {
    Previous,
    Linear,
    Constant(String),
}

/// Extract a trailing `FILL METHOD (PREVIOUS | LINEAR | CONSTANT <val>)` clause from `sql`,
/// returning `(inner_sql, Option<FillMethod>)`.
pub fn strip_fill_clause(sql: &str) -> Result<(String, Option<FillMethod>)> {
    let upper = sql.to_ascii_uppercase();
    let Some(pos) = upper.rfind(" FILL ") else {
        return Ok((sql.to_string(), None));
    };
    let inner = sql[..pos].trim().to_string();
    let tail = sql[pos + 6..].trim();
    let tail_up = tail.to_ascii_uppercase();

    let spec = if let Some(after_method) = tail_up.strip_prefix("METHOD") {
        let offset = tail.len() - after_method.len();
        tail[offset..].trim()
    } else {
        tail
    };
    let spec = spec
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .unwrap_or(spec)
        .trim();
    let spec_up = spec.to_ascii_uppercase();

    let method = if spec_up.starts_with("PREVIOUS") {
        FillMethod::Previous
    } else if spec_up.starts_with("LINEAR") {
        FillMethod::Linear
    } else if spec_up.starts_with("CONSTANT") {
        let val = spec[8..].trim().trim_matches('\'').to_string();
        FillMethod::Constant(val)
    } else {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("unsupported FILL method: '{spec}'"),
        ));
    };

    Ok((inner, Some(method)))
}

/// Apply `FillMethod` in-place to `NULL` values in `result`.
pub fn apply_fill(result: &mut QueryResultSet, method: &FillMethod) -> Result<()> {
    let n = result.row_count;
    if n == 0 {
        return Ok(());
    }

    // Extract time column values if present (needed for LINEAR interpolation).
    let time_vals: Vec<Option<i64>> = result
        .columns
        .iter()
        .find(|c| c.data_type == TSDataType::Timestamp || c.name.eq_ignore_ascii_case("time"))
        .map(|tc| {
            tc.values
                .iter()
                .map(|v| match v {
                    Some(TsValue::Timestamp(t) | TsValue::Int64(t)) => Some(*t),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_else(|| (0..n as i64).map(Some).collect());

    for col in &mut result.columns {
        if col.data_type == TSDataType::Timestamp || col.name.eq_ignore_ascii_case("time") {
            continue;
        }
        match method {
            FillMethod::Previous => {
                let mut last: Option<TsValue> = None;
                for slot in &mut col.values {
                    if let Some(v) = slot {
                        last = Some(v.clone());
                    } else if let Some(ref prev) = last {
                        *slot = Some(prev.clone());
                    }
                }
            }
            FillMethod::Constant(raw) => {
                if let Some(fill_v) = parse_constant_for_type(raw, col.data_type) {
                    for slot in &mut col.values {
                        if slot.is_none() {
                            *slot = Some(fill_v.clone());
                        }
                    }
                }
            }
            FillMethod::Linear => {
                // Linear interpolation between nearest non-null previous and next numeric values.
                let mut i = 0;
                while i < n {
                    if col.values[i].is_some() {
                        i += 1;
                        continue;
                    }
                    let start = i;
                    while i < n && col.values[i].is_none() {
                        i += 1;
                    }
                    let end = i; // first non-null after gap (or n)
                    if start > 0 && end < n {
                        if let (Some(t0), Some(t1), Some(v0), Some(v1)) = (
                            time_vals[start - 1],
                            time_vals[end],
                            col.values[start - 1].as_ref().and_then(tsval_as_f64),
                            col.values[end].as_ref().and_then(tsval_as_f64),
                        ) {
                            let dt = (t1 - t0) as f64;
                            if dt != 0.0 {
                                for (k, slot) in col.values[start..end].iter_mut().enumerate() {
                                    if let Some(tk) = time_vals[start + k] {
                                        let ratio = (tk - t0) as f64 / dt;
                                        let interp = v0 + (v1 - v0) * ratio;
                                        *slot = f64_to_tsval(interp, col.data_type);
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn parse_constant_for_type(raw: &str, dt: TSDataType) -> Option<TsValue> {
    match dt {
        TSDataType::Boolean => raw.parse::<bool>().ok().map(TsValue::Boolean),
        TSDataType::Int32 => raw.parse::<i32>().ok().map(TsValue::Int32),
        TSDataType::Int64 => raw.parse::<i64>().ok().map(TsValue::Int64),
        TSDataType::Float => raw.parse::<f32>().ok().map(TsValue::Float),
        TSDataType::Double => raw.parse::<f64>().ok().map(TsValue::Double),
        TSDataType::String => Some(TsValue::String(Binary::from(raw))),
        TSDataType::Text => Some(TsValue::Text(Binary::from(raw))),
        _ => None,
    }
}

fn tsval_as_f64(v: &TsValue) -> Option<f64> {
    match v {
        TsValue::Int32(x) => Some(*x as f64),
        TsValue::Int64(x) => Some(*x as f64),
        TsValue::Float(x) => Some(*x as f64),
        TsValue::Double(x) => Some(*x),
        _ => None,
    }
}

fn f64_to_tsval(v: f64, dt: TSDataType) -> Option<TsValue> {
    match dt {
        TSDataType::Int32 => Some(TsValue::Int32(v.round() as i32)),
        TSDataType::Int64 => Some(TsValue::Int64(v.round() as i64)),
        TSDataType::Float => Some(TsValue::Float(v as f32)),
        TSDataType::Double => Some(TsValue::Double(v)),
        _ => None,
    }
}
