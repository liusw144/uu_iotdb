// Ported from:
// - iotdb-api/udf-api/src/main/java/org/apache/iotdb/udf/api/
// - library-udf/src/main/java/org/apache/iotdb/library/

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{Array, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::bridge::{ColumnarBatchBridge, PluginExecutor};
use crate::jvm::PluginKind;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UdfModel {
    Tree,
    Table,
    Both,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum UdfType {
    Udtf,
    Udaf,
    ScalarFunction,
    AggregateFunction,
    TableFunction,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UdfMetadata {
    pub name: String,
    pub class_name: String,
    pub model: UdfModel,
    pub udf_type: UdfType,
    pub jar_path: Option<PathBuf>,
    pub builtin: bool,
}

struct UdfEntry {
    meta: UdfMetadata,
    executor: Arc<dyn PluginExecutor>,
}

/// Manages `CREATE / DROP / SHOW FUNCTION` and executes both built-in `library-udf`
/// functions and external plugin UDFs (via `ColumnarBatchBridge`).
#[derive(Default)]
pub struct UdfManager {
    functions: RwLock<BTreeMap<String, UdfEntry>>,
}

impl UdfManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a `UdfManager` pre-loaded with IoTDB `library-udf` analytics functions.
    pub fn with_library_udfs() -> Self {
        let mgr = Self::new();
        mgr.register_library_udfs();
        mgr
    }

    pub fn register_library_udfs(&self) {
        let builtins: Vec<(UdfMetadata, Arc<dyn PluginExecutor>)> = vec![
            (
                builtin_meta(
                    "iqr",
                    "org.apache.iotdb.library.anomaly.UDTFIQR",
                    UdfType::Udtf,
                ),
                Arc::new(LibraryIqrUdf),
            ),
            (
                builtin_meta(
                    "ksigma",
                    "org.apache.iotdb.library.anomaly.UDTFKSigma",
                    UdfType::Udtf,
                ),
                Arc::new(LibraryKSigmaUdf { k: 3.0 }),
            ),
            (
                builtin_meta(
                    "zscore",
                    "org.apache.iotdb.library.dprofile.UDTFZScore",
                    UdfType::Udtf,
                ),
                Arc::new(LibraryZScoreUdf),
            ),
            (
                builtin_meta(
                    "minmax",
                    "org.apache.iotdb.library.dprofile.UDTFMinMax",
                    UdfType::Udtf,
                ),
                Arc::new(LibraryMinMaxUdf),
            ),
            (
                builtin_meta(
                    "derivative",
                    "org.apache.iotdb.library.series.UDTFDerivative",
                    UdfType::Udtf,
                ),
                Arc::new(LibraryDerivativeUdf),
            ),
            (
                builtin_meta(
                    "integral",
                    "org.apache.iotdb.library.dprofile.UDAFIntegral",
                    UdfType::Udaf,
                ),
                Arc::new(LibraryIntegralUdf),
            ),
            (
                builtin_meta(
                    "moving_average",
                    "org.apache.iotdb.library.dprofile.UDTFMovingAverage",
                    UdfType::Udtf,
                ),
                Arc::new(LibraryMovingAverageUdf { window: 3 }),
            ),
        ];
        for (meta, exec) in builtins {
            let _ = self.create_function(meta, exec);
        }
    }

    /// `CREATE FUNCTION <name> AS '<class_name>' [USING URI '<jar>']`
    pub fn create_function(
        &self,
        meta: UdfMetadata,
        executor: Arc<dyn PluginExecutor>,
    ) -> Result<()> {
        let key = meta.name.to_ascii_lowercase();
        let mut guard = self.functions.write();
        if guard.contains_key(&key) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("UDF '{}' already exists", meta.name),
            ));
        }
        guard.insert(key, UdfEntry { meta, executor });
        Ok(())
    }

    /// `DROP FUNCTION <name>`
    pub fn drop_function(&self, name: &str) -> Result<()> {
        let key = name.to_ascii_lowercase();
        let mut guard = self.functions.write();
        match guard.get(&key) {
            None => Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("UDF '{name}' does not exist"),
            )),
            Some(entry) if entry.meta.builtin => Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("cannot drop built-in UDF '{name}'"),
            )),
            Some(_) => {
                guard.remove(&key);
                Ok(())
            }
        }
    }

    /// `SHOW FUNCTIONS`
    pub fn show_functions(&self) -> Vec<UdfMetadata> {
        self.functions
            .read()
            .values()
            .map(|e| e.meta.clone())
            .collect()
    }

    /// Invokes a registered UDF over an Arrow `RecordBatch` (external JAR UDFs traverse
    /// `ColumnarBatchBridge::invoke_over_ipc`).
    pub fn invoke(&self, name: &str, input: &RecordBatch) -> Result<RecordBatch> {
        let key = name.to_ascii_lowercase();
        let (exec, use_ipc) = {
            let guard = self.functions.read();
            let entry = guard.get(&key).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::ExecuteStatementError,
                    format!("UDF '{name}' is not registered"),
                )
            })?;
            (Arc::clone(&entry.executor), entry.meta.jar_path.is_some())
        };
        if use_ipc {
            ColumnarBatchBridge::invoke_over_ipc(exec.as_ref(), input)
        } else {
            exec.execute_batch(input)
        }
    }
}

fn builtin_meta(name: &str, class_name: &str, udf_type: UdfType) -> UdfMetadata {
    UdfMetadata {
        name: name.to_string(),
        class_name: class_name.to_string(),
        model: UdfModel::Both,
        udf_type,
        jar_path: None,
        builtin: true,
    }
}

fn extract_time_val_cols(input: &RecordBatch) -> Result<(Vec<i64>, Vec<f64>)> {
    if input.num_columns() < 2 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "UDF input batch must contain at least (time, value) columns",
        ));
    }
    let times = input
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                "column 0 must be Int64 time",
            )
        })?;
    let vals = input
        .column(1)
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                "column 1 must be Float64 value",
            )
        })?;
    let mut ts_out = Vec::with_capacity(input.num_rows());
    let mut val_out = Vec::with_capacity(input.num_rows());
    for i in 0..input.num_rows() {
        if !vals.is_null(i) {
            ts_out.push(times.value(i));
            val_out.push(vals.value(i));
        }
    }
    Ok((ts_out, val_out))
}

fn build_time_val_batch(out_col: &str, times: Vec<i64>, vals: Vec<f64>) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("time", DataType::Int64, false),
        Field::new(out_col, DataType::Float64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(times)),
            Arc::new(Float64Array::from(vals)),
        ],
    )
    .map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("arrow batch: {e}"),
        )
    })
}

/// `library-udf`: `iqr` anomaly detector (returns anomalous points outside `[Q1 - 1.5*IQR, Q3 + 1.5*IQR]`).
pub struct LibraryIqrUdf;
impl PluginExecutor for LibraryIqrUdf {
    fn name(&self) -> &str {
        "iqr"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        if vals.len() < 4 {
            return build_time_val_batch("iqr", Vec::new(), Vec::new());
        }
        let mut sorted = vals.clone();
        sorted.sort_by(|a, b| a.total_cmp(b));
        let q1 = sorted[sorted.len() / 4];
        let q3 = sorted[(sorted.len() * 3) / 4];
        let iqr = q3 - q1;
        let lo = q1 - 1.5 * iqr;
        let hi = q3 + 1.5 * iqr;
        let mut out_t = Vec::new();
        let mut out_v = Vec::new();
        for (t, v) in ts.into_iter().zip(vals) {
            if v < lo || v > hi {
                out_t.push(t);
                out_v.push(v);
            }
        }
        build_time_val_batch("iqr", out_t, out_v)
    }
}

/// `library-udf`: `ksigma` anomaly detector (`|x - mean| > k * stddev`).
pub struct LibraryKSigmaUdf {
    pub k: f64,
}
impl PluginExecutor for LibraryKSigmaUdf {
    fn name(&self) -> &str {
        "ksigma"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        if vals.is_empty() {
            return build_time_val_batch("ksigma", Vec::new(), Vec::new());
        }
        let n = vals.len() as f64;
        let mean = vals.iter().sum::<f64>() / n;
        let var = vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n;
        let std = var.sqrt();
        let mut out_t = Vec::new();
        let mut out_v = Vec::new();
        for (t, v) in ts.into_iter().zip(vals) {
            if (v - mean).abs() > self.k * std {
                out_t.push(t);
                out_v.push(v);
            }
        }
        build_time_val_batch("ksigma", out_t, out_v)
    }
}

/// `library-udf`: `zscore` standardization.
pub struct LibraryZScoreUdf;
impl PluginExecutor for LibraryZScoreUdf {
    fn name(&self) -> &str {
        "zscore"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        if vals.is_empty() {
            return build_time_val_batch("zscore", Vec::new(), Vec::new());
        }
        let n = vals.len() as f64;
        let mean = vals.iter().sum::<f64>() / n;
        let std = (vals.iter().map(|v| (v - mean).powi(2)).sum::<f64>() / n).sqrt();
        let out_v = if std == 0.0 {
            vec![0.0; vals.len()]
        } else {
            vals.into_iter().map(|v| (v - mean) / std).collect()
        };
        build_time_val_batch("zscore", ts, out_v)
    }
}

/// `library-udf`: `minmax` normalization.
pub struct LibraryMinMaxUdf;
impl PluginExecutor for LibraryMinMaxUdf {
    fn name(&self) -> &str {
        "minmax"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        if vals.is_empty() {
            return build_time_val_batch("minmax", Vec::new(), Vec::new());
        }
        let min = vals.iter().copied().fold(f64::INFINITY, f64::min);
        let max = vals.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        let span = max - min;
        let out_v = if span == 0.0 {
            vec![0.0; vals.len()]
        } else {
            vals.into_iter().map(|v| (v - min) / span).collect()
        };
        build_time_val_batch("minmax", ts, out_v)
    }
}

/// `library-udf`: `derivative` (`dv / dt`).
pub struct LibraryDerivativeUdf;
impl PluginExecutor for LibraryDerivativeUdf {
    fn name(&self) -> &str {
        "derivative"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        if ts.len() < 2 {
            return build_time_val_batch("derivative", Vec::new(), Vec::new());
        }
        let mut out_t = Vec::with_capacity(ts.len() - 1);
        let mut out_v = Vec::with_capacity(ts.len() - 1);
        for i in 1..ts.len() {
            let dt = (ts[i] - ts[i - 1]) as f64;
            if dt != 0.0 {
                out_t.push(ts[i]);
                out_v.push((vals[i] - vals[i - 1]) / dt);
            }
        }
        build_time_val_batch("derivative", out_t, out_v)
    }
}

/// `library-udf`: `integral` (trapezoidal rule over time).
pub struct LibraryIntegralUdf;
impl PluginExecutor for LibraryIntegralUdf {
    fn name(&self) -> &str {
        "integral"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        if ts.len() < 2 {
            return build_time_val_batch("integral", vec![0], vec![0.0]);
        }
        let mut area = 0.0;
        for i in 1..ts.len() {
            let dt = (ts[i] - ts[i - 1]) as f64;
            area += 0.5 * (vals[i] + vals[i - 1]) * dt;
        }
        build_time_val_batch("integral", vec![ts[0]], vec![area])
    }
}

/// `library-udf`: `moving_average` (sliding window).
pub struct LibraryMovingAverageUdf {
    pub window: usize,
}
impl PluginExecutor for LibraryMovingAverageUdf {
    fn name(&self) -> &str {
        "moving_average"
    }
    fn kind(&self) -> PluginKind {
        PluginKind::Udf
    }
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch> {
        let (ts, vals) = extract_time_val_cols(input)?;
        let w = self.window.max(1);
        if vals.len() < w {
            return build_time_val_batch("moving_average", Vec::new(), Vec::new());
        }
        let mut out_t = Vec::with_capacity(vals.len() - w + 1);
        let mut out_v = Vec::with_capacity(vals.len() - w + 1);
        let mut sum: f64 = vals[..w].iter().sum();
        out_t.push(ts[w - 1]);
        out_v.push(sum / w as f64);
        for i in w..vals.len() {
            sum += vals[i] - vals[i - w];
            out_t.push(ts[i]);
            out_v.push(sum / w as f64);
        }
        build_time_val_batch("moving_average", out_t, out_v)
    }
}
