// Ported from:
// - iotdb-protocol/thrift-ainode/src/main/thrift/ainode.thrift
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/manager/ModelManager.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/ast/ShowModels.java

use std::collections::BTreeMap;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum AINodeStatus {
    Running,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AINodeInfo {
    pub node_id: i32,
    pub host: String,
    pub port: u16,
    pub status: AINodeStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelCategory {
    Builtin,
    UserDefined,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ModelStatus {
    Active,
    Loading,
    Dropped,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelMeta {
    pub model_id: String,
    pub category: ModelCategory,
    pub model_type: String,
    pub uri: Option<String>,
    pub status: ModelStatus,
    pub attributes: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
pub struct InferenceRequest {
    pub model_id: String,
    pub input_series: Vec<(i64, f64)>,
    pub output_length: usize,
    pub options: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InferenceResult {
    pub model_id: String,
    pub predictions: Vec<(i64, f64)>,
}

/// Pluggable backend delegating inference to Python `iotdb-core/ainode` Thrift RPC
/// or an embedded Rust forecasting model.
pub trait AINodeBackend: Send + Sync {
    fn infer(&self, model: &ModelMeta, req: &InferenceRequest) -> Result<InferenceResult>;
}

/// Overflow-safe forecast timestamp calculator matching Apache IoTDB 2.0.12 `ForecastTimeUtils.java`.
pub struct ForecastTimeCalculator;

impl ForecastTimeCalculator {
    /// Computes the forecast step interval in timestamp units.
    ///
    /// If `output_interval` is `Some(v)` with `v > 0`, returns `v`. Otherwise computes
    /// `(input_end_time - input_start_time) / (input_size - 1)` using 128-bit integer arithmetic
    /// to avoid overflow (matching Java `BigInteger`).
    pub fn calculate_forecast_interval(
        input_start_time: i64,
        input_end_time: i64,
        input_size: usize,
        output_interval: Option<i64>,
    ) -> Result<i64> {
        if let Some(iv) = output_interval {
            if iv > 0 {
                return Ok(iv);
            }
        }
        if input_size <= 1 {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                "output_interval must be positive when input has only one row",
            ));
        }
        let span = i128::from(input_end_time) - i128::from(input_start_time);
        let denom = (input_size - 1) as i128;
        let interval = span / denom;
        if interval > i128::from(i64::MAX) || interval < i128::from(i64::MIN) {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                "forecast output time interval is out of i64 range",
            ));
        }
        Ok(interval as i64)
    }

    /// Computes the first forecast output timestamp.
    pub fn calculate_forecast_start_time(
        input_end_time: i64,
        output_start_time: Option<i64>,
        interval: i64,
    ) -> Result<i64> {
        if let Some(st) = output_start_time {
            if st != i64::MIN {
                return Ok(st);
            }
        }
        input_end_time.checked_add(interval).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SemanticError,
                "forecast output start time is out of i64 range",
            )
        })
    }

    /// Computes the `index`-th (0-based) forecast output timestamp.
    pub fn calculate_forecast_output_time(
        output_start_time: i64,
        interval: i64,
        index: usize,
    ) -> Result<i64> {
        let offset = interval.checked_mul(index as i64).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SemanticError,
                "forecast output time offset overflowed i64",
            )
        })?;
        output_start_time.checked_add(offset).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SemanticError,
                "forecast output timestamp overflowed i64",
            )
        })
    }

    /// Generates `output_length` predicted timestamps from `input_times`.
    pub fn generate_forecast_timestamps(
        input_times: &[i64],
        output_length: usize,
        output_start_time: Option<i64>,
        output_interval: Option<i64>,
    ) -> Result<Vec<i64>> {
        if input_times.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "cannot compute forecast timestamps from empty input",
            ));
        }
        let interval = Self::calculate_forecast_interval(
            input_times[0],
            *input_times.last().unwrap(),
            input_times.len(),
            output_interval,
        )?;
        let start = Self::calculate_forecast_start_time(
            *input_times.last().unwrap(),
            output_start_time,
            interval,
        )?;
        let mut out = Vec::with_capacity(output_length);
        for i in 0..output_length {
            out.push(Self::calculate_forecast_output_time(start, interval, i)?);
        }
        Ok(out)
    }
}

/// Default built-in pure-Rust statistical forecasting backend (zero external dependencies)
/// supporting OLS linear extrapolation, Holt double exponential smoothing, and seasonal naive
/// forecasting when no external Python AINode server is attached.
pub struct BuiltinForecastBackend;

impl BuiltinForecastBackend {
    /// Ordinary least squares (OLS) linear extrapolation over `values`.
    pub fn forecast_ols_linear(values: &[f64], horizon: usize) -> Vec<f64> {
        let n = values.len();
        if n == 0 {
            return Vec::new();
        }
        if n == 1 {
            return vec![values[0]; horizon];
        }
        let nf = n as f64;
        let mean_x = (nf - 1.0) / 2.0;
        let mean_y = values.iter().sum::<f64>() / nf;
        let mut cov = 0.0;
        let mut var_x = 0.0;
        for (i, &y) in values.iter().enumerate() {
            let dx = (i as f64) - mean_x;
            cov += dx * (y - mean_y);
            var_x += dx * dx;
        }
        let slope = if var_x > 1e-12 { cov / var_x } else { 0.0 };
        let intercept = mean_y - slope * mean_x;
        (1..=horizon)
            .map(|k| intercept + slope * ((n - 1 + k) as f64))
            .collect()
    }

    /// Holt's linear trend (double exponential smoothing) forecaster.
    pub fn forecast_holt_double_exp(
        values: &[f64],
        horizon: usize,
        alpha: f64,
        beta: f64,
    ) -> Vec<f64> {
        let n = values.len();
        if n == 0 {
            return Vec::new();
        }
        if n == 1 {
            return vec![values[0]; horizon];
        }
        let a = alpha.clamp(1e-4, 1.0);
        let b = beta.clamp(0.0, 1.0);
        let mut level = values[0];
        let mut trend = values[1] - values[0];
        for &y in &values[1..] {
            let prev_level = level;
            level = a * y + (1.0 - a) * (prev_level + trend);
            trend = b * (level - prev_level) + (1.0 - b) * trend;
        }
        (1..=horizon).map(|k| level + (k as f64) * trend).collect()
    }

    /// Seasonal naive forecaster repeating the last `season_len` observations cyclically.
    pub fn forecast_seasonal_naive(values: &[f64], horizon: usize, season_len: usize) -> Vec<f64> {
        let n = values.len();
        if n == 0 {
            return Vec::new();
        }
        let period = season_len.max(1).min(n);
        let base = n - period;
        (0..horizon).map(|k| values[base + (k % period)]).collect()
    }
}

impl AINodeBackend for BuiltinForecastBackend {
    fn infer(&self, model: &ModelMeta, req: &InferenceRequest) -> Result<InferenceResult> {
        if req.input_series.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "inference input series cannot be empty",
            ));
        }
        let times: Vec<i64> = req.input_series.iter().map(|&(t, _)| t).collect();
        let vals: Vec<f64> = req.input_series.iter().map(|&(_, v)| v).collect();
        let output_interval = req
            .options
            .get("output_interval")
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|&v| v > 0)
            .or_else(|| (times.len() == 1).then_some(1));
        let output_start = req
            .options
            .get("output_start_time")
            .and_then(|s| s.parse::<i64>().ok());
        let pred_times = ForecastTimeCalculator::generate_forecast_timestamps(
            &times,
            req.output_length,
            output_start,
            output_interval,
        )?;

        let mtype = model.model_type.to_ascii_uppercase();
        let mid = model.model_id.to_ascii_lowercase();
        let season_opt = req
            .options
            .get("season_length")
            .or_else(|| req.options.get("period"))
            .and_then(|s| s.parse::<usize>().ok());

        let pred_vals = if mtype == "LINEAR" || mid.contains("linear") || mid == "ols" {
            Self::forecast_ols_linear(&vals, req.output_length)
        } else if mtype == "SEASONAL_NAIVE"
            || mid.contains("seasonal")
            || (mtype == "NAIVE" && season_opt.is_some_and(|p| p > 1))
        {
            Self::forecast_seasonal_naive(&vals, req.output_length, season_opt.unwrap_or(1))
        } else if mtype == "NAIVE" || mid == "naive_forecaster" {
            Self::forecast_seasonal_naive(&vals, req.output_length, 1)
        } else {
            // Holt double exponential smoothing fallback for exponential_smoothing / holtwinters /
            // arima / stl_forecaster / timer_xl / sundial when running standalone without Python AINode.
            let alpha = req
                .options
                .get("alpha")
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.4);
            let beta = req
                .options
                .get("beta")
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.2);
            Self::forecast_holt_double_exp(&vals, req.output_length, alpha, beta)
        };

        let preds = pred_times.into_iter().zip(pred_vals).collect();
        Ok(InferenceResult {
            model_id: model.model_id.clone(),
            predictions: preds,
        })
    }
}

/// Manages AINode cluster registration, `CREATE/DROP/SHOW MODELS`, and `CALL inference(...)`.
pub struct AINodeManager {
    nodes: RwLock<BTreeMap<i32, AINodeInfo>>,
    models: RwLock<BTreeMap<String, ModelMeta>>,
    backend: Arc<dyn AINodeBackend>,
}

impl Default for AINodeManager {
    fn default() -> Self {
        Self::new(Arc::new(BuiltinForecastBackend))
    }
}

impl AINodeManager {
    pub fn new(backend: Arc<dyn AINodeBackend>) -> Self {
        let mut models = BTreeMap::new();
        for (id, mtype) in [
            ("naive_forecaster", "NAIVE"),
            ("seasonal_naive", "SEASONAL_NAIVE"),
            ("linear_forecaster", "LINEAR"),
            ("exponential_smoothing", "HOLT"),
            ("holtwinters", "HOLTWINTERS"),
            ("arima", "ARIMA"),
            ("stl_forecaster", "STL"),
            ("timer_xl", "TIMER_XL"),
            ("sundial", "SUNDIAL"),
        ] {
            models.insert(
                id.to_string(),
                ModelMeta {
                    model_id: id.to_string(),
                    category: ModelCategory::Builtin,
                    model_type: mtype.to_string(),
                    uri: None,
                    status: ModelStatus::Active,
                    attributes: BTreeMap::new(),
                },
            );
        }
        Self {
            nodes: RwLock::new(BTreeMap::new()),
            models: RwLock::new(models),
            backend,
        }
    }

    pub fn register_ainode(&self, info: AINodeInfo) -> Result<()> {
        let mut guard = self.nodes.write();
        guard.insert(info.node_id, info);
        Ok(())
    }

    pub fn remove_ainode(&self, node_id: i32) -> Result<()> {
        if self.nodes.write().remove(&node_id).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("AINode {node_id} not found"),
            ));
        }
        Ok(())
    }

    pub fn show_ainodes(&self) -> Vec<AINodeInfo> {
        self.nodes.read().values().cloned().collect()
    }

    /// `CREATE MODEL <model_id> USING URI '<uri>'`
    pub fn register_model(&self, meta: ModelMeta) -> Result<()> {
        let key = meta.model_id.to_ascii_lowercase();
        let mut guard = self.models.write();
        if guard.contains_key(&key) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("model '{}' already exists", meta.model_id),
            ));
        }
        guard.insert(key, meta);
        Ok(())
    }

    /// `DROP MODEL <model_id>`
    pub fn drop_model(&self, model_id: &str) -> Result<()> {
        let key = model_id.to_ascii_lowercase();
        let mut guard = self.models.write();
        match guard.get(&key) {
            None => Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("model '{model_id}' does not exist"),
            )),
            Some(m) if m.category == ModelCategory::Builtin => Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("cannot drop built-in model '{model_id}'"),
            )),
            Some(_) => {
                guard.remove(&key);
                Ok(())
            }
        }
    }

    /// `SHOW MODELS`
    pub fn show_models(&self) -> Vec<ModelMeta> {
        self.models.read().values().cloned().collect()
    }

    /// `CALL inference(<model_id>, ...)`
    pub fn call_inference(&self, req: &InferenceRequest) -> Result<InferenceResult> {
        let key = req.model_id.to_ascii_lowercase();
        let model = self.models.read().get(&key).cloned().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("model '{}' does not exist", req.model_id),
            )
        })?;
        self.backend.infer(&model, req)
    }
}
