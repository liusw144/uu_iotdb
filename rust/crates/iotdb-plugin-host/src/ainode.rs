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

/// Default built-in statistical forecasting backend (linear extrapolation / naive forecaster)
/// used when no external Python AINode server is attached.
pub struct BuiltinForecastBackend;

impl AINodeBackend for BuiltinForecastBackend {
    fn infer(&self, model: &ModelMeta, req: &InferenceRequest) -> Result<InferenceResult> {
        if req.input_series.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "inference input series cannot be empty",
            ));
        }
        let n = req.input_series.len();
        let (last_t, last_v) = req.input_series[n - 1];
        let step_t = if n >= 2 {
            (req.input_series[n - 1].0 - req.input_series[n - 2].0).max(1)
        } else {
            1
        };
        let slope = if n >= 2 && model.model_type.eq_ignore_ascii_case("LINEAR") {
            (req.input_series[n - 1].1 - req.input_series[0].1) / (n - 1) as f64
        } else {
            0.0
        };

        let mut preds = Vec::with_capacity(req.output_length);
        for k in 1..=req.output_length {
            preds.push((last_t + step_t * k as i64, last_v + slope * k as f64));
        }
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
            ("linear_forecaster", "LINEAR"),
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
