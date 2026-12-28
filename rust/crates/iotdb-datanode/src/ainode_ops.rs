// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/ShowAINodesTask.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/ai/ShowAIDevicesTask.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/ai/ShowModelsTask.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/ai/ShowLoadedModelsTask.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/metadata/ai/{CreateModelTask,DropModelTask,LoadModelTask,UnloadModelTask}.java
//! Unified Tree & Table SQL execution for AINode node/device/model lifecycle management:
//! - `SHOW AINODES` (and `AINode` rows merged into `SHOW CLUSTER`)
//! - `REMOVE AINODE [<id>]`
//! - `SHOW AI_DEVICES`
//! - `CREATE MODEL <id> USING URI '<uri>'`
//! - `DROP MODEL <id>`
//! - `SHOW MODELS [DETAILS] [<id>]`
//! - `LOAD MODEL <id> TO DEVICES '<d1>'[, ...]`
//! - `UNLOAD MODEL <id> FROM DEVICES '<d1>'[, ...]`
//! - `SHOW LOADED MODELS ['<d1>'[, ...]]`

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use iotdb_common::{
    atomic_write_synced, format_host_port, parse_host_port, IoTDBError, Result, TSStatusCode,
    IOTDB_VERSION,
};
use iotdb_confignode::{
    AINodeInfo, ConfigControlClient, ConfigControlRequest, ConfigControlResponse, NodeStatus,
    RegisteredModelInfo,
};
use iotdb_plugin_host::{
    AINodeBackend, AINodeManager, BuiltinForecastBackend, ForecastTimeCalculator, InferenceRequest,
    ModelCategory, ModelMeta, ModelStatus,
};
use iotdb_query::{parse_duration_ms, ForecastBackend, ForecastTvfRequest, ForecastTvfResponse};
use iotdb_sql::{parse_ainode_statement, AINodeStatement};
use iotdb_thrift::ainode::{
    TDeleteModelReq, TForecastReq, TLoadModelReq, TRegisterModelReq, TShowLoadedModelsReq,
    TShowModelsReq, TUnloadModelReq,
};
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::{AHashMap, FastStr};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::ainode_client::{
    pack_ainode_input_tsblock, unpack_ainode_forecast_tsblocks, NullPolicy, ThriftAINodeClient,
    MAX_AINODE_INPUT_POINTS,
};
use crate::auth::{Authorizer, SystemPrivilege};
use crate::metrics::LatencyHistogram;
use crate::rpc::ClientRpcServer;
use crate::session::ClientSession;
use crate::tree_executor::execute_tree_statement;
use crate::tsblock::{TsBlock, TsColumn};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedLocalModel {
    model_id: String,
    model_type: String,
    category: String,
    state: String,
    uri: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct LocalAINodeState {
    user_models: BTreeMap<String, PersistedLocalModel>,
    /// `device_id -> (model_id -> instance_count)`
    loaded: BTreeMap<String, BTreeMap<String, i32>>,
}

/// Zero-dependency standalone local AINode model registry (persisted under
/// `<data_dir>/system/ainode_models.json`). Used only when no remote AINode is registered in
/// cluster mode and `--ainode-endpoint` is not configured.
pub struct LocalAINodeRegistry {
    state_path: PathBuf,
    state: RwLock<LocalAINodeState>,
    builtin: AINodeManager,
}

impl LocalAINodeRegistry {
    pub fn open(data_dir: &Path) -> Self {
        let state_path = data_dir.join("system").join("ainode_models.json");
        let loaded = std::fs::read_to_string(&state_path)
            .ok()
            .and_then(|s| serde_json::from_str::<LocalAINodeState>(&s).ok())
            .unwrap_or_default();
        Self {
            state_path,
            state: RwLock::new(loaded),
            builtin: AINodeManager::default(),
        }
    }

    fn persist_locked(&self, st: &LocalAINodeState) -> Result<()> {
        let json = serde_json::to_vec_pretty(st)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        atomic_write_synced(&self.state_path, &json)?;
        Ok(())
    }

    fn has_model_locked(&self, st: &LocalAINodeState, model_id: &str) -> bool {
        let key = model_id.to_ascii_lowercase();
        st.user_models.contains_key(&key)
            || self
                .builtin
                .show_models()
                .iter()
                .any(|m| m.model_id.eq_ignore_ascii_case(model_id))
    }

    pub fn create_model(&self, model_id: &str, uri: &str) -> Result<()> {
        let key = model_id.to_ascii_lowercase();
        let mut st = self.state.write();
        if self.has_model_locked(&st, model_id) {
            return Err(IoTDBError::status(
                TSStatusCode::ModelExistedError,
                format!("model '{model_id}' already exists"),
            ));
        }
        st.user_models.insert(
            key,
            PersistedLocalModel {
                model_id: model_id.to_string(),
                model_type: "USER_DEFINED".to_string(),
                category: "USER_DEFINED".to_string(),
                state: "ACTIVE".to_string(),
                uri: uri.to_string(),
            },
        );
        self.persist_locked(&st)
    }

    pub fn drop_model(&self, model_id: &str) -> Result<()> {
        let key = model_id.to_ascii_lowercase();
        if self
            .builtin
            .show_models()
            .iter()
            .any(|m| m.model_id.eq_ignore_ascii_case(model_id))
        {
            return Err(IoTDBError::status(
                TSStatusCode::DropModelError,
                format!("cannot drop built-in model '{model_id}'"),
            ));
        }
        let mut st = self.state.write();
        if st.user_models.remove(&key).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::ModelNotExistError,
                format!("model '{model_id}' does not exist"),
            ));
        }
        for dev_map in st.loaded.values_mut() {
            dev_map.remove(&key);
        }
        st.loaded.retain(|_, m| !m.is_empty());
        self.persist_locked(&st)
    }

    /// Returns `(model_id, model_type, category, state)` rows.
    pub fn show_models(&self, filter: Option<&str>) -> Vec<(String, String, String, String)> {
        let mut rows: Vec<(String, String, String, String)> = self
            .builtin
            .show_models()
            .into_iter()
            .map(|m| {
                let cat = match m.category {
                    iotdb_plugin_host::ModelCategory::Builtin => "BUILTIN",
                    iotdb_plugin_host::ModelCategory::UserDefined => "USER_DEFINED",
                };
                let state = match m.status {
                    iotdb_plugin_host::ModelStatus::Active => "ACTIVE",
                    iotdb_plugin_host::ModelStatus::Loading => "LOADING",
                    iotdb_plugin_host::ModelStatus::Dropped => "DROPPED",
                };
                (m.model_id, m.model_type, cat.to_string(), state.to_string())
            })
            .collect();
        let st = self.state.read();
        for m in st.user_models.values() {
            rows.push((
                m.model_id.clone(),
                m.model_type.clone(),
                m.category.clone(),
                m.state.clone(),
            ));
        }
        if let Some(target) = filter {
            rows.retain(|(id, _, _, _)| id.eq_ignore_ascii_case(target));
        }
        rows.sort_by(|a, b| a.0.cmp(&b.0));
        rows
    }

    pub fn load_model(&self, model_id: &str, device_ids: &[String]) -> Result<()> {
        let key = model_id.to_ascii_lowercase();
        let mut st = self.state.write();
        if !self.has_model_locked(&st, model_id) {
            return Err(IoTDBError::status(
                TSStatusCode::ModelNotExistError,
                format!("model '{model_id}' does not exist"),
            ));
        }
        for dev in device_ids {
            let entry = st
                .loaded
                .entry(dev.clone())
                .or_default()
                .entry(key.clone())
                .or_insert(0);
            *entry += 1;
        }
        self.persist_locked(&st)
    }

    pub fn unload_model(&self, model_id: &str, device_ids: &[String]) -> Result<()> {
        let key = model_id.to_ascii_lowercase();
        let mut st = self.state.write();
        for dev in device_ids {
            if let Some(dev_map) = st.loaded.get_mut(dev) {
                if let Some(cnt) = dev_map.get_mut(&key) {
                    if *cnt > 1 {
                        *cnt -= 1;
                    } else {
                        dev_map.remove(&key);
                    }
                }
            }
        }
        st.loaded.retain(|_, m| !m.is_empty());
        self.persist_locked(&st)
    }

    /// Returns `(device_id, model_id, count_instances)` rows.
    pub fn show_loaded_models(&self, device_ids: &[String]) -> Vec<(String, String, i32)> {
        let st = self.state.read();
        let mut rows = Vec::new();
        for (dev, models) in &st.loaded {
            if !device_ids.is_empty() && !device_ids.iter().any(|d| d.eq_ignore_ascii_case(dev)) {
                continue;
            }
            for (mid, &cnt) in models {
                rows.push((dev.clone(), mid.clone(), cnt));
            }
        }
        rows
    }
}

fn check_ainode_privilege(
    auth: &Authorizer,
    audit: &crate::guard::AuditLogger,
    user: &str,
    stmt: &AINodeStatement,
    raw_sql: &str,
) -> Result<()> {
    let allowed: &[SystemPrivilege] = match stmt {
        AINodeStatement::ShowAINodes
        | AINodeStatement::ShowAIDevices
        | AINodeStatement::ShowModels { .. }
        | AINodeStatement::ShowLoadedModels { .. } => &[
            SystemPrivilege::System,
            SystemPrivilege::Maintain,
            SystemPrivilege::Audit,
        ],
        AINodeStatement::RemoveAINode { .. }
        | AINodeStatement::CreateModel { .. }
        | AINodeStatement::DropModel { .. }
        | AINodeStatement::LoadModel { .. }
        | AINodeStatement::UnloadModel { .. } => {
            &[SystemPrivilege::System, SystemPrivilege::Maintain]
        }
    };
    let ok = allowed
        .iter()
        .any(|&p| auth.check_system_privilege(user, p).is_ok());
    if ok {
        Ok(())
    } else {
        audit.record(user, "AINODE_SQL", raw_sql, TSStatusCode::NoPermission);
        Err(IoTDBError::status(
            TSStatusCode::NoPermission,
            format!("user '{user}' lacks required system privilege for AINode operation"),
        ))
    }
}

fn is_mutating_ainode_stmt(stmt: &AINodeStatement) -> bool {
    matches!(
        stmt,
        AINodeStatement::RemoveAINode { .. }
            | AINodeStatement::CreateModel { .. }
            | AINodeStatement::DropModel { .. }
            | AINodeStatement::LoadModel { .. }
            | AINodeStatement::UnloadModel { .. }
    )
}

/// Async entry point for executing all 9 AINode management SQL statements across Thrift RPC
/// and REST (Tree & Table dialects, standalone & cluster modes).
///
/// Returns `None` if `raw_sql` is not an AINode management SQL statement.
pub async fn try_execute_ainode_sql_async(
    server: &Arc<ClientRpcServer>,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    let stmt = match parse_ainode_statement(raw_sql) {
        Ok(Some(s)) => s,
        Ok(None) => return None,
        Err(e) => return Some(err_resp(e.status_code(), e.to_string())),
    };

    if let Err(e) = check_ainode_privilege(&server.auth, &server.audit, username, &stmt, raw_sql) {
        return Some(err_resp(e.status_code(), e.to_string()));
    }

    let res = execute_parsed_ainode_async(server, &stmt, is_table).await;
    if is_mutating_ainode_stmt(&stmt) {
        let code = match &res {
            Ok(r) => {
                TSStatusCode::from_code(r.status.code).unwrap_or(TSStatusCode::InternalServerError)
            }
            Err(e) => e.status_code(),
        };
        server.audit.record(username, "AINODE_SQL", raw_sql, code);
    }
    Some(match res {
        Ok(resp) => resp,
        Err(e) => err_resp(e.status_code(), e.to_string()),
    })
}

/// Synchronous entry point for `ClientRpcServer::handle_execute_statement` (standalone tests
/// without blocking tokio worker threads). Returns `None` if `raw_sql` is not an AINode statement.
pub fn try_execute_ainode_sql_sync(
    server: &ClientRpcServer,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    let stmt = match parse_ainode_statement(raw_sql) {
        Ok(Some(s)) => s,
        Ok(None) => return None,
        Err(e) => return Some(err_resp(e.status_code(), e.to_string())),
    };

    if let Err(e) = check_ainode_privilege(&server.auth, &server.audit, username, &stmt, raw_sql) {
        return Some(err_resp(e.status_code(), e.to_string()));
    }

    let res = execute_parsed_ainode_sync(server, &stmt, is_table);
    if is_mutating_ainode_stmt(&stmt) {
        let code = match &res {
            Ok(r) => {
                TSStatusCode::from_code(r.status.code).unwrap_or(TSStatusCode::InternalServerError)
            }
            Err(e) => e.status_code(),
        };
        server.audit.record(username, "AINODE_SQL", raw_sql, code);
    }
    Some(match res {
        Ok(resp) => resp,
        Err(e) => err_resp(e.status_code(), e.to_string()),
    })
}

/// Builds standalone `SHOW CLUSTER` response including `--ainode-endpoint` when configured.
/// Returns `None` when the SQL is not `SHOW CLUSTER` or when running in cluster mode.
pub fn try_execute_standalone_show_cluster_with_ainode(
    server: &ClientRpcServer,
    raw_sql: &str,
    username: &str,
    is_table: bool,
) -> Option<TsExecuteStatementResp> {
    if server.cluster.read().is_some() {
        return None;
    }
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let tokens: Vec<String> = trimmed
        .split_whitespace()
        .map(|t| t.to_ascii_uppercase())
        .collect();
    if tokens.len() != 2 || tokens[0] != "SHOW" || tokens[1] != "CLUSTER" {
        return None;
    }
    let ep = server.effective_ainode_endpoint()?;
    let (ai_host, ai_port) = parse_host_port(&ep).ok()?;

    let allowed = [
        SystemPrivilege::System,
        SystemPrivilege::Maintain,
        SystemPrivilege::Audit,
    ];
    if !allowed
        .iter()
        .any(|&p| server.auth.check_system_privilege(username, p).is_ok())
    {
        return Some(err_resp(
            TSStatusCode::NoPermission,
            format!("user '{username}' lacks privilege for SHOW CLUSTER"),
        ));
    }

    let dn_status = if server.storage.is_read_only() {
        "ReadOnly"
    } else {
        "Running"
    };
    let cols = vec![
        (
            "NodeID",
            TSDataType::Int32,
            vec![Some(TsValue::Int32(1)), Some(TsValue::Int32(2))],
        ),
        (
            "NodeType",
            TSDataType::Text,
            vec![Some(text_val("DataNode")), Some(text_val("AINode"))],
        ),
        (
            "Status",
            TSDataType::Text,
            vec![Some(text_val(dn_status)), Some(text_val("Running"))],
        ),
        (
            "InternalAddress",
            TSDataType::Text,
            vec![Some(text_val("127.0.0.1")), Some(text_val(&ai_host))],
        ),
        (
            "InternalPort",
            TSDataType::Int32,
            vec![
                Some(TsValue::Int32(6667)),
                Some(TsValue::Int32(ai_port as i32)),
            ],
        ),
        (
            "Version",
            TSDataType::Text,
            vec![Some(text_val(IOTDB_VERSION)), Some(text_val(IOTDB_VERSION))],
        ),
    ];
    match build_dataset_resp(cols, is_table) {
        Ok(r) => Some(r),
        Err(e) => Some(err_resp(e.status_code(), e.to_string())),
    }
}

async fn execute_parsed_ainode_async(
    server: &Arc<ClientRpcServer>,
    stmt: &AINodeStatement,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let cluster_rt = server.cluster.read().clone();

    // Cluster mode: coordinate with ConfigNode Leader + active registered AINode.
    if let Some(rt) = cluster_rt {
        match stmt {
            AINodeStatement::ShowAINodes => {
                let ov = match rt.refresh_overview().await {
                    Some(ov) => ov,
                    None => rt.cached_overview().ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::InternalRequestTimeOut,
                            "unable to reach ConfigNode for SHOW AINODES",
                        )
                    })?,
                };
                return build_show_ainodes_resp(&ov.ai_nodes, is_table);
            }
            AINodeStatement::RemoveAINode { node_id } => {
                let ov = rt.refresh_overview().await.ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        "unable to reach ConfigNode for REMOVE AINODE",
                    )
                })?;
                let target = resolve_cluster_ainode_target(&ov.ai_nodes, *node_id)?;
                let target_id = target.location.node_id;
                let ep =
                    format_host_port(&target.location.internal_ip, target.location.internal_port);
                // Best-effort graceful stop on the target AINode before ConfigNode deregistration.
                let _ = tokio::task::spawn_blocking(move || {
                    let client = ThriftAINodeClient::from_endpoint(ep);
                    let _ = client.stop_ainode();
                })
                .await;
                let resp = ConfigControlClient::call_any(
                    &rt.seed_config_nodes,
                    &ConfigControlRequest::RemoveAINode { node_id: target_id },
                )
                .await?;
                match resp {
                    ConfigControlResponse::Ok => {
                        let _ = rt.refresh_overview().await;
                        return Ok(ok_empty_resp(is_table));
                    }
                    ConfigControlResponse::Error { code, message } => {
                        return Err(IoTDBError::status(
                            TSStatusCode::from_code(code)
                                .unwrap_or(TSStatusCode::RemoveAiNodeError),
                            message,
                        ));
                    }
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::RemoveAiNodeError,
                            format!("unexpected ConfigNode response to RemoveAINode: {other:?}"),
                        ));
                    }
                }
            }
            _ => {
                // Model / Device operations in cluster mode route to active Running AINode.
                let ov = rt.refresh_overview().await.or_else(|| rt.cached_overview());
                let remote_ep = ov
                    .as_ref()
                    .and_then(|o| {
                        o.ai_nodes
                            .iter()
                            .find(|a| a.status == NodeStatus::Running)
                            .map(|a| {
                                format_host_port(&a.location.internal_ip, a.location.internal_port)
                            })
                    })
                    .or_else(|| server.effective_ainode_endpoint());

                let Some(ep) = remote_ep else {
                    return Err(IoTDBError::status(
                        TSStatusCode::CanNotConnectAiNode,
                        "no Running AINode registered in cluster",
                    ));
                };

                let stmt_clone = stmt.clone();
                let resp = tokio::task::spawn_blocking(move || {
                    execute_remote_ainode_model_op(&ep, &stmt_clone, is_table)
                })
                .await
                .map_err(|e| {
                    IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
                })??;

                // Mirror model lifecycle into ConfigNode Leader ClusterState for cluster persistence.
                match stmt {
                    AINodeStatement::CreateModel { model_id, uri } => {
                        let _ = ConfigControlClient::call_any(
                            &rt.seed_config_nodes,
                            &ConfigControlRequest::RegisterModel {
                                model: RegisteredModelInfo {
                                    model_id: model_id.clone(),
                                    model_type: "USER_DEFINED".into(),
                                    category: "USER_DEFINED".into(),
                                    state: "ACTIVE".into(),
                                    uri: Some(uri.clone()),
                                },
                            },
                        )
                        .await;
                    }
                    AINodeStatement::DropModel { model_id } => {
                        let _ = ConfigControlClient::call_any(
                            &rt.seed_config_nodes,
                            &ConfigControlRequest::DropModel {
                                model_id: model_id.clone(),
                            },
                        )
                        .await;
                    }
                    _ => {}
                }
                return Ok(resp);
            }
        }
    }

    // Standalone mode: if `--ainode-endpoint` is set, run Thrift client in `spawn_blocking`.
    if let Some(ep) = server.effective_ainode_endpoint() {
        match stmt {
            AINodeStatement::ShowAINodes => {
                let (host, port) = parse_host_port(&ep)?;
                let info = AINodeInfo {
                    location: iotdb_confignode::AINodeLocation {
                        node_id: 1,
                        internal_ip: host,
                        internal_port: port,
                    },
                    status: NodeStatus::Running,
                    cpu_cores: 1,
                    max_memory_bytes: 0,
                };
                return build_show_ainodes_resp(&[info], is_table);
            }
            AINodeStatement::RemoveAINode { node_id } => {
                if let Some(id) = node_id {
                    if *id != 1 {
                        return Err(IoTDBError::status(
                            TSStatusCode::RemoveAiNodeError,
                            format!("AINode {id} not found"),
                        ));
                    }
                }
                let ep_stop = ep.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    let client = ThriftAINodeClient::from_endpoint(ep_stop);
                    let _ = client.stop_ainode();
                })
                .await;
                server.set_ainode_endpoint(None);
                return Ok(ok_empty_resp(is_table));
            }
            _ => {
                let stmt_clone = stmt.clone();
                return tokio::task::spawn_blocking(move || {
                    execute_remote_ainode_model_op(&ep, &stmt_clone, is_table)
                })
                .await
                .map_err(|e| {
                    IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
                })?;
            }
        }
    }

    // Standalone zero-dependency pure-Rust fallback.
    execute_local_fallback(server, stmt, is_table)
}

fn execute_parsed_ainode_sync(
    server: &ClientRpcServer,
    stmt: &AINodeStatement,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    if let Some(ep) = server.effective_ainode_endpoint() {
        match stmt {
            AINodeStatement::ShowAINodes => {
                let (host, port) = parse_host_port(&ep)?;
                let info = AINodeInfo {
                    location: iotdb_confignode::AINodeLocation {
                        node_id: 1,
                        internal_ip: host,
                        internal_port: port,
                    },
                    status: NodeStatus::Running,
                    cpu_cores: 1,
                    max_memory_bytes: 0,
                };
                return build_show_ainodes_resp(&[info], is_table);
            }
            AINodeStatement::RemoveAINode { node_id } => {
                if let Some(id) = node_id {
                    if *id != 1 {
                        return Err(IoTDBError::status(
                            TSStatusCode::RemoveAiNodeError,
                            format!("AINode {id} not found"),
                        ));
                    }
                }
                let client = ThriftAINodeClient::from_endpoint(ep);
                let _ = client.stop_ainode();
                server.set_ainode_endpoint(None);
                return Ok(ok_empty_resp(is_table));
            }
            _ => return execute_remote_ainode_model_op(&ep, stmt, is_table),
        }
    }
    execute_local_fallback(server, stmt, is_table)
}

fn execute_local_fallback(
    server: &ClientRpcServer,
    stmt: &AINodeStatement,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    match stmt {
        AINodeStatement::ShowAINodes => build_show_ainodes_resp(&[], is_table),
        AINodeStatement::RemoveAINode { node_id } => Err(IoTDBError::status(
            TSStatusCode::RemoveAiNodeError,
            match node_id {
                Some(id) => format!("AINode {id} not found"),
                None => "no registered AINode found".to_string(),
            },
        )),
        AINodeStatement::ShowAIDevices => {
            build_show_ai_devices_resp(vec![("cpu".to_string(), "cpu".to_string())], is_table)
        }
        AINodeStatement::CreateModel { model_id, uri } => {
            server.local_ainode.create_model(model_id, uri)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::DropModel { model_id } => {
            server.local_ainode.drop_model(model_id)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::ShowModels { model_id, .. } => {
            let rows = server.local_ainode.show_models(model_id.as_deref());
            build_show_models_resp(rows, is_table)
        }
        AINodeStatement::LoadModel {
            model_id,
            device_ids,
        } => {
            server.local_ainode.load_model(model_id, device_ids)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::UnloadModel {
            model_id,
            device_ids,
        } => {
            server.local_ainode.unload_model(model_id, device_ids)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::ShowLoadedModels { device_ids } => {
            let rows = server.local_ainode.show_loaded_models(device_ids);
            build_show_loaded_models_resp(rows, is_table)
        }
    }
}

fn execute_remote_ainode_model_op(
    endpoint: &str,
    stmt: &AINodeStatement,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let client = ThriftAINodeClient::from_endpoint(endpoint);
    match stmt {
        AINodeStatement::ShowAIDevices => {
            let resp = client.show_ai_devices()?;
            ensure_thrift_ok(&resp.status)?;
            let mut rows: Vec<(String, String)> = resp
                .device_id_map
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            build_show_ai_devices_resp(rows, is_table)
        }
        AINodeStatement::CreateModel { model_id, uri } => {
            let resp = client.register_model(&TRegisterModelReq {
                model_id: FastStr::from(model_id.clone()),
                uri: FastStr::from(uri.clone()),
            })?;
            ensure_thrift_ok(&resp.status)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::DropModel { model_id } => {
            let st = client.delete_model(&TDeleteModelReq {
                model_id: FastStr::from(model_id.clone()),
            })?;
            ensure_thrift_ok(&st)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::ShowModels { model_id, .. } => {
            let resp = client.show_models(&TShowModelsReq {
                model_id: model_id.clone().map(FastStr::from),
            })?;
            ensure_thrift_ok(&resp.status)?;
            let ids = resp.model_id_list.unwrap_or_default();
            let mut rows = Vec::with_capacity(ids.len());
            for mid in ids {
                let mtype = resp
                    .model_type_map
                    .as_ref()
                    .and_then(|m| m.get(&mid))
                    .map(|s| s.to_string())
                    .unwrap_or_default();
                let cat = resp
                    .category_map
                    .as_ref()
                    .and_then(|m| m.get(&mid))
                    .map(|s| s.to_string())
                    .unwrap_or_default();
                let state = resp
                    .state_map
                    .as_ref()
                    .and_then(|m| m.get(&mid))
                    .map(|s| s.to_string())
                    .unwrap_or_default();
                rows.push((mid.to_string(), mtype, cat, state));
            }
            build_show_models_resp(rows, is_table)
        }
        AINodeStatement::LoadModel {
            model_id,
            device_ids,
        } => {
            let st = client.load_model(&TLoadModelReq {
                existing_model_id: FastStr::from(model_id.clone()),
                device_id_list: device_ids.iter().cloned().map(FastStr::from).collect(),
            })?;
            ensure_thrift_ok(&st)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::UnloadModel {
            model_id,
            device_ids,
        } => {
            let st = client.unload_model(&TUnloadModelReq {
                model_id: FastStr::from(model_id.clone()),
                device_id_list: device_ids.iter().cloned().map(FastStr::from).collect(),
            })?;
            ensure_thrift_ok(&st)?;
            Ok(ok_empty_resp(is_table))
        }
        AINodeStatement::ShowLoadedModels { device_ids } => {
            let resp = client.show_loaded_models(&TShowLoadedModelsReq {
                device_id_list: device_ids.iter().cloned().map(FastStr::from).collect(),
            })?;
            ensure_thrift_ok(&resp.status)?;
            let mut rows = Vec::new();
            let mut devs: Vec<_> = resp.device_loaded_models_map.into_iter().collect();
            devs.sort_by(|a, b| a.0.cmp(&b.0));
            for (dev, models) in devs {
                let mut mlist: Vec<_> = models.into_iter().collect();
                mlist.sort_by(|a, b| a.0.cmp(&b.0));
                for (mid, cnt) in mlist {
                    rows.push((dev.to_string(), mid.to_string(), cnt));
                }
            }
            build_show_loaded_models_resp(rows, is_table)
        }
        AINodeStatement::ShowAINodes | AINodeStatement::RemoveAINode { .. } => {
            Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                "node lifecycle statement routed to model handler",
            ))
        }
    }
}

fn resolve_cluster_ainode_target(
    ai_nodes: &[AINodeInfo],
    requested: Option<i32>,
) -> Result<&AINodeInfo> {
    match requested {
        Some(id) => ai_nodes
            .iter()
            .find(|a| a.location.node_id == id)
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::RemoveAiNodeError,
                    format!("AINode {id} not found"),
                )
            }),
        None => match ai_nodes.len() {
            0 => Err(IoTDBError::status(
                TSStatusCode::RemoveAiNodeError,
                "no registered AINode found",
            )),
            1 => Ok(&ai_nodes[0]),
            n => Err(IoTDBError::status(
                TSStatusCode::RemoveAiNodeError,
                format!("multiple AINodes ({n}) registered; specify `REMOVE AINODE <id>`"),
            )),
        },
    }
}

fn ensure_thrift_ok(st: &TsStatus) -> Result<()> {
    if st.code == TSStatusCode::SuccessStatus.code() {
        Ok(())
    } else {
        let code = TSStatusCode::from_code(st.code).unwrap_or(TSStatusCode::AiNodeInternalError);
        let msg = st
            .message
            .as_ref()
            .map(|m| m.to_string())
            .unwrap_or_else(|| format!("AINode error code {}", st.code));
        Err(IoTDBError::status(code, msg))
    }
}

fn status_label(status: NodeStatus) -> &'static str {
    match status {
        NodeStatus::Running => "Running",
        NodeStatus::Unknown => "Unknown",
        NodeStatus::Removing => "Removing",
        NodeStatus::ReadOnly => "ReadOnly",
    }
}

fn build_show_ainodes_resp(
    ai_nodes: &[AINodeInfo],
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let mut ids = Vec::with_capacity(ai_nodes.len());
    let mut statuses = Vec::with_capacity(ai_nodes.len());
    let mut addrs = Vec::with_capacity(ai_nodes.len());
    let mut ports = Vec::with_capacity(ai_nodes.len());
    for an in ai_nodes {
        ids.push(Some(TsValue::Int32(an.location.node_id)));
        statuses.push(Some(text_val(status_label(an.status))));
        addrs.push(Some(text_val(&an.location.internal_ip)));
        ports.push(Some(TsValue::Int32(an.location.internal_port as i32)));
    }
    build_dataset_resp(
        vec![
            ("NodeID", TSDataType::Int32, ids),
            ("Status", TSDataType::Text, statuses),
            ("InternalAddress", TSDataType::Text, addrs),
            ("InternalPort", TSDataType::Int32, ports),
        ],
        is_table,
    )
}

fn build_show_ai_devices_resp(
    rows: Vec<(String, String)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let mut ids = Vec::with_capacity(rows.len());
    let mut types = Vec::with_capacity(rows.len());
    for (dev_id, dev_type) in rows {
        ids.push(Some(text_val(&dev_id)));
        types.push(Some(text_val(&dev_type)));
    }
    build_dataset_resp(
        vec![
            ("DeviceId", TSDataType::Text, ids),
            ("DeviceType", TSDataType::Text, types),
        ],
        is_table,
    )
}

fn build_show_models_resp(
    rows: Vec<(String, String, String, String)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let mut mids = Vec::with_capacity(rows.len());
    let mut mtypes = Vec::with_capacity(rows.len());
    let mut cats = Vec::with_capacity(rows.len());
    let mut states = Vec::with_capacity(rows.len());
    for (mid, mtype, cat, state) in rows {
        mids.push(Some(text_val(&mid)));
        mtypes.push(Some(text_val(&mtype)));
        cats.push(Some(text_val(&cat)));
        states.push(Some(text_val(&state)));
    }
    build_dataset_resp(
        vec![
            ("ModelId", TSDataType::Text, mids),
            ("ModelType", TSDataType::Text, mtypes),
            ("Category", TSDataType::Text, cats),
            ("State", TSDataType::Text, states),
        ],
        is_table,
    )
}

fn build_show_loaded_models_resp(
    rows: Vec<(String, String, i32)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let mut devs = Vec::with_capacity(rows.len());
    let mut mids = Vec::with_capacity(rows.len());
    let mut cnts = Vec::with_capacity(rows.len());
    for (dev, mid, cnt) in rows {
        devs.push(Some(text_val(&dev)));
        mids.push(Some(text_val(&mid)));
        cnts.push(Some(TsValue::Int32(cnt)));
    }
    build_dataset_resp(
        vec![
            ("DeviceId", TSDataType::Text, devs),
            ("ModelId", TSDataType::Text, mids),
            ("Count(instances)", TSDataType::Int32, cnts),
        ],
        is_table,
    )
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn ok_empty_resp(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn err_resp(code: TSStatusCode, msg: String) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: code.code(),
            message: Some(FastStr::from(msg)),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn build_dataset_resp(
    cols: Vec<(&'static str, TSDataType, Vec<Option<TsValue>>)>,
    is_table: bool,
) -> Result<TsExecuteStatementResp> {
    let n_rows = cols.first().map(|c| c.2.len()).unwrap_or(0);
    let col_names: Vec<FastStr> = cols.iter().map(|(n, _, _)| FastStr::from(*n)).collect();
    let type_names: Vec<FastStr> = cols
        .iter()
        .map(|(_, dt, _)| FastStr::from(dt.as_java_name()))
        .collect();
    let ts_cols: Vec<TsColumn> = cols
        .into_iter()
        .map(|(_, dt, vals)| TsColumn::new(dt, vals))
        .collect();
    let frame = if n_rows > 0 {
        let blk = TsBlock::new(vec![0; n_rows], ts_cols)?;
        vec![Bytes::from(blk.serialize_to_bytes()?)]
    } else {
        Vec::new()
    };
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(type_names),
        ignore_time_stamp: Some(true),
        query_result: Some(frame),
        more_data: Some(false),
        table_model: Some(is_table),
        ..Default::default()
    })
}

// ===========================================================================
// M4.4: DataNodeForecastBackend + Tree `CALL INFERENCE` & `SELECT forecast(...)`
// ===========================================================================

/// DataNode [`ForecastBackend`] bridging Table `FORECAST(...)` TVF and Tree `CALL INFERENCE` /
/// `SELECT forecast(...)` to either a live remote AINode (`ThriftAINodeClient::forecast`) or
/// the zero-dependency pure-Rust [`BuiltinForecastBackend`], updating Prometheus metrics.
pub struct DataNodeForecastBackend {
    endpoint: Option<String>,
    local_ainode: Arc<LocalAINodeRegistry>,
    inference_total: Arc<AtomicU64>,
    inference_latency: Arc<LatencyHistogram>,
}

impl DataNodeForecastBackend {
    pub fn from_server(server: &ClientRpcServer) -> Self {
        Self {
            endpoint: server.effective_ainode_endpoint(),
            local_ainode: Arc::clone(&server.local_ainode),
            inference_total: Arc::clone(&server.ainode_inference_total),
            inference_latency: Arc::clone(&server.ainode_inference_latency),
        }
    }
}

impl ForecastBackend for DataNodeForecastBackend {
    fn forecast(&self, req: &ForecastTvfRequest) -> Result<ForecastTvfResponse> {
        let started = Instant::now();
        let res = execute_forecast_with_handles(self.endpoint.as_deref(), &self.local_ainode, req);
        self.inference_total.fetch_add(1, Ordering::Relaxed);
        self.inference_latency.observe(started.elapsed());
        res
    }
}

/// Executes a [`ForecastTvfRequest`] against either a live remote AINode (when registered in
/// cluster or configured via `--ainode-endpoint`) or the built-in pure-Rust statistical engine.
pub fn execute_forecast_request(
    server: &ClientRpcServer,
    req: &ForecastTvfRequest,
) -> Result<ForecastTvfResponse> {
    let ep = server.effective_ainode_endpoint();
    execute_forecast_with_handles(ep.as_deref(), &server.local_ainode, req)
}

fn execute_forecast_with_handles(
    endpoint: Option<&str>,
    local_ainode: &LocalAINodeRegistry,
    req: &ForecastTvfRequest,
) -> Result<ForecastTvfResponse> {
    if req.times.is_empty() || req.columns.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "FORECAST input series cannot be empty",
        ));
    }

    if let Some(ep) = endpoint {
        let ts_cols: Vec<TsColumn> = req
            .columns
            .iter()
            .map(|(dt, vals)| TsColumn::new(*dt, vals.clone()))
            .collect();
        let (input_bytes, eff_times) =
            pack_ainode_input_tsblock(&req.times, &ts_cols, NullPolicy::ForwardFill)?;

        let mut opts_map: AHashMap<FastStr, FastStr> = AHashMap::default();
        for (k, v) in &req.options {
            opts_map.insert(FastStr::from(k.clone()), FastStr::from(v.clone()));
        }

        let client = ThriftAINodeClient::from_endpoint(ep);
        let thrift_resp = client.forecast(&TForecastReq {
            model_id: FastStr::from(req.model_id.clone()),
            input_data: Bytes::from(input_bytes),
            output_length: req.output_length as i32,
            options: if opts_map.is_empty() {
                None
            } else {
                Some(opts_map)
            },
            ..Default::default()
        })?;
        ensure_thrift_ok(&thrift_resp.status)?;

        let raw_blocks = thrift_resp.forecast_result.unwrap_or_default();
        let blocks = unpack_ainode_forecast_tsblocks(
            &raw_blocks,
            &eff_times,
            req.output_start_time,
            req.output_interval,
        )?;
        let mut pred_times = Vec::new();
        let mut pred_cols: Vec<Vec<Option<f64>>> = vec![Vec::new(); req.columns.len()];
        for blk in blocks {
            pred_times.extend_from_slice(&blk.times);
            for (ci, out_col) in pred_cols.iter_mut().enumerate() {
                if let Some(col) = blk.columns.get(ci) {
                    for v in &col.values {
                        let f = match v {
                            Some(TsValue::Double(x)) => Some(*x),
                            Some(TsValue::Float(x)) => Some(f64::from(*x)),
                            Some(TsValue::Int32(x)) => Some(f64::from(*x)),
                            Some(TsValue::Int64(x)) => Some(*x as f64),
                            _ => None,
                        };
                        out_col.push(f);
                    }
                }
            }
        }
        return Ok(ForecastTvfResponse {
            times: pred_times,
            columns: pred_cols,
        });
    }

    // Zero-dependency standalone pure-Rust statistical forecast fallback (`iotdb-plugin-host`).
    let tail_start = req.times.len().saturating_sub(MAX_AINODE_INPUT_POINTS);
    let eff_times = &req.times[tail_start..];
    let pred_times = ForecastTimeCalculator::generate_forecast_timestamps(
        eff_times,
        req.output_length,
        req.output_start_time,
        req.output_interval,
    )?;

    let model_meta = resolve_local_model_meta(local_ainode, &req.model_id);
    let backend = BuiltinForecastBackend;
    let mut pred_cols = Vec::with_capacity(req.columns.len());
    for (_, col_vals) in &req.columns {
        let eff_vals = &col_vals[tail_start..];
        let mut series = Vec::with_capacity(eff_times.len());
        let mut last_valid: Option<f64> = None;
        for (i, v) in eff_vals.iter().enumerate() {
            let num = match v {
                Some(TsValue::Double(x)) => Some(*x),
                Some(TsValue::Float(x)) => Some(f64::from(*x)),
                Some(TsValue::Int32(x)) => Some(f64::from(*x)),
                Some(TsValue::Int64(x)) => Some(*x as f64),
                _ => last_valid,
            };
            if let Some(x) = num {
                last_valid = Some(x);
                series.push((eff_times[i], x));
            }
        }
        if series.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "FORECAST input series contains no numeric values",
            ));
        }
        let inf_req = InferenceRequest {
            model_id: req.model_id.clone(),
            input_series: series,
            output_length: req.output_length,
            options: req.options.clone(),
        };
        let inf_res = backend.infer(&model_meta, &inf_req)?;
        pred_cols.push(
            inf_res
                .predictions
                .into_iter()
                .map(|(_, y)| Some(y))
                .collect(),
        );
    }

    Ok(ForecastTvfResponse {
        times: pred_times,
        columns: pred_cols,
    })
}

fn resolve_local_model_meta(local_ainode: &LocalAINodeRegistry, model_id: &str) -> ModelMeta {
    let models = local_ainode.show_models(Some(model_id));
    if let Some((mid, mtype, cat, _)) = models.into_iter().next() {
        ModelMeta {
            model_id: mid,
            category: if cat == "BUILTIN" {
                ModelCategory::Builtin
            } else {
                ModelCategory::UserDefined
            },
            model_type: mtype,
            uri: None,
            status: ModelStatus::Active,
            attributes: BTreeMap::new(),
        }
    } else {
        ModelMeta {
            model_id: model_id.to_string(),
            category: ModelCategory::Builtin,
            model_type: model_id.to_ascii_uppercase(),
            uri: None,
            status: ModelStatus::Active,
            attributes: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum InferenceWindow {
    All,
    Tail(usize),
    Head(usize),
}

#[derive(Debug, Clone)]
struct ParsedCallInference {
    model_id: String,
    select_sql: String,
    window: InferenceWindow,
    generate_time: bool,
    output_length: usize,
    output_interval: Option<i64>,
    options: BTreeMap<String, String>,
}

#[derive(Debug, Clone)]
struct ParsedTreeForecast {
    target_exprs: Vec<String>,
    from_tail: String,
    limit: Option<usize>,
    model_id: String,
    output_length: usize,
    output_start_time: Option<i64>,
    output_interval: Option<i64>,
    preserve_input: bool,
    options: BTreeMap<String, String>,
}

/// Async entry point for Tree `CALL INFERENCE(...)` and Tree `SELECT forecast(...)` queries.
/// Returns `None` if `raw_sql` is neither form.
pub async fn try_execute_tree_inference_or_forecast_async(
    server: &Arc<ClientRpcServer>,
    raw_sql: &str,
    session: &ClientSession,
) -> Option<TsExecuteStatementResp> {
    if let Some(parsed_res) = try_parse_call_inference(raw_sql) {
        let parsed = match parsed_res {
            Ok(p) => p,
            Err(e) => return Some(err_resp(e.status_code(), e.to_string())),
        };
        let resp = execute_call_inference_async(server, &parsed, session).await;
        return Some(match resp {
            Ok(r) => r,
            Err(e) => err_resp(e.status_code(), e.to_string()),
        });
    }
    if let Some(parsed_res) = try_parse_tree_select_forecast(raw_sql) {
        let parsed = match parsed_res {
            Ok(p) => p,
            Err(e) => return Some(err_resp(e.status_code(), e.to_string())),
        };
        let resp = execute_tree_select_forecast_async(server, &parsed, session).await;
        return Some(match resp {
            Ok(r) => r,
            Err(e) => err_resp(e.status_code(), e.to_string()),
        });
    }
    None
}

/// Synchronous entry point for Tree `CALL INFERENCE(...)` and Tree `SELECT forecast(...)`
/// used by `ClientRpcServer::handle_execute_statement` in standalone mode.
pub fn try_execute_tree_inference_or_forecast_sync(
    server: &ClientRpcServer,
    raw_sql: &str,
    session: &ClientSession,
) -> Option<TsExecuteStatementResp> {
    if let Some(parsed_res) = try_parse_call_inference(raw_sql) {
        let parsed = match parsed_res {
            Ok(p) => p,
            Err(e) => return Some(err_resp(e.status_code(), e.to_string())),
        };
        let resp = execute_call_inference_sync(server, &parsed, session);
        return Some(match resp {
            Ok(r) => r,
            Err(e) => err_resp(e.status_code(), e.to_string()),
        });
    }
    if let Some(parsed_res) = try_parse_tree_select_forecast(raw_sql) {
        let parsed = match parsed_res {
            Ok(p) => p,
            Err(e) => return Some(err_resp(e.status_code(), e.to_string())),
        };
        let resp = execute_tree_select_forecast_sync(server, &parsed, session);
        return Some(match resp {
            Ok(r) => r,
            Err(e) => err_resp(e.status_code(), e.to_string()),
        });
    }
    None
}

async fn run_inner_tree_query_async(
    server: &Arc<ClientRpcServer>,
    inner_sql: &str,
    session: &ClientSession,
) -> Result<(Vec<String>, Vec<TsBlock>)> {
    let cluster_rt = server.cluster.read().clone();
    if let Some(rt) = cluster_rt {
        let r = rt
            .execute_tree_query(server, inner_sql, &session.username)
            .await;
        if r.code != TSStatusCode::SuccessStatus.code() {
            return Err(IoTDBError::status(
                TSStatusCode::from_code(r.code).unwrap_or(TSStatusCode::ExecuteStatementError),
                r.message,
            ));
        }
        let mut blocks = Vec::with_capacity(r.tsblock_frames.len());
        for raw in r.tsblock_frames {
            blocks.push(TsBlock::deserialize_from_bytes(&raw)?);
        }
        return Ok((r.columns, blocks));
    }
    run_inner_tree_query_sync(server, inner_sql, session)
}

fn run_inner_tree_query_sync(
    server: &ClientRpcServer,
    inner_sql: &str,
    session: &ClientSession,
) -> Result<(Vec<String>, Vec<TsBlock>)> {
    let resp = execute_tree_statement(
        inner_sql,
        session,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    if resp.status.code != TSStatusCode::SuccessStatus.code() {
        return Err(IoTDBError::status(
            TSStatusCode::from_code(resp.status.code)
                .unwrap_or(TSStatusCode::ExecuteStatementError),
            resp.status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "inner Tree query failed".to_string()),
        ));
    }
    let cols: Vec<String> = resp
        .columns
        .unwrap_or_default()
        .into_iter()
        .map(|c| c.to_string())
        .collect();
    let mut blocks = Vec::new();
    for raw in resp.query_result.unwrap_or_default() {
        blocks.push(TsBlock::deserialize_from_bytes(raw.as_ref())?);
    }
    Ok((cols, blocks))
}

type MergedSeries = (Vec<i64>, Vec<(TSDataType, Vec<Option<TsValue>>)>);

/// Checks whether `sql` already contains any of `keywords` as a standalone ASCII word outside
/// quoted literals, so pushdown rewrites never conflict with explicit user clauses.
fn sql_has_clause_keyword(sql: &str, keywords: &[&str]) -> bool {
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
        if b.is_ascii_alphabetic() {
            let start = i;
            while i < n && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let prev_ok = start == 0
                || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
            if prev_ok {
                let word = &bytes[start..i];
                if keywords
                    .iter()
                    .any(|kw| word.eq_ignore_ascii_case(kw.as_bytes()))
                {
                    return true;
                }
            }
            continue;
        }
        i += 1;
    }
    false
}

/// Pushes down `ORDER BY time DESC LIMIT <k>` (or `LIMIT <k>` for `Head`) onto unbounded Tree
/// `SELECT` queries so `SELECT forecast(...)` and `CALL INFERENCE(...)` use `v0.5.2`'s O(1)
/// reverse early-stop scan instead of loading unbounded historical series into RAM.
/// Returns `(rewritten_sql, needs_reverse_to_asc)`.
fn rewrite_tree_sql_with_window_pushdown(sql: &str, window: &InferenceWindow) -> (String, bool) {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if sql_has_clause_keyword(trimmed, &["ORDER", "LIMIT", "OFFSET", "GROUP", "ALIGN"]) {
        return (trimmed.to_string(), false);
    }
    match *window {
        InferenceWindow::Tail(k) if k > 0 => {
            let lim = k.min(MAX_AINODE_INPUT_POINTS);
            (format!("{trimmed} ORDER BY time DESC LIMIT {lim}"), true)
        }
        InferenceWindow::Head(k) if k > 0 => (format!("{trimmed} LIMIT {k}"), false),
        InferenceWindow::All => (
            format!("{trimmed} ORDER BY time DESC LIMIT {MAX_AINODE_INPUT_POINTS}"),
            true,
        ),
        _ => (trimmed.to_string(), false),
    }
}

fn extract_merged_series(
    blocks: Vec<TsBlock>,
    window: &InferenceWindow,
    reverse_to_asc: bool,
) -> Result<MergedSeries> {
    let mut times: Vec<i64> = Vec::new();
    let mut cols: Vec<(TSDataType, Vec<Option<TsValue>>)> = Vec::new();
    for blk in blocks {
        if blk.position_count() == 0 {
            continue;
        }
        if cols.is_empty() {
            for c in &blk.columns {
                cols.push((c.data_type, Vec::new()));
            }
        }
        times.extend_from_slice(&blk.times);
        for (ci, c) in blk.columns.into_iter().enumerate() {
            if let Some((_, dst)) = cols.get_mut(ci) {
                dst.extend(c.values);
            }
        }
    }
    if times.is_empty() || cols.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "input query for inference/forecast returned 0 rows",
        ));
    }
    if reverse_to_asc {
        times.reverse();
        for (_, vals) in &mut cols {
            vals.reverse();
        }
    }
    let n = times.len();
    let (start, end) = match *window {
        InferenceWindow::All => (0, n),
        InferenceWindow::Tail(k) => (n.saturating_sub(k), n),
        InferenceWindow::Head(k) => (0, n.min(k)),
    };
    let sliced_times = times[start..end].to_vec();
    let sliced_cols: Vec<(TSDataType, Vec<Option<TsValue>>)> = cols
        .into_iter()
        .map(|(dt, vals)| (dt, vals[start..end].to_vec()))
        .collect();
    Ok((sliced_times, sliced_cols))
}

async fn execute_call_inference_async(
    server: &Arc<ClientRpcServer>,
    parsed: &ParsedCallInference,
    session: &ClientSession,
) -> Result<TsExecuteStatementResp> {
    let (inner_sql, reversed) =
        rewrite_tree_sql_with_window_pushdown(&parsed.select_sql, &parsed.window);
    let (_in_cols, blocks) = run_inner_tree_query_async(server, &inner_sql, session).await?;
    let (times, cols) = extract_merged_series(blocks, &parsed.window, reversed)?;
    let req = ForecastTvfRequest {
        model_id: parsed.model_id.clone(),
        times,
        columns: cols,
        output_length: parsed.output_length,
        output_start_time: None,
        output_interval: parsed.output_interval,
        options: parsed.options.clone(),
    };
    let backend = DataNodeForecastBackend::from_server(server);
    let pred = tokio::task::spawn_blocking(move || backend.forecast(&req))
        .await
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))??;
    build_call_inference_resp(pred, parsed.generate_time)
}

fn execute_call_inference_sync(
    server: &ClientRpcServer,
    parsed: &ParsedCallInference,
    session: &ClientSession,
) -> Result<TsExecuteStatementResp> {
    let (inner_sql, reversed) =
        rewrite_tree_sql_with_window_pushdown(&parsed.select_sql, &parsed.window);
    let (_in_cols, blocks) = run_inner_tree_query_sync(server, &inner_sql, session)?;
    let (times, cols) = extract_merged_series(blocks, &parsed.window, reversed)?;
    let req = ForecastTvfRequest {
        model_id: parsed.model_id.clone(),
        times,
        columns: cols,
        output_length: parsed.output_length,
        output_start_time: None,
        output_interval: parsed.output_interval,
        options: parsed.options.clone(),
    };
    let started = Instant::now();
    let pred = execute_forecast_request(server, &req);
    server
        .ainode_inference_total
        .fetch_add(1, Ordering::Relaxed);
    server.ainode_inference_latency.observe(started.elapsed());
    build_call_inference_resp(pred?, parsed.generate_time)
}

fn build_call_inference_resp(
    pred: ForecastTvfResponse,
    generate_time: bool,
) -> Result<TsExecuteStatementResp> {
    let n_rows = pred.times.len();
    let n_cols = pred.columns.len();
    let col_names: Vec<FastStr> = (0..n_cols)
        .map(|i| FastStr::from(format!("output{i}")))
        .collect();
    let type_names: Vec<FastStr> = vec![FastStr::from(TSDataType::Double.as_java_name()); n_cols];
    let ts_cols: Vec<TsColumn> = pred
        .columns
        .into_iter()
        .map(|vals| {
            TsColumn::new(
                TSDataType::Double,
                vals.into_iter().map(|v| v.map(TsValue::Double)).collect(),
            )
        })
        .collect();
    let out_times = if generate_time {
        pred.times
    } else {
        (0..n_rows as i64).collect()
    };
    let blk = TsBlock::new(out_times, ts_cols)?;
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(type_names),
        ignore_time_stamp: Some(!generate_time),
        query_result: Some(vec![Bytes::from(blk.serialize_to_bytes()?)]),
        more_data: Some(false),
        table_model: Some(false),
        ..Default::default()
    })
}

async fn execute_tree_select_forecast_async(
    server: &Arc<ClientRpcServer>,
    parsed: &ParsedTreeForecast,
    session: &ClientSession,
) -> Result<TsExecuteStatementResp> {
    let base_sql = format!(
        "SELECT {} FROM {}",
        parsed.target_exprs.join(", "),
        parsed.from_tail
    );
    let (inner_sql, reversed) =
        rewrite_tree_sql_with_window_pushdown(&base_sql, &InferenceWindow::All);
    let (in_col_names, blocks) = run_inner_tree_query_async(server, &inner_sql, session).await?;
    let (times, cols) = extract_merged_series(blocks, &InferenceWindow::All, reversed)?;
    let req = ForecastTvfRequest {
        model_id: parsed.model_id.clone(),
        times: times.clone(),
        columns: cols.clone(),
        output_length: parsed.output_length,
        output_start_time: parsed.output_start_time,
        output_interval: parsed.output_interval,
        options: parsed.options.clone(),
    };
    let backend = DataNodeForecastBackend::from_server(server);
    let pred = tokio::task::spawn_blocking(move || backend.forecast(&req))
        .await
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))??;
    build_tree_forecast_resp(&in_col_names, &times, &cols, pred, parsed)
}

fn execute_tree_select_forecast_sync(
    server: &ClientRpcServer,
    parsed: &ParsedTreeForecast,
    session: &ClientSession,
) -> Result<TsExecuteStatementResp> {
    let base_sql = format!(
        "SELECT {} FROM {}",
        parsed.target_exprs.join(", "),
        parsed.from_tail
    );
    let (inner_sql, reversed) =
        rewrite_tree_sql_with_window_pushdown(&base_sql, &InferenceWindow::All);
    let (in_col_names, blocks) = run_inner_tree_query_sync(server, &inner_sql, session)?;
    let (times, cols) = extract_merged_series(blocks, &InferenceWindow::All, reversed)?;
    let req = ForecastTvfRequest {
        model_id: parsed.model_id.clone(),
        times: times.clone(),
        columns: cols.clone(),
        output_length: parsed.output_length,
        output_start_time: parsed.output_start_time,
        output_interval: parsed.output_interval,
        options: parsed.options.clone(),
    };
    let started = Instant::now();
    let pred = execute_forecast_request(server, &req);
    server
        .ainode_inference_total
        .fetch_add(1, Ordering::Relaxed);
    server.ainode_inference_latency.observe(started.elapsed());
    build_tree_forecast_resp(&in_col_names, &times, &cols, pred?, parsed)
}

fn build_tree_forecast_resp(
    in_col_names: &[String],
    in_times: &[i64],
    in_cols: &[(TSDataType, Vec<Option<TsValue>>)],
    pred: ForecastTvfResponse,
    parsed: &ParsedTreeForecast,
) -> Result<TsExecuteStatementResp> {
    let n_cols = pred.columns.len();
    let mut out_times = Vec::new();
    let mut out_cols: Vec<Vec<Option<TsValue>>> = vec![Vec::new(); n_cols];

    if parsed.preserve_input {
        out_times.extend_from_slice(in_times);
        for (ci, (_, vals)) in in_cols.iter().enumerate() {
            if let Some(dst) = out_cols.get_mut(ci) {
                for v in vals {
                    let f = match v {
                        Some(TsValue::Double(x)) => Some(TsValue::Double(*x)),
                        Some(TsValue::Float(x)) => Some(TsValue::Double(f64::from(*x))),
                        Some(TsValue::Int32(x)) => Some(TsValue::Double(f64::from(*x))),
                        Some(TsValue::Int64(x)) => Some(TsValue::Double(*x as f64)),
                        _ => None,
                    };
                    dst.push(f);
                }
            }
        }
    }

    out_times.extend_from_slice(&pred.times);
    for (ci, col) in pred.columns.into_iter().enumerate() {
        if let Some(dst) = out_cols.get_mut(ci) {
            for v in col {
                dst.push(v.map(TsValue::Double));
            }
        }
    }

    if let Some(lim) = parsed.limit {
        out_times.truncate(lim);
        for col in &mut out_cols {
            col.truncate(lim);
        }
    }

    let col_names: Vec<FastStr> = (0..n_cols)
        .map(|i| {
            let base = in_col_names
                .get(i)
                .cloned()
                .unwrap_or_else(|| format!("s{i}"));
            FastStr::from(format!("forecast({base})"))
        })
        .collect();
    let type_names: Vec<FastStr> = vec![FastStr::from(TSDataType::Double.as_java_name()); n_cols];
    let ts_cols: Vec<TsColumn> = out_cols
        .into_iter()
        .map(|vals| TsColumn::new(TSDataType::Double, vals))
        .collect();
    let blk = TsBlock::new(out_times, ts_cols)?;
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(1),
        columns: Some(col_names),
        data_type_list: Some(type_names),
        ignore_time_stamp: Some(false),
        query_result: Some(vec![Bytes::from(blk.serialize_to_bytes()?)]),
        more_data: Some(false),
        table_model: Some(false),
        ..Default::default()
    })
}

/// Parses `CALL INFERENCE(<model_id>, "<select_sql>" [, window=tail(N)|head(N)|count(N)] [, generateTime=true|false] [, outputLength=N] [, outputInterval=<ms>] [, options='...'])`.
fn try_parse_call_inference(raw_sql: &str) -> Option<Result<ParsedCallInference>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let up = trimmed.to_ascii_uppercase();
    if !up.starts_with("CALL ") {
        return None;
    }
    let rest = trimmed[4..].trim_start();
    if !rest.to_ascii_uppercase().starts_with("INFERENCE") {
        return None;
    }
    let after_kw = rest[9..].trim_start();
    if !after_kw.starts_with('(') || !after_kw.ends_with(')') {
        return Some(Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "expected `CALL INFERENCE(<model_id>, \"<select_sql>\" [, ...])`",
        )));
    }
    let inner = &after_kw[1..after_kw.len() - 1];
    let parts = split_top_level_args(inner);
    if parts.len() < 2 {
        return Some(Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "CALL INFERENCE requires at least `<model_id>` and `<select_sql>`",
        )));
    }
    let model_id = unquote_ident_or_str(parts[0].trim());
    let select_sql = unquote_ident_or_str(parts[1].trim());
    if model_id.is_empty() || select_sql.is_empty() {
        return Some(Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "CALL INFERENCE model_id and select_sql cannot be empty",
        )));
    }

    let mut window = InferenceWindow::All;
    let mut generate_time = false;
    let mut output_length = 96usize;
    let mut output_interval = None;
    let mut options = BTreeMap::new();

    for opt in &parts[2..] {
        let Some((k, v)) = opt.split_once('=') else {
            return Some(Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("invalid CALL INFERENCE option '{opt}', expected key=value"),
            )));
        };
        let key = unquote_ident_or_str(k.trim()).to_ascii_lowercase();
        let val = v.trim();
        let val_unq = unquote_ident_or_str(val);
        match key.as_str() {
            "window" => {
                let vu = val_unq.to_ascii_lowercase();
                if let Some(n_str) = vu.strip_prefix("tail(").and_then(|s| s.strip_suffix(')')) {
                    let n = match n_str.trim().parse::<usize>() {
                        Ok(v) if v > 0 => v,
                        _ => {
                            return Some(Err(IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("invalid tail window '{val}'"),
                            )));
                        }
                    };
                    window = InferenceWindow::Tail(n);
                } else if let Some(n_str) = vu
                    .strip_prefix("head(")
                    .or_else(|| vu.strip_prefix("count("))
                    .and_then(|s| s.strip_suffix(')'))
                {
                    let n = match n_str.trim().parse::<usize>() {
                        Ok(v) if v > 0 => v,
                        _ => {
                            return Some(Err(IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("invalid head/count window '{val}'"),
                            )));
                        }
                    };
                    window = InferenceWindow::Head(n);
                } else {
                    return Some(Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("unsupported CALL INFERENCE window '{val}' (use tail(N)/head(N)/count(N))"),
                    )));
                }
            }
            "generatetime" | "generate_time" => {
                generate_time = val_unq.eq_ignore_ascii_case("true");
            }
            "outputlength" | "output_length" => match val_unq.parse::<usize>() {
                Ok(n) if (1..=100_000).contains(&n) => output_length = n,
                _ => {
                    return Some(Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid outputLength '{val}'"),
                    )));
                }
            },
            "outputinterval" | "output_interval" => match parse_duration_ms(&val_unq) {
                Ok(ms) if ms > 0 => output_interval = Some(ms),
                _ => {
                    return Some(Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid outputInterval '{val}'"),
                    )));
                }
            },
            "options" | "model_options" => {
                for pair in val_unq.split(',') {
                    if let Some((pk, pv)) = pair.split_once('=') {
                        if !pk.trim().is_empty() {
                            options.insert(pk.trim().to_string(), pv.trim().to_string());
                        }
                    }
                }
            }
            "timeout" => {}
            other => {
                options.insert(other.to_string(), val_unq);
            }
        }
    }

    Some(Ok(ParsedCallInference {
        model_id,
        select_sql,
        window,
        generate_time,
        output_length,
        output_interval,
        options,
    }))
}

/// Parses Tree `SELECT forecast(s1 [, s2, ...], 'MODEL_ID'='...', ...) FROM <path> [WHERE ...] [ORDER BY ...] [LIMIT N]`.
fn try_parse_tree_select_forecast(raw_sql: &str) -> Option<Result<ParsedTreeForecast>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let up = trimmed.to_ascii_uppercase();
    if !up.starts_with("SELECT ") {
        return None;
    }
    let after_sel = trimmed[7..].trim_start();
    if !after_sel.to_ascii_uppercase().starts_with("FORECAST") {
        return None;
    }
    let after_fn = after_sel[8..].trim_start();
    if !after_fn.starts_with('(') {
        return None;
    }
    let close_idx = find_matching_paren_idx(after_fn)?;
    let args_inner = &after_fn[1..close_idx];
    let rest = after_fn[close_idx + 1..].trim();

    // Locate `FROM ` after optional `AS alias`.
    let rest_up = rest.to_ascii_uppercase();
    let from_pos = if rest_up.starts_with("FROM ") {
        0
    } else if let Some(idx) = rest_up.find(" FROM ") {
        idx + 1
    } else {
        return Some(Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "SELECT forecast(...) requires a FROM clause",
        )));
    };
    let mut from_tail = rest[from_pos + 5..].trim().to_string();

    // Extract optional trailing `LIMIT N` so the inner query still fetches full history for forecast.
    let mut limit = None;
    let ft_up = from_tail.to_ascii_uppercase();
    if let Some(lim_pos) = ft_up.rfind(" LIMIT ") {
        let lim_str = from_tail[lim_pos + 7..].trim();
        if let Ok(n) = lim_str.parse::<usize>() {
            limit = Some(n);
            from_tail = from_tail[..lim_pos].trim().to_string();
        }
    }

    let args = split_top_level_args(args_inner);
    let mut target_exprs = Vec::new();
    let mut model_id: Option<String> = None;
    let mut output_length = 96usize;
    let mut output_start_time = None;
    let mut output_interval = None;
    let mut preserve_input = false;
    let mut options = BTreeMap::new();

    for arg in args {
        let a = arg.trim();
        if a.is_empty() {
            continue;
        }
        if let Some((k, v)) = split_top_level_eq(a) {
            let key = unquote_ident_or_str(k.trim()).to_ascii_uppercase();
            let val = unquote_ident_or_str(v.trim());
            match key.as_str() {
                "MODEL_ID" => model_id = Some(val),
                "OUTPUT_LENGTH" => match val.parse::<usize>() {
                    Ok(n) if (1..=100_000).contains(&n) => output_length = n,
                    _ => {
                        return Some(Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid OUTPUT_LENGTH '{val}'"),
                        )));
                    }
                },
                "OUTPUT_START_TIME" => match val.parse::<i64>() {
                    Ok(t) => output_start_time = Some(t),
                    Err(_) => {
                        return Some(Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid OUTPUT_START_TIME '{val}'"),
                        )));
                    }
                },
                "OUTPUT_INTERVAL" => match parse_duration_ms(&val) {
                    Ok(ms) if ms > 0 => output_interval = Some(ms),
                    _ => {
                        return Some(Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid OUTPUT_INTERVAL '{val}'"),
                        )));
                    }
                },
                "PRESERVE_INPUT" | "KEEP_INPUT" => {
                    preserve_input = val.eq_ignore_ascii_case("true");
                }
                "MODEL_OPTIONS" | "OPTIONS" => {
                    for pair in val.split(',') {
                        if let Some((pk, pv)) = pair.split_once('=') {
                            if !pk.trim().is_empty() {
                                options.insert(pk.trim().to_string(), pv.trim().to_string());
                            }
                        }
                    }
                }
                _ => {
                    options.insert(key.to_ascii_lowercase(), val);
                }
            }
        } else {
            target_exprs.push(a.to_string());
        }
    }

    if target_exprs.is_empty() {
        return Some(Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "SELECT forecast(...) requires at least one target measurement column",
        )));
    }
    let Some(model_id) = model_id.filter(|s| !s.is_empty()) else {
        return Some(Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "SELECT forecast(...) requires `'MODEL_ID'='...'` parameter",
        )));
    };

    Some(Ok(ParsedTreeForecast {
        target_exprs,
        from_tail,
        limit,
        model_id,
        output_length,
        output_start_time,
        output_interval,
        preserve_input,
        options,
    }))
}

fn find_matching_paren_idx(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
    }
    None
}

fn split_top_level_args(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                out.push(s[start..i].to_string());
                start = i + 1;
            }
            _ => {}
        }
    }
    if start <= s.len() {
        out.push(s[start..].to_string());
    }
    out
}

fn split_top_level_eq(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut depth = 0usize;
    for (i, &b) in bytes.iter().enumerate() {
        if let Some(q) = quote {
            if b == q {
                quote = None;
            }
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            continue;
        }
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b'=' if depth == 0 => return Some((&s[..i], &s[i + 1..])),
            _ => {}
        }
    }
    None
}

fn unquote_ident_or_str(s: &str) -> String {
    let t = s.trim();
    if t.len() >= 2
        && ((t.starts_with('\'') && t.ends_with('\''))
            || (t.starts_with('"') && t.ends_with('"'))
            || (t.starts_with('`') && t.ends_with('`')))
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}
