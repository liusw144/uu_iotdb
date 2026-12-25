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
use std::sync::Arc;

use bytes::Bytes;
use iotdb_common::{
    atomic_write_synced, format_host_port, parse_host_port, IoTDBError, Result, TSStatusCode,
    IOTDB_VERSION,
};
use iotdb_confignode::{
    AINodeInfo, ConfigControlClient, ConfigControlRequest, ConfigControlResponse, NodeStatus,
    RegisteredModelInfo,
};
use iotdb_plugin_host::AINodeManager;
use iotdb_sql::{parse_ainode_statement, AINodeStatement};
use iotdb_thrift::ainode::{
    TDeleteModelReq, TLoadModelReq, TRegisterModelReq, TShowLoadedModelsReq, TShowModelsReq,
    TUnloadModelReq,
};
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::FastStr;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::ainode_client::ThriftAINodeClient;
use crate::auth::{Authorizer, SystemPrivilege};
use crate::rpc::ClientRpcServer;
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
