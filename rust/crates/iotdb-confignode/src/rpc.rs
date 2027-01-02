//! Multi-process ConfigNode control RPC server, client, and Raft election/heartbeat runtime.

use std::collections::{BTreeMap, HashMap};
use std::net::ToSocketAddrs;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{ConsensusGroupId, RaftNode, RaftRole};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::node_manager::NodeManager;
use crate::partition::{PartitionManager, RegionReplicaSet};
use crate::procedure::{ProcedureExecutor, ProcedureKind, ProcedureRecord};
use crate::state_machine::{
    encode_command, AINodeInfo, ClusterCommand, ConfigNodeInfo, ConfigNodeLocation,
    ConfigNodeStateMachine, DataNodeInfo, DataNodeLocation, NodeStatus, RegisteredModelInfo,
};
use crate::thrift_mux::{handle_thrift_frame, is_thrift_frame, probe_ai_heartbeat_sync};

const MAX_CONTROL_FRAME_BYTES: usize = 16 * 1024 * 1024;
const CONTROL_IO_TIMEOUT: Duration = Duration::from_secs(3);

/// Snapshot of the live cluster topology served by ConfigNode.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterOverview {
    pub leader_id: Option<i32>,
    pub term: u64,
    pub config_nodes: Vec<ConfigNodeInfo>,
    pub data_nodes: Vec<DataNodeInfo>,
    pub regions: Vec<RegionReplicaSet>,
    #[serde(default)]
    pub ai_nodes: Vec<AINodeInfo>,
    #[serde(default)]
    pub models: Vec<RegisteredModelInfo>,
}

/// Framed JSON requests for ConfigNode's control-plane TCP port (`--control-port`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConfigControlRequest {
    GetStatus,
    RegisterConfigNode {
        location: ConfigNodeLocation,
    },
    RegisterDataNode {
        location: DataNodeLocation,
        cpu_cores: u32,
        max_memory_bytes: u64,
    },
    Heartbeat {
        node_id: i32,
    },
    GetOrCreateDataPartition {
        database: String,
        device_id: String,
        timestamp: i64,
        replication_factor: usize,
    },
    GetClusterOverview,
    MigrateRegion {
        region_id: ConsensusGroupId,
        from_dn_id: i32,
        to_dn_id: i32,
    },
    ExtendRegion {
        region_id: ConsensusGroupId,
        to_dn_id: i32,
    },
    RemoveRegion {
        region_id: ConsensusGroupId,
        from_dn_id: i32,
    },
    RemoveDataNode {
        dn_id: i32,
        /// When `true`, assumes the caller has already migrated data-plane replicas and only
        /// commits `ClusterCommand::RemoveDataNode`; when `false`, rebalances metadata first.
        #[serde(default)]
        metadata_only: bool,
    },
    SubmitProcedure {
        kind: ProcedureKind,
    },
    GetProcedure {
        proc_id: u64,
    },
    ListProcedures,
    RemoveAINode {
        node_id: i32,
    },
    RegisterModel {
        model: RegisteredModelInfo,
    },
    DropModel {
        model_id: String,
    },
}

/// Responses returned by [`ConfigControlServer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ConfigControlResponse {
    Status {
        node_id: i32,
        role: String,
        leader_id: Option<i32>,
        term: u64,
        commit_index: u64,
        leader_control_addr: Option<String>,
    },
    Ok,
    RegisteredDataNode {
        node_id: i32,
        overview: ClusterOverview,
    },
    Partition {
        region: RegionReplicaSet,
    },
    Overview(ClusterOverview),
    Procedure(ProcedureRecord),
    Procedures(Vec<ProcedureRecord>),
    NotLeader {
        leader_id: Option<i32>,
        leader_control_addr: Option<String>,
    },
    Error {
        code: i32,
        message: String,
    },
}

fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Server-side runtime wiring [`RaftNode`], [`ConfigNodeStateMachine`], [`NodeManager`], and
/// [`PartitionManager`] to a live TCP control port (`--control-port`).
pub struct ConfigControlServer {
    pub node_id: i32,
    pub raft: Arc<RaftNode>,
    pub sm: Arc<ConfigNodeStateMachine>,
    pub node_manager: Arc<NodeManager>,
    pub partition_manager: Arc<PartitionManager>,
    pub control_peers: Arc<BTreeMap<i32, String>>,
    procedure_executor: RwLock<Option<Arc<ProcedureExecutor>>>,
    security: RwLock<Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>>,
    /// Lock serializing write proposals so concurrent DataNode allocations don't race IDs.
    write_lock: tokio::sync::Mutex<()>,
}

impl ConfigControlServer {
    pub fn new(
        node_id: i32,
        raft: Arc<RaftNode>,
        sm: Arc<ConfigNodeStateMachine>,
        node_manager: Arc<NodeManager>,
        partition_manager: Arc<PartitionManager>,
        control_peers: BTreeMap<i32, String>,
    ) -> Self {
        Self {
            node_id,
            raft,
            sm,
            node_manager,
            partition_manager,
            control_peers: Arc::new(control_peers),
            procedure_executor: RwLock::new(None),
            security: RwLock::new(Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            )),
            write_lock: tokio::sync::Mutex::new(()),
        }
    }

    /// Configures TLS/mTLS, shared cluster token, and connection concurrency limits on port 10710.
    pub fn set_security(
        &self,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
    ) {
        *self.security.write() = security;
    }

    /// Attaches a persistent [`ProcedureExecutor`] (`cn_proc.redb`) for two-phase distributed DDL
    /// and automatic recovery on Leader election / switchover.
    pub fn attach_procedure_executor(&self, exec: Arc<ProcedureExecutor>) {
        *self.procedure_executor.write() = Some(exec);
    }

    pub fn procedure_executor(&self) -> Option<Arc<ProcedureExecutor>> {
        self.procedure_executor.read().clone()
    }

    fn leader_control_addr(&self) -> Option<String> {
        let lid = if self.raft.role() == RaftRole::Leader {
            Some(self.node_id)
        } else {
            self.raft.leader_id()
        };
        lid.and_then(|id| self.control_peers.get(&id).cloned())
    }

    pub(crate) fn leader_control_addr_pub(&self) -> Option<String> {
        self.leader_control_addr()
    }

    pub fn build_overview(&self) -> ClusterOverview {
        let leader_id = if self.raft.role() == RaftRole::Leader {
            Some(self.node_id)
        } else {
            self.raft.leader_id()
        };
        ClusterOverview {
            leader_id,
            term: self.raft.current_term(),
            config_nodes: self.sm.list_config_nodes(),
            data_nodes: self.sm.list_data_nodes(),
            regions: self.partition_manager.list_all_regions(),
            ai_nodes: self.sm.list_ai_nodes(),
            models: self.sm.list_models(),
        }
    }

    fn not_leader_resp(&self) -> ConfigControlResponse {
        ConfigControlResponse::NotLeader {
            leader_id: self.raft.leader_id(),
            leader_control_addr: self.leader_control_addr(),
        }
    }

    async fn handle_request(&self, req: ConfigControlRequest) -> ConfigControlResponse {
        match req {
            ConfigControlRequest::GetStatus => {
                let role = format!("{:?}", self.raft.role());
                let leader_id = if self.raft.role() == RaftRole::Leader {
                    Some(self.node_id)
                } else {
                    self.raft.leader_id()
                };
                ConfigControlResponse::Status {
                    node_id: self.node_id,
                    role,
                    leader_id,
                    term: self.raft.current_term(),
                    commit_index: self.raft.commit_index(),
                    leader_control_addr: self.leader_control_addr(),
                }
            }
            ConfigControlRequest::GetClusterOverview => {
                if self.raft.role() != RaftRole::Leader {
                    // Allow read-only fallback if no leader is visible yet, otherwise redirect to leader
                    // so callers see the freshest committed state.
                    if self.leader_control_addr().is_some() {
                        return self.not_leader_resp();
                    }
                    return ConfigControlResponse::Overview(self.build_overview());
                }
                // Linearizable ReadIndex check on multi-node clusters: verify quorum leadership
                // before serving cluster topology so a partitioned stale leader never serves stale state.
                if self.raft.members().len() > 1 {
                    let raft = Arc::clone(&self.raft);
                    let confirmed = tokio::task::spawn_blocking(move || raft.confirm_leadership())
                        .await
                        .ok()
                        .and_then(|r| r.ok())
                        .is_some();
                    if !confirmed {
                        return self.not_leader_resp();
                    }
                }
                ConfigControlResponse::Overview(self.build_overview())
            }
            ConfigControlRequest::RegisterConfigNode { location } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let nm = Arc::clone(&self.node_manager);
                let res = tokio::task::spawn_blocking(move || {
                    nm.register_config_node(location, now_epoch_ms())
                })
                .await;
                match res {
                    Ok(Ok(())) => ConfigControlResponse::Ok,
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::RegisterDataNode {
                mut location,
                cpu_cores,
                max_memory_bytes,
            } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                if location.node_id <= 0 {
                    // Reuse existing ID for the same endpoint, else allocate starting at 101 so
                    // DataNode IDs never collide with ConfigNode IDs (1..N) in NodeManager.
                    let existing = self.sm.list_data_nodes();
                    if let Some(found) = existing.iter().find(|d| {
                        d.location.internal_ip == location.internal_ip
                            && d.location.internal_port == location.internal_port
                    }) {
                        location.node_id = found.location.node_id;
                    } else {
                        let max_dn = existing
                            .iter()
                            .map(|d| d.location.node_id)
                            .max()
                            .unwrap_or(100);
                        location.node_id = max_dn.max(100) + 1;
                    }
                }
                let assigned_id = location.node_id;
                let nm = Arc::clone(&self.node_manager);
                let res = tokio::task::spawn_blocking(move || {
                    nm.register_data_node(location, cpu_cores, max_memory_bytes, now_epoch_ms())
                })
                .await;
                match res {
                    Ok(Ok(())) => ConfigControlResponse::RegisteredDataNode {
                        node_id: assigned_id,
                        overview: self.build_overview(),
                    },
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::Heartbeat { node_id } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let nm = Arc::clone(&self.node_manager);
                let known = self
                    .sm
                    .list_data_nodes()
                    .into_iter()
                    .any(|d| d.location.node_id == node_id);
                if !known {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: format!("unknown DataNode {node_id}; re-register required"),
                    };
                }
                let res = tokio::task::spawn_blocking(move || {
                    nm.record_heartbeat(node_id, now_epoch_ms())
                })
                .await;
                match res {
                    Ok(Ok(())) => ConfigControlResponse::Overview(self.build_overview()),
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::GetOrCreateDataPartition {
                database,
                device_id,
                timestamp,
                replication_factor,
            } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let pm = Arc::clone(&self.partition_manager);
                // Strictly honor the requested replication factor (never silently downgrade to RF=1
                // when `running_count < replication_factor`; PartitionManager returns NoEnoughDataNode
                // for new region allocations while continuing to serve existing partitions).
                let eff_rf = replication_factor.max(1);
                let res = tokio::task::spawn_blocking(move || {
                    pm.get_or_create_data_partition(&database, &device_id, timestamp, eff_rf)
                })
                .await;
                match res {
                    Ok(Ok(region)) => ConfigControlResponse::Partition { region },
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::MigrateRegion {
                region_id,
                from_dn_id,
                to_dn_id,
            } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let pm = Arc::clone(&self.partition_manager);
                let res = tokio::task::spawn_blocking(move || {
                    pm.migrate_region(region_id, from_dn_id, to_dn_id)
                })
                .await;
                match res {
                    Ok(Ok(_)) => ConfigControlResponse::Overview(self.build_overview()),
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::ExtendRegion {
                region_id,
                to_dn_id,
            } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let pm = Arc::clone(&self.partition_manager);
                let res =
                    tokio::task::spawn_blocking(move || pm.extend_region(region_id, to_dn_id))
                        .await;
                match res {
                    Ok(Ok(_)) => ConfigControlResponse::Overview(self.build_overview()),
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::RemoveRegion {
                region_id,
                from_dn_id,
            } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let pm = Arc::clone(&self.partition_manager);
                let res = tokio::task::spawn_blocking(move || {
                    pm.remove_region_replica(region_id, from_dn_id)
                })
                .await;
                match res {
                    Ok(Ok(_)) => ConfigControlResponse::Overview(self.build_overview()),
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::RemoveDataNode {
                dn_id,
                metadata_only,
            } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let pm = Arc::clone(&self.partition_manager);
                let res = tokio::task::spawn_blocking(move || {
                    if metadata_only {
                        pm.remove_datanode_record(dn_id)
                    } else {
                        pm.remove_datanode_and_rebalance(dn_id).map(|_| ())
                    }
                })
                .await;
                match res {
                    Ok(Ok(())) => ConfigControlResponse::Overview(self.build_overview()),
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::SubmitProcedure { kind } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let Some(exec) = self.procedure_executor() else {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::UnsupportedOperation.code(),
                        message: "ProcedureExecutor is not attached to ConfigControlServer"
                            .to_string(),
                    };
                };
                let _guard = self.write_lock.lock().await;
                let res = tokio::task::spawn_blocking(move || exec.submit_and_run(kind)).await;
                match res {
                    Ok(Ok(rec)) => ConfigControlResponse::Procedure(rec),
                    Ok(Err(e)) => {
                        if e.status_code() == TSStatusCode::RedirectionRecommend {
                            self.not_leader_resp()
                        } else {
                            ConfigControlResponse::Error {
                                code: e.status_code().code(),
                                message: e.to_string(),
                            }
                        }
                    }
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::GetProcedure { proc_id } => {
                if self.raft.role() != RaftRole::Leader && self.leader_control_addr().is_some() {
                    return self.not_leader_resp();
                }
                let Some(exec) = self.procedure_executor() else {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::UnsupportedOperation.code(),
                        message: "ProcedureExecutor is not attached to ConfigControlServer"
                            .to_string(),
                    };
                };
                let res = tokio::task::spawn_blocking(move || exec.get_record(proc_id)).await;
                match res {
                    Ok(Ok(Some(rec))) => ConfigControlResponse::Procedure(rec),
                    Ok(Ok(None)) => ConfigControlResponse::Error {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("procedure {proc_id} not found"),
                    },
                    Ok(Err(e)) => ConfigControlResponse::Error {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    },
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::ListProcedures => {
                if self.raft.role() != RaftRole::Leader && self.leader_control_addr().is_some() {
                    return self.not_leader_resp();
                }
                let Some(exec) = self.procedure_executor() else {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::UnsupportedOperation.code(),
                        message: "ProcedureExecutor is not attached to ConfigControlServer"
                            .to_string(),
                    };
                };
                let res = tokio::task::spawn_blocking(move || exec.list_records()).await;
                match res {
                    Ok(Ok(recs)) => ConfigControlResponse::Procedures(recs),
                    Ok(Err(e)) => ConfigControlResponse::Error {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    },
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::RemoveAINode { node_id } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let Ok(cmd) = encode_command(&ClusterCommand::RemoveAINode { node_id }) else {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: "encode RemoveAINode failed".to_string(),
                    };
                };
                let raft = Arc::clone(&self.raft);
                match tokio::task::spawn_blocking(move || raft.propose(cmd)).await {
                    Ok(Ok(_)) => ConfigControlResponse::Ok,
                    Ok(Err(e)) if e.status_code() == TSStatusCode::RedirectionRecommend => {
                        self.not_leader_resp()
                    }
                    Ok(Err(e)) => ConfigControlResponse::Error {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    },
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::RegisterModel { model } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let Ok(cmd) = encode_command(&ClusterCommand::RegisterModel { model }) else {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: "encode RegisterModel failed".to_string(),
                    };
                };
                let raft = Arc::clone(&self.raft);
                match tokio::task::spawn_blocking(move || raft.propose(cmd)).await {
                    Ok(Ok(_)) => ConfigControlResponse::Ok,
                    Ok(Err(e)) if e.status_code() == TSStatusCode::RedirectionRecommend => {
                        self.not_leader_resp()
                    }
                    Ok(Err(e)) => ConfigControlResponse::Error {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    },
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
            ConfigControlRequest::DropModel { model_id } => {
                if self.raft.role() != RaftRole::Leader {
                    return self.not_leader_resp();
                }
                let _guard = self.write_lock.lock().await;
                let Ok(cmd) = encode_command(&ClusterCommand::DropModel { model_id }) else {
                    return ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: "encode DropModel failed".to_string(),
                    };
                };
                let raft = Arc::clone(&self.raft);
                match tokio::task::spawn_blocking(move || raft.propose(cmd)).await {
                    Ok(Ok(_)) => ConfigControlResponse::Ok,
                    Ok(Err(e)) if e.status_code() == TSStatusCode::RedirectionRecommend => {
                        self.not_leader_resp()
                    }
                    Ok(Err(e)) => ConfigControlResponse::Error {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    },
                    Err(e) => ConfigControlResponse::Error {
                        code: TSStatusCode::InternalServerError.code(),
                        message: e.to_string(),
                    },
                }
            }
        }
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        use iotdb_common::security::cluster_transport::{
            accept_cluster_stream, read_authed_frame_len_async,
        };
        let sec_snapshot = self.security.read().clone();
        let conn_sem = Arc::new(tokio::sync::Semaphore::new(
            sec_snapshot.effective_max_connections(),
        ));
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                res = listener.accept() => {
                    let (raw_stream, _) = res?;
                    let _ = raw_stream.set_nodelay(true);
                    let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                        drop(raw_stream);
                        continue;
                    };
                    let this = Arc::clone(&self);
                    let sec = this.security.read().clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let mut stream = match tokio::time::timeout(
                            CONTROL_IO_TIMEOUT,
                            accept_cluster_stream(raw_stream, &sec),
                        )
                        .await
                        {
                            Ok(Ok(s)) => s,
                            _ => return,
                        };
                        let len_buf = match tokio::time::timeout(
                            CONTROL_IO_TIMEOUT,
                            read_authed_frame_len_async(&mut stream, &sec),
                        )
                        .await
                        {
                            Ok(Ok(b)) => b,
                            _ => return,
                        };
                        let len = u32::from_be_bytes(len_buf) as usize;
                        if len == 0 || len > MAX_CONTROL_FRAME_BYTES {
                            return;
                        }
                        let mut buf = vec![0u8; len];
                        if tokio::time::timeout(CONTROL_IO_TIMEOUT, stream.read_exact(&mut buf))
                            .await
                            .ok()
                            .and_then(|r| r.ok())
                            .is_none()
                        {
                            return;
                        }

                        // Protocol multiplexing on port 10710:
                        // - First byte 0x80 / 0x82 => Framed Thrift `IConfigNodeRPCService` (persistent connection loop)
                        // - First byte '{' (0x7B) / '"' (0x22) => JSON `ConfigControlRequest`
                        if is_thrift_frame(&buf) {
                            let mut cur_buf = buf;
                            loop {
                                let Some(out) = handle_thrift_frame(&this, cur_buf).await else {
                                    break;
                                };
                                if stream.write_all(&(out.len() as u32).to_be_bytes()).await.is_err()
                                    || stream.write_all(&out).await.is_err()
                                    || stream.flush().await.is_err()
                                {
                                    break;
                                }
                                let mut next_len_buf = [0u8; 4];
                                if tokio::time::timeout(
                                    Duration::from_secs(30),
                                    stream.read_exact(&mut next_len_buf),
                                )
                                .await
                                .ok()
                                .and_then(|r| r.ok())
                                .is_none()
                                {
                                    break;
                                }
                                let next_len = u32::from_be_bytes(next_len_buf) as usize;
                                if next_len == 0 || next_len > MAX_CONTROL_FRAME_BYTES {
                                    break;
                                }
                                cur_buf = vec![0u8; next_len];
                                if tokio::time::timeout(
                                    CONTROL_IO_TIMEOUT,
                                    stream.read_exact(&mut cur_buf),
                                )
                                .await
                                .ok()
                                .and_then(|r| r.ok())
                                .is_none()
                                {
                                    break;
                                }
                            }
                            return;
                        }

                        let resp = match serde_json::from_slice::<ConfigControlRequest>(&buf) {
                            Ok(req) => this.handle_request(req).await,
                            Err(e) => ConfigControlResponse::Error {
                                code: TSStatusCode::IllegalParameter.code(),
                                message: format!("decode ConfigControlRequest: {e}"),
                            },
                        };
                        if let Ok(out) = serde_json::to_vec(&resp) {
                            let _ = stream.write_all(&(out.len() as u32).to_be_bytes()).await;
                            let _ = stream.write_all(&out).await;
                            let _ = stream.flush().await;
                        }
                    });
                }
            }
        }
        Ok(())
    }
}

/// Async TCP client for talking to any ConfigNode control port, following Leader redirects.
pub struct ConfigControlClient;

impl ConfigControlClient {
    pub async fn send_once(
        endpoint: &str,
        req: &ConfigControlRequest,
    ) -> Result<ConfigControlResponse> {
        Self::send_once_with_security(
            endpoint,
            req,
            &iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(),
        )
        .await
    }

    pub async fn send_once_with_security(
        endpoint: &str,
        req: &ConfigControlRequest,
        security: &iotdb_common::security::cluster_transport::ClusterSecurityConfig,
    ) -> Result<ConfigControlResponse> {
        use iotdb_common::security::cluster_transport::{
            connect_cluster_stream, write_cluster_token_async,
        };
        let addrs: Vec<std::net::SocketAddr> = endpoint
            .to_socket_addrs()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("resolve ConfigNode {endpoint}: {e}"),
                )
            })?
            .collect();
        if addrs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("no address resolved for ConfigNode {endpoint}"),
            ));
        }

        let mut connected: Option<TcpStream> = None;
        let mut last_err: Option<IoTDBError> = None;
        for sock in addrs {
            match tokio::time::timeout(Duration::from_millis(1200), TcpStream::connect(sock)).await
            {
                Ok(Ok(s)) => {
                    connected = Some(s);
                    break;
                }
                Ok(Err(e)) => {
                    last_err = Some(IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("connect ConfigNode {endpoint} ({sock}): {e}"),
                    ));
                }
                Err(_) => {
                    last_err = Some(IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("connect timeout to ConfigNode {endpoint} ({sock})"),
                    ));
                }
            }
        }
        let raw_stream = connected.ok_or_else(|| {
            last_err.unwrap_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("unable to connect to ConfigNode {endpoint}"),
                )
            })
        })?;
        let _ = raw_stream.set_nodelay(true);
        let mut stream = connect_cluster_stream(raw_stream, endpoint, security).await?;
        let payload = serde_json::to_vec(req).map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("encode: {e}"))
        })?;
        tokio::time::timeout(CONTROL_IO_TIMEOUT, async {
            write_cluster_token_async(&mut stream, security).await?;
            stream
                .write_all(&(payload.len() as u32).to_be_bytes())
                .await?;
            stream.write_all(&payload).await?;
            stream.flush().await?;
            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await?;
            let len = u32::from_be_bytes(len_buf) as usize;
            if len == 0 || len > MAX_CONTROL_FRAME_BYTES {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid ConfigControlResponse frame size {len}"),
                ));
            }
            let mut buf = vec![0u8; len];
            stream.read_exact(&mut buf).await?;
            Ok(buf)
        })
        .await
        .map_err(|_| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("RPC timeout talking to ConfigNode {endpoint}"),
            )
        })?
        .map_err(IoTDBError::from)
        .and_then(|buf| {
            serde_json::from_slice(&buf).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("decode: {e}"))
            })
        })
    }

    /// Calls the ConfigNode cluster across `seeds`, following any `NotLeader` redirect and
    /// retrying briefly across transient leader-election windows.
    pub async fn call_any(
        seeds: &[String],
        req: &ConfigControlRequest,
    ) -> Result<ConfigControlResponse> {
        Self::call_any_with_security(
            seeds,
            req,
            &iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(),
        )
        .await
    }

    pub async fn call_any_with_security(
        seeds: &[String],
        req: &ConfigControlRequest,
        security: &iotdb_common::security::cluster_transport::ClusterSecurityConfig,
    ) -> Result<ConfigControlResponse> {
        let mut last_err: Option<IoTDBError> = None;
        let max_attempts = match req {
            ConfigControlRequest::GetOrCreateDataPartition { .. }
            | ConfigControlRequest::RegisterDataNode { .. }
            | ConfigControlRequest::RegisterConfigNode { .. } => 8,
            _ => 3,
        };
        for attempt in 0..max_attempts {
            let mut saw_not_leader = false;
            for seed in seeds {
                match Self::send_once_with_security(seed, req, security).await {
                    Ok(ConfigControlResponse::NotLeader {
                        leader_control_addr: Some(leader_addr),
                        ..
                    }) => match Self::send_once_with_security(&leader_addr, req, security).await {
                        Ok(resp) if !matches!(resp, ConfigControlResponse::NotLeader { .. }) => {
                            return Ok(resp);
                        }
                        Ok(_) => {
                            saw_not_leader = true;
                            last_err = Some(IoTDBError::status(
                                TSStatusCode::RedirectionRecommend,
                                "ConfigNode leader redirect did not land on leader",
                            ));
                        }
                        Err(e) => last_err = Some(e),
                    },
                    Ok(ConfigControlResponse::NotLeader {
                        leader_control_addr: None,
                        ..
                    }) => {
                        saw_not_leader = true;
                        last_err = Some(IoTDBError::status(
                            TSStatusCode::RedirectionRecommend,
                            "ConfigNode has no elected leader yet",
                        ));
                    }
                    Ok(resp) => return Ok(resp),
                    Err(e) => last_err = Some(e),
                }
            }
            if attempt + 1 < max_attempts && saw_not_leader {
                tokio::time::sleep(Duration::from_millis(200)).await;
            } else {
                break;
            }
        }
        Err(last_err.unwrap_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "no reachable ConfigNode seed endpoints",
            )
        }))
    }
}

async fn sync_cn_status(srv: &ConfigControlServer, cn_id: i32, target: NodeStatus) {
    let cur = srv
        .sm
        .list_config_nodes()
        .into_iter()
        .find(|c| c.location.node_id == cn_id)
        .map(|c| c.status);
    if cur == Some(target) {
        return;
    }
    if target == NodeStatus::Unknown && cur != Some(NodeStatus::Running) {
        return;
    }
    if let Ok(cmd) = encode_command(&ClusterCommand::UpdateNodeStatus {
        node_id: cn_id,
        status: target,
    }) {
        let raft = Arc::clone(&srv.raft);
        let _ = tokio::task::spawn_blocking(move || raft.propose(cmd)).await;
    }
}

const CONFIGNODE_RAFT_SNAPSHOT_LOG_THRESHOLD: usize = 1000;

fn next_randomized_election_timeout(base: Duration, node_id: i32) -> Duration {
    let base_ms = base.as_millis() as u64;
    let jitter_span = (base_ms / 2).max(200);
    let mut rnd = [0u8; 8];
    let rand_u64 = if iotdb_common::security::random_bytes(&mut rnd).is_ok() {
        u64::from_le_bytes(rnd)
    } else {
        (node_id.unsigned_abs() as u64)
            .wrapping_mul(6364136223846793005)
            .wrapping_add(now_epoch_ms() as u64)
    };
    let jitter_ms = rand_u64 % jitter_span;
    Duration::from_millis(base_ms.saturating_add(jitter_ms))
}

/// Spawns the background Raft leader-heartbeat, follower-election, ConfigNode peer health,
/// periodic Raft log compaction, and DataNode liveness watchdog loops for multi-node ConfigNode deployments.
pub fn spawn_confignode_background_tasks(
    srv: Arc<ConfigControlServer>,
    configured_cns: Vec<ConfigNodeLocation>,
    heartbeat_interval: Duration,
    base_election_timeout: Duration,
    quorum_step_down_timeout: Duration,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let node_id = srv.node_id;
    let mut election_timeout = next_randomized_election_timeout(base_election_timeout, node_id);

    // Spawn independent liveness watchdog task so connect timeouts on dead peers
    // never delay Raft heartbeats or elections.
    let liveness_srv = Arc::clone(&srv);
    let liveness_cns = configured_cns.clone();
    let mut liveness_rx = shutdown.clone();
    tokio::spawn(async move {
        let cn_last_ok = Arc::new(RwLock::new(
            liveness_cns
                .iter()
                .map(|c| (c.node_id, Instant::now()))
                .collect::<HashMap<i32, Instant>>(),
        ));
        let ai_last_ok = Arc::new(RwLock::new(HashMap::<i32, Instant>::new()));
        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = liveness_rx.changed() => {
                    if *liveness_rx.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    if liveness_srv.raft.role() != RaftRole::Leader {
                        continue;
                    }
                    let nm = Arc::clone(&liveness_srv.node_manager);
                    if let Ok(Ok(timed_out)) = tokio::task::spawn_blocking(move || nm.check_liveness(now_epoch_ms())).await {
                        for id in timed_out {
                            warn!(dead_datanode_id = id, "DataNode missed heartbeats; marked Unknown");
                        }
                    }
                    // Active `getAIHeartbeat` liveness probes for all registered AINodes.
                    for ai in liveness_srv.sm.list_ai_nodes() {
                        let aid = ai.location.node_id;
                        let ip = ai.location.internal_ip.clone();
                        let port = ai.location.internal_port;
                        let alive = tokio::task::spawn_blocking(move || {
                            probe_ai_heartbeat_sync(&ip, port, Duration::from_millis(800))
                        })
                        .await
                        .unwrap_or(false);
                        if alive {
                            ai_last_ok.write().insert(aid, Instant::now());
                            if ai.status != NodeStatus::Running {
                                if let Ok(cmd) = encode_command(&ClusterCommand::UpdateNodeStatus {
                                    node_id: aid,
                                    status: NodeStatus::Running,
                                }) {
                                    let raft = Arc::clone(&liveness_srv.raft);
                                    let _ = tokio::task::spawn_blocking(move || raft.propose(cmd)).await;
                                }
                            }
                        } else {
                            let elapsed = {
                                let mut map = ai_last_ok.write();
                                let entry = map.entry(aid).or_insert_with(Instant::now);
                                entry.elapsed()
                            };
                            if elapsed >= Duration::from_secs(3) && ai.status == NodeStatus::Running {
                                warn!(dead_ainode_id = aid, "AINode missed getAIHeartbeat probes; marked Unknown");
                                if let Ok(cmd) = encode_command(&ClusterCommand::UpdateNodeStatus {
                                    node_id: aid,
                                    status: NodeStatus::Unknown,
                                }) {
                                    let raft = Arc::clone(&liveness_srv.raft);
                                    let _ = tokio::task::spawn_blocking(move || raft.propose(cmd)).await;
                                }
                            }
                        }
                    }
                    for cn in &liveness_cns {
                        if cn.node_id == node_id {
                            cn_last_ok.write().insert(cn.node_id, Instant::now());
                            sync_cn_status(&liveness_srv, cn.node_id, NodeStatus::Running).await;
                            continue;
                        }
                        if let Some(ctrl_addr) = liveness_srv.control_peers.get(&cn.node_id) {
                            let ok = ConfigControlClient::send_once(ctrl_addr, &ConfigControlRequest::GetStatus)
                                .await
                                .is_ok();
                            if ok {
                                cn_last_ok.write().insert(cn.node_id, Instant::now());
                                sync_cn_status(&liveness_srv, cn.node_id, NodeStatus::Running).await;
                            } else {
                                let elapsed = cn_last_ok.read().get(&cn.node_id).map(|t| t.elapsed()).unwrap_or(Duration::ZERO);
                                if elapsed > Duration::from_secs(3) {
                                    sync_cn_status(&liveness_srv, cn.node_id, NodeStatus::Unknown).await;
                                }
                            }
                        }
                    }
                }
            }
        }
    });

    let mut hb_rx = shutdown;
    tokio::spawn(async move {
        let mut hb_ticker = tokio::time::interval(heartbeat_interval);
        let mut last_seeded_term: u64 = 0;

        loop {
            tokio::select! {
                _ = hb_rx.changed() => {
                    if *hb_rx.borrow() {
                        break;
                    }
                }
                _ = hb_ticker.tick() => {
                    let role = srv.raft.role();
                    if role == RaftRole::Leader {
                        let raft = Arc::clone(&srv.raft);
                        let _ = tokio::task::spawn_blocking(move || raft.replicate_all()).await;
                        if srv.raft.step_down_if_no_quorum(quorum_step_down_timeout) {
                            warn!(node_id, "ConfigNode Leader lost majority quorum; stepped down to Follower");
                            continue;
                        }
                        let term = srv.raft.current_term();
                        if term != last_seeded_term {
                            last_seeded_term = term;
                            // Immediately initialize DataNode heartbeat grace window on the newly
                            // promoted Leader so healthy DataNodes never flap to Unknown!
                            srv.node_manager.refresh_all_running_heartbeats(now_epoch_ms());
                            let _guard = srv.write_lock.lock().await;
                            // Raft §5.4.2 new-term barrier: commit one entry in the new term so
                            // all log entries from prior terms (including in-flight Procedures)
                            // are committed and applied to `sm` before running recovery.
                            if let Ok(barrier_cmd) = encode_command(&ClusterCommand::PutMeta {
                                namespace: "_raft_leader".into(),
                                key: "term".into(),
                                value: format!("{term}:{node_id}"),
                            }) {
                                let raft_barrier = Arc::clone(&srv.raft);
                                let _ = tokio::task::spawn_blocking(move || {
                                    raft_barrier.propose(barrier_cmd)
                                })
                                .await;
                            }
                            let sm_cns: Vec<i32> = srv.sm.list_config_nodes().into_iter().map(|c| c.location.node_id).collect();
                            for cn in &configured_cns {
                                if !sm_cns.contains(&cn.node_id) {
                                    let nm = Arc::clone(&srv.node_manager);
                                    let loc = cn.clone();
                                    let _ = tokio::task::spawn_blocking(move || nm.register_config_node(loc, now_epoch_ms())).await;
                                }
                            }
                            if let Some(exec) = srv.procedure_executor() {
                                match tokio::task::spawn_blocking(move || exec.recover()).await {
                                    Ok(Ok(recovered)) if !recovered.is_empty() => {
                                        info!(
                                            node_id,
                                            term,
                                            count = recovered.len(),
                                            "Recovered incomplete ConfigNode procedures after Leader election"
                                        );
                                    }
                                    Ok(Err(e)) => {
                                        warn!(node_id, term, "Procedure recovery error: {e}");
                                    }
                                    _ => {}
                                }
                            }
                        }
                        // Periodic Raft log compaction: snapshot once uncompacted log grows past threshold.
                        if srv.raft.log_len() >= CONFIGNODE_RAFT_SNAPSHOT_LOG_THRESHOLD {
                            let raft_snap = Arc::clone(&srv.raft);
                            if let Ok(Ok(idx)) =
                                tokio::task::spawn_blocking(move || raft_snap.trigger_snapshot())
                                    .await
                            {
                                info!(node_id, snapshot_index = idx, "Compacted ConfigNode Raft log via snapshot");
                            }
                        }
                    } else if srv.raft.members().len() > 1
                        && srv.raft.leader_heartbeat_elapsed() > election_timeout
                    {
                        let raft = Arc::clone(&srv.raft);
                        let lease = base_election_timeout;
                        let won = tokio::task::spawn_blocking(move || {
                            raft.campaign_with_pre_vote(lease).unwrap_or(false)
                        })
                        .await
                        .unwrap_or(false);
                        // Re-randomize timeout after every election attempt to break split-vote ties.
                        election_timeout =
                            next_randomized_election_timeout(base_election_timeout, node_id);
                        if won {
                            srv.node_manager.refresh_all_running_heartbeats(now_epoch_ms());
                            info!(node_id, term = srv.raft.current_term(), "ConfigNode elected Raft Leader");
                            let raft2 = Arc::clone(&srv.raft);
                            let _ = tokio::task::spawn_blocking(move || raft2.replicate_all()).await;
                        } else {
                            debug!(node_id, term = srv.raft.current_term(), "ConfigNode election round did not win majority");
                        }
                    }
                }
            }
        }
    })
}
