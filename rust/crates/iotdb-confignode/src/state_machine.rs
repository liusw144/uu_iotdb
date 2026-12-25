// Ported from:
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/consensus/statemachine/ConfigRegionStateMachine.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/persistence/node/NodeInfo.java

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{ConsensusRequest, ConsensusResponse, StateMachine};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

/// Cluster node liveness status (`NodeStatus.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeStatus {
    Running,
    Unknown,
    ReadOnly,
    Removing,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigNodeLocation {
    pub node_id: i32,
    pub internal_ip: String,
    pub internal_port: u16,
    pub consensus_port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataNodeLocation {
    pub node_id: i32,
    pub client_rpc_ip: String,
    pub client_rpc_port: u16,
    pub internal_ip: String,
    pub internal_port: u16,
    pub mpp_port: u16,
    pub data_consensus_port: u16,
    pub schema_consensus_port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataNodeInfo {
    pub location: DataNodeLocation,
    pub status: NodeStatus,
    pub cpu_cores: u32,
    pub max_memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigNodeInfo {
    pub location: ConfigNodeLocation,
    pub status: NodeStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AINodeLocation {
    pub node_id: i32,
    pub internal_ip: String,
    pub internal_port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AINodeInfo {
    pub location: AINodeLocation,
    pub status: NodeStatus,
    pub cpu_cores: u32,
    pub max_memory_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredModelInfo {
    pub model_id: String,
    pub model_type: String,
    pub category: String,
    pub uri: Option<String>,
    pub state: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PipeClusterRecord {
    pub name: String,
    pub status: String,
    pub creation_time_ms: i64,
    pub source_params: BTreeMap<String, String>,
    pub processor_params: BTreeMap<String, String>,
    pub sink_params: BTreeMap<String, String>,
}

/// Replicated commands applied to [`ConfigNodeStateMachine`] via Raft (`ConfigPhysicalPlan`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterCommand {
    RegisterConfigNode {
        location: ConfigNodeLocation,
    },
    RemoveConfigNode {
        node_id: i32,
    },
    RegisterDataNode {
        location: DataNodeLocation,
        cpu_cores: u32,
        max_memory_bytes: u64,
    },
    RemoveDataNode {
        node_id: i32,
    },
    RegisterAINode {
        location: AINodeLocation,
        cpu_cores: u32,
        max_memory_bytes: u64,
    },
    RestartAINode {
        location: AINodeLocation,
        cpu_cores: u32,
        max_memory_bytes: u64,
    },
    RemoveAINode {
        node_id: i32,
    },
    RegisterModel {
        model: RegisteredModelInfo,
    },
    DropModel {
        model_id: String,
    },
    CreatePipe {
        pipe: PipeClusterRecord,
    },
    StartPipe {
        name: String,
    },
    StopPipe {
        name: String,
    },
    DropPipe {
        name: String,
    },
    UpdateNodeStatus {
        node_id: i32,
        status: NodeStatus,
    },
    /// Generic key-value metadata mutation (used by PartitionManager & Cluster DDL).
    PutMeta {
        namespace: String,
        key: String,
        value: String,
    },
    DeleteMeta {
        namespace: String,
        key: String,
    },
}

/// Snapshotable cluster metadata state inside `ConfigRegion`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterState {
    pub cluster_name: String,
    pub next_node_id: i32,
    pub config_nodes: BTreeMap<i32, ConfigNodeInfo>,
    pub data_nodes: BTreeMap<i32, DataNodeInfo>,
    #[serde(default)]
    pub ai_nodes: BTreeMap<i32, AINodeInfo>,
    #[serde(default)]
    pub models: BTreeMap<String, RegisteredModelInfo>,
    #[serde(default)]
    pub pipes: BTreeMap<String, PipeClusterRecord>,
    /// Generic replicated namespaces (`databases`, `tables`, `regions`, `schema_partitions`, `data_partitions`).
    pub metadata: BTreeMap<String, BTreeMap<String, String>>,
}

/// Replicated `ConfigRegion` state machine backed by Raft.
pub struct ConfigNodeStateMachine {
    state: RwLock<ClusterState>,
}

impl Default for ConfigNodeStateMachine {
    fn default() -> Self {
        Self::new("defaultCluster")
    }
}

impl ConfigNodeStateMachine {
    pub fn new(cluster_name: impl Into<String>) -> Self {
        Self {
            state: RwLock::new(ClusterState {
                cluster_name: cluster_name.into(),
                next_node_id: 1,
                ..Default::default()
            }),
        }
    }

    pub fn snapshot_state(&self) -> ClusterState {
        self.state.read().clone()
    }

    pub fn list_config_nodes(&self) -> Vec<ConfigNodeInfo> {
        self.state.read().config_nodes.values().cloned().collect()
    }

    pub fn list_data_nodes(&self) -> Vec<DataNodeInfo> {
        self.state.read().data_nodes.values().cloned().collect()
    }

    pub fn running_data_nodes(&self) -> Vec<DataNodeInfo> {
        self.state
            .read()
            .data_nodes
            .values()
            .filter(|dn| dn.status == NodeStatus::Running)
            .cloned()
            .collect()
    }

    pub fn list_ai_nodes(&self) -> Vec<AINodeInfo> {
        self.state.read().ai_nodes.values().cloned().collect()
    }

    pub fn running_ai_nodes(&self) -> Vec<AINodeInfo> {
        self.state
            .read()
            .ai_nodes
            .values()
            .filter(|an| an.status == NodeStatus::Running)
            .cloned()
            .collect()
    }

    pub fn list_models(&self) -> Vec<RegisteredModelInfo> {
        self.state.read().models.values().cloned().collect()
    }

    pub fn list_pipes(&self) -> Vec<PipeClusterRecord> {
        self.state.read().pipes.values().cloned().collect()
    }

    pub fn get_meta(&self, namespace: &str, key: &str) -> Option<String> {
        self.state
            .read()
            .metadata
            .get(namespace)
            .and_then(|ns| ns.get(key))
            .cloned()
    }

    pub fn list_meta(&self, namespace: &str) -> BTreeMap<String, String> {
        self.state
            .read()
            .metadata
            .get(namespace)
            .cloned()
            .unwrap_or_default()
    }

    pub fn apply_command(&self, cmd: ClusterCommand) -> Result<ConsensusResponse> {
        let mut st = self.state.write();
        match cmd {
            ClusterCommand::RegisterConfigNode { mut location } => {
                if location.node_id <= 0 {
                    location.node_id = st.next_node_id;
                    st.next_node_id += 1;
                } else {
                    st.next_node_id = st.next_node_id.max(location.node_id + 1);
                }
                let id = location.node_id;
                st.config_nodes.insert(
                    id,
                    ConfigNodeInfo {
                        location,
                        status: NodeStatus::Running,
                    },
                );
                Ok(ConsensusResponse::ok(Some(id.to_be_bytes().to_vec())))
            }
            ClusterCommand::RemoveConfigNode { node_id } => {
                st.config_nodes.remove(&node_id);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::RegisterDataNode {
                mut location,
                cpu_cores,
                max_memory_bytes,
            } => {
                if location.node_id <= 0 {
                    location.node_id = st.next_node_id;
                    st.next_node_id += 1;
                } else {
                    st.next_node_id = st.next_node_id.max(location.node_id + 1);
                }
                let id = location.node_id;
                st.data_nodes.insert(
                    id,
                    DataNodeInfo {
                        location,
                        status: NodeStatus::Running,
                        cpu_cores,
                        max_memory_bytes,
                    },
                );
                Ok(ConsensusResponse::ok(Some(id.to_be_bytes().to_vec())))
            }
            ClusterCommand::RemoveDataNode { node_id } => {
                st.data_nodes.remove(&node_id);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::RegisterAINode {
                mut location,
                cpu_cores,
                max_memory_bytes,
            } => {
                // Idempotent re-registration if same internal endpoint is already registered.
                if let Some((existing_id, info)) = st.ai_nodes.iter_mut().find(|(_, a)| {
                    a.location.internal_ip == location.internal_ip
                        && a.location.internal_port == location.internal_port
                }) {
                    info.status = NodeStatus::Running;
                    info.cpu_cores = cpu_cores;
                    info.max_memory_bytes = max_memory_bytes;
                    let id = *existing_id;
                    return Ok(ConsensusResponse::ok(Some(id.to_be_bytes().to_vec())));
                }
                if location.node_id <= 0 {
                    location.node_id = st.next_node_id;
                    st.next_node_id += 1;
                } else {
                    st.next_node_id = st.next_node_id.max(location.node_id + 1);
                }
                let id = location.node_id;
                st.ai_nodes.insert(
                    id,
                    AINodeInfo {
                        location,
                        status: NodeStatus::Running,
                        cpu_cores,
                        max_memory_bytes,
                    },
                );
                Ok(ConsensusResponse::ok(Some(id.to_be_bytes().to_vec())))
            }
            ClusterCommand::RestartAINode {
                location,
                cpu_cores,
                max_memory_bytes,
            } => {
                let id = location.node_id;
                st.next_node_id = st.next_node_id.max(id + 1);
                st.ai_nodes.insert(
                    id,
                    AINodeInfo {
                        location,
                        status: NodeStatus::Running,
                        cpu_cores,
                        max_memory_bytes,
                    },
                );
                Ok(ConsensusResponse::ok(Some(id.to_be_bytes().to_vec())))
            }
            ClusterCommand::RemoveAINode { node_id } => {
                st.ai_nodes.remove(&node_id);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::RegisterModel { model } => {
                st.models.insert(model.model_id.to_ascii_lowercase(), model);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::DropModel { model_id } => {
                st.models.remove(&model_id.to_ascii_lowercase());
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::CreatePipe { pipe } => {
                st.pipes.insert(pipe.name.clone(), pipe);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::StartPipe { name } => {
                if let Some(p) = st.pipes.get_mut(&name) {
                    p.status = "RUNNING".to_string();
                }
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::StopPipe { name } => {
                if let Some(p) = st.pipes.get_mut(&name) {
                    p.status = "STOPPED".to_string();
                }
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::DropPipe { name } => {
                st.pipes.remove(&name);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::UpdateNodeStatus { node_id, status } => {
                if let Some(cn) = st.config_nodes.get_mut(&node_id) {
                    cn.status = status;
                }
                if let Some(dn) = st.data_nodes.get_mut(&node_id) {
                    dn.status = status;
                }
                if let Some(an) = st.ai_nodes.get_mut(&node_id) {
                    an.status = status;
                }
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::PutMeta {
                namespace,
                key,
                value,
            } => {
                st.metadata.entry(namespace).or_default().insert(key, value);
                Ok(ConsensusResponse::ok(None))
            }
            ClusterCommand::DeleteMeta { namespace, key } => {
                if let Some(ns) = st.metadata.get_mut(&namespace) {
                    ns.remove(&key);
                }
                Ok(ConsensusResponse::ok(None))
            }
        }
    }
}

impl StateMachine for ConfigNodeStateMachine {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let cmd: ClusterCommand = serde_json::from_slice(req.as_bytes()).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid ClusterCommand JSON: {e}"),
            )
        })?;
        self.apply_command(cmd)
    }

    fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let key = String::from_utf8_lossy(req.as_bytes());
        if key == "cluster_state" {
            let bytes = serde_json::to_vec(&*self.state.read()).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
            })?;
            return Ok(ConsensusResponse::ok(Some(bytes)));
        }
        Ok(ConsensusResponse::ok(None))
    }

    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let json = serde_json::to_string_pretty(&*self.state.read())
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        fs::write(snapshot_dir.join("cluster_state.json"), json)?;
        Ok(())
    }

    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let p = snapshot_dir.join("cluster_state.json");
        if p.exists() {
            let raw = fs::read_to_string(&p)?;
            let loaded: ClusterState = serde_json::from_str(&raw).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
            })?;
            *self.state.write() = loaded;
        }
        Ok(())
    }
}

/// Encode a [`ClusterCommand`] into a [`ConsensusRequest`].
pub fn encode_command(cmd: &ClusterCommand) -> Result<ConsensusRequest> {
    let bytes = serde_json::to_vec(cmd)
        .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
    Ok(ConsensusRequest::new(bytes))
}
