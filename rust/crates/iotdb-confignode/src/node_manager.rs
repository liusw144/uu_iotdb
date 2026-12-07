// Ported from:
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/manager/node/NodeManager.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/manager/load/cache/node/NodeHeartbeatCache.java

use std::collections::HashMap;
use std::sync::Arc;

use iotdb_common::Result;
use iotdb_consensus::RaftNode;
use parking_lot::RwLock;

use crate::state_machine::{
    encode_command, ClusterCommand, ConfigNodeInfo, ConfigNodeLocation, ConfigNodeStateMachine,
    DataNodeInfo, DataNodeLocation, NodeStatus,
};

/// Manages ConfigNode/DataNode registration and heartbeat liveness detection (`NodeManager.java`).
pub struct NodeManager {
    raft: Arc<RaftNode>,
    sm: Arc<ConfigNodeStateMachine>,
    /// `node_id -> last heartbeat epoch ms`
    heartbeats: RwLock<HashMap<i32, i64>>,
    heartbeat_timeout_ms: i64,
}

impl NodeManager {
    pub fn new(
        raft: Arc<RaftNode>,
        sm: Arc<ConfigNodeStateMachine>,
        heartbeat_timeout_ms: i64,
    ) -> Self {
        Self {
            raft,
            sm,
            heartbeats: RwLock::new(HashMap::new()),
            heartbeat_timeout_ms,
        }
    }

    pub fn register_config_node(&self, loc: ConfigNodeLocation, now_ms: i64) -> Result<()> {
        let id = loc.node_id;
        let req = encode_command(&ClusterCommand::RegisterConfigNode { location: loc })?;
        self.raft.propose(req)?;
        self.heartbeats.write().insert(id, now_ms);
        Ok(())
    }

    pub fn register_data_node(
        &self,
        loc: DataNodeLocation,
        cpu_cores: u32,
        max_memory_bytes: u64,
        now_ms: i64,
    ) -> Result<()> {
        let id = loc.node_id;
        let req = encode_command(&ClusterCommand::RegisterDataNode {
            location: loc,
            cpu_cores,
            max_memory_bytes,
        })?;
        self.raft.propose(req)?;
        self.heartbeats.write().insert(id, now_ms);
        Ok(())
    }

    pub fn record_heartbeat(&self, node_id: i32, now_ms: i64) -> Result<()> {
        self.heartbeats.write().insert(node_id, now_ms);
        // If the node was previously Unknown, restore it to Running.
        let was_unknown = self
            .sm
            .list_data_nodes()
            .into_iter()
            .any(|d| d.location.node_id == node_id && d.status == NodeStatus::Unknown);
        if was_unknown {
            let req = encode_command(&ClusterCommand::UpdateNodeStatus {
                node_id,
                status: NodeStatus::Running,
            })?;
            self.raft.propose(req)?;
        }
        Ok(())
    }

    /// Scan heartbeats and transition any timed-out Running nodes to `NodeStatus::Unknown`.
    pub fn check_liveness(&self, now_ms: i64) -> Result<Vec<i32>> {
        let hb_snap = self.heartbeats.read().clone();
        let mut newly_unknown = Vec::new();
        for dn in self.sm.list_data_nodes() {
            let id = dn.location.node_id;
            if dn.status == NodeStatus::Running {
                let last = hb_snap.get(&id).copied().unwrap_or(0);
                if now_ms.saturating_sub(last) > self.heartbeat_timeout_ms {
                    let req = encode_command(&ClusterCommand::UpdateNodeStatus {
                        node_id: id,
                        status: NodeStatus::Unknown,
                    })?;
                    self.raft.propose(req)?;
                    newly_unknown.push(id);
                }
            }
        }
        Ok(newly_unknown)
    }

    pub fn list_config_nodes(&self) -> Vec<ConfigNodeInfo> {
        self.sm.list_config_nodes()
    }

    pub fn list_data_nodes(&self) -> Vec<DataNodeInfo> {
        self.sm.list_data_nodes()
    }
}
