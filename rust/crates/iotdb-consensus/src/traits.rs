// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/IConsensus.java
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/IStateMachine.java

use std::path::Path;
use std::sync::Arc;

use iotdb_common::Result;

use crate::types::{ConsensusGroupId, ConsensusRequest, ConsensusResponse, Peer};

/// Replicated state machine interface (`IStateMachine.java`).
pub trait StateMachine: Send + Sync {
    fn start(&self) -> Result<()> {
        Ok(())
    }

    fn stop(&self) -> Result<()> {
        Ok(())
    }

    /// Apply a replicated write command.
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse>;

    /// Execute a local read query.
    fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse>;

    /// Persist a point-in-time snapshot into `snapshot_dir`.
    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()>;

    /// Replace in-memory state from `snapshot_dir`.
    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()>;
}

/// Factory creating a [`StateMachine`] for a newly created or recovered consensus group.
pub type StateMachineRegistry =
    Arc<dyn Fn(ConsensusGroupId) -> Arc<dyn StateMachine> + Send + Sync>;

/// Unified consensus protocol abstraction (`IConsensus.java`).
pub trait Consensus: Send + Sync {
    fn start(&self) -> Result<()>;
    fn stop(&self) -> Result<()>;

    fn write(&self, group_id: ConsensusGroupId, req: ConsensusRequest)
        -> Result<ConsensusResponse>;
    fn read(&self, group_id: ConsensusGroupId, req: ConsensusRequest) -> Result<ConsensusResponse>;

    fn create_local_peer(&self, group_id: ConsensusGroupId, peers: Vec<Peer>) -> Result<()>;
    fn delete_local_peer(&self, group_id: ConsensusGroupId) -> Result<()>;

    fn add_remote_peer(&self, group_id: ConsensusGroupId, peer: Peer) -> Result<()>;
    fn remove_remote_peer(&self, group_id: ConsensusGroupId, peer: Peer) -> Result<()>;
    fn transfer_leader(&self, group_id: ConsensusGroupId, new_leader: Peer) -> Result<()>;
    fn trigger_snapshot(&self, group_id: ConsensusGroupId, force: bool) -> Result<()>;

    fn is_leader(&self, group_id: ConsensusGroupId) -> bool;
    fn get_all_consensus_group_ids(&self) -> Vec<ConsensusGroupId>;
}
