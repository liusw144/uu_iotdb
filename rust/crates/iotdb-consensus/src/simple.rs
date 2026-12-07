// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/simple/SimpleConsensus.java
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/simple/SimpleConsensusServerImpl.java

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::{Mutex, RwLock};

use crate::traits::{Consensus, StateMachine, StateMachineRegistry};
use crate::types::{ConsensusGroupId, ConsensusRequest, ConsensusResponse, Peer};

struct SimpleGroup {
    state_machine: Arc<dyn StateMachine>,
    write_lock: Mutex<()>,
    storage_dir: PathBuf,
}

/// Single-replica consensus implementation (`SimpleConsensus.java`) for standalone deployments.
pub struct SimpleConsensus {
    storage_dir: PathBuf,
    registry: StateMachineRegistry,
    groups: RwLock<HashMap<ConsensusGroupId, Arc<SimpleGroup>>>,
}

impl SimpleConsensus {
    pub fn new(storage_dir: impl AsRef<Path>, registry: StateMachineRegistry) -> Self {
        Self {
            storage_dir: storage_dir.as_ref().to_path_buf(),
            registry,
            groups: RwLock::new(HashMap::new()),
        }
    }

    fn meta_file(&self) -> PathBuf {
        self.storage_dir.join("simple_groups.json")
    }

    fn persist_groups_locked(
        &self,
        groups: &HashMap<ConsensusGroupId, Arc<SimpleGroup>>,
    ) -> Result<()> {
        fs::create_dir_all(&self.storage_dir)?;
        let ids: Vec<ConsensusGroupId> = groups.keys().copied().collect();
        let json = serde_json::to_string_pretty(&ids)
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        fs::write(self.meta_file(), json)?;
        Ok(())
    }

    fn get_group(&self, group_id: ConsensusGroupId) -> Result<Arc<SimpleGroup>> {
        self.groups.read().get(&group_id).cloned().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::ConsensusGroupNotExist,
                format!("consensus group {group_id} does not exist"),
            )
        })
    }
}

impl Consensus for SimpleConsensus {
    fn start(&self) -> Result<()> {
        fs::create_dir_all(&self.storage_dir)?;
        let meta = self.meta_file();
        if meta.exists() {
            let raw = fs::read_to_string(&meta)?;
            let ids: Vec<ConsensusGroupId> = serde_json::from_str(&raw).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
            })?;
            let mut guard = self.groups.write();
            for gid in ids {
                let gdir = self.storage_dir.join(gid.dir_name());
                let sm = (self.registry)(gid);
                sm.start()?;
                let snap_dir = gdir.join("snapshot");
                if snap_dir.exists() {
                    sm.load_snapshot(&snap_dir)?;
                }
                guard.insert(
                    gid,
                    Arc::new(SimpleGroup {
                        state_machine: sm,
                        write_lock: Mutex::new(()),
                        storage_dir: gdir,
                    }),
                );
            }
        }
        Ok(())
    }

    fn stop(&self) -> Result<()> {
        let groups: Vec<Arc<SimpleGroup>> = self.groups.read().values().cloned().collect();
        for g in groups {
            g.state_machine.stop()?;
        }
        Ok(())
    }

    fn write(
        &self,
        group_id: ConsensusGroupId,
        req: ConsensusRequest,
    ) -> Result<ConsensusResponse> {
        let group = self.get_group(group_id)?;
        let _guard = group.write_lock.lock();
        group.state_machine.write(&req)
    }

    fn read(&self, group_id: ConsensusGroupId, req: ConsensusRequest) -> Result<ConsensusResponse> {
        let group = self.get_group(group_id)?;
        group.state_machine.read(&req)
    }

    fn create_local_peer(&self, group_id: ConsensusGroupId, peers: Vec<Peer>) -> Result<()> {
        if peers.len() > 1 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "SimpleConsensus only supports single-replica groups",
            ));
        }
        let mut guard = self.groups.write();
        if guard.contains_key(&group_id) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("consensus group {group_id} already exists"),
            ));
        }
        let gdir = self.storage_dir.join(group_id.dir_name());
        fs::create_dir_all(&gdir)?;
        let sm = (self.registry)(group_id);
        sm.start()?;
        guard.insert(
            group_id,
            Arc::new(SimpleGroup {
                state_machine: sm,
                write_lock: Mutex::new(()),
                storage_dir: gdir,
            }),
        );
        self.persist_groups_locked(&guard)?;
        Ok(())
    }

    fn delete_local_peer(&self, group_id: ConsensusGroupId) -> Result<()> {
        let mut guard = self.groups.write();
        let Some(group) = guard.remove(&group_id) else {
            return Err(IoTDBError::status(
                TSStatusCode::ConsensusGroupNotExist,
                format!("consensus group {group_id} does not exist"),
            ));
        };
        group.state_machine.stop()?;
        if group.storage_dir.exists() {
            let _ = fs::remove_dir_all(&group.storage_dir);
        }
        self.persist_groups_locked(&guard)?;
        Ok(())
    }

    fn add_remote_peer(&self, _group_id: ConsensusGroupId, _peer: Peer) -> Result<()> {
        Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "SimpleConsensus does not support adding remote peers",
        ))
    }

    fn remove_remote_peer(&self, _group_id: ConsensusGroupId, _peer: Peer) -> Result<()> {
        Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "SimpleConsensus does not support removing remote peers",
        ))
    }

    fn transfer_leader(&self, _group_id: ConsensusGroupId, _new_leader: Peer) -> Result<()> {
        Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "SimpleConsensus does not support leader transfer",
        ))
    }

    fn trigger_snapshot(&self, group_id: ConsensusGroupId, _force: bool) -> Result<()> {
        let group = self.get_group(group_id)?;
        let _guard = group.write_lock.lock();
        let snap_dir = group.storage_dir.join("snapshot");
        fs::create_dir_all(&snap_dir)?;
        group.state_machine.take_snapshot(&snap_dir)
    }

    fn is_leader(&self, group_id: ConsensusGroupId) -> bool {
        self.groups.read().contains_key(&group_id)
    }

    fn get_all_consensus_group_ids(&self) -> Vec<ConsensusGroupId> {
        self.groups.read().keys().copied().collect()
    }
}
