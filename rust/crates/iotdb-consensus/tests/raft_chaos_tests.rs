use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, InMemoryRaftRouter, RaftNode, RaftRole,
    StateMachine,
};
use parking_lot::RwLock;
use tempfile::tempdir;

#[derive(Default)]
struct KvSm {
    map: RwLock<BTreeMap<String, String>>,
}

impl KvSm {
    fn snapshot_map(&self) -> BTreeMap<String, String> {
        self.map.read().clone()
    }
}

impl StateMachine for KvSm {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let s = String::from_utf8_lossy(req.as_bytes());
        if let Some((k, v)) = s.split_once('=') {
            self.map.write().insert(k.to_string(), v.to_string());
        }
        Ok(ConsensusResponse::ok(None))
    }

    fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let k = String::from_utf8_lossy(req.as_bytes());
        Ok(ConsensusResponse::ok(
            self.map
                .read()
                .get(k.as_ref())
                .map(|v| v.as_bytes().to_vec()),
        ))
    }

    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let json = serde_json::to_string(&*self.map.read())
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        fs::write(snapshot_dir.join("kv.json"), json)?;
        Ok(())
    }

    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let p = snapshot_dir.join("kv.json");
        if p.exists() {
            let raw = fs::read_to_string(&p)?;
            let loaded: BTreeMap<String, String> = serde_json::from_str(&raw).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
            })?;
            *self.map.write() = loaded;
        }
        Ok(())
    }
}

#[test]
fn raft_3node_election_kill_leader_snapshot_install_and_100_chaos_rounds() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryRaftRouter::new();

    let mut sms: BTreeMap<i32, Arc<KvSm>> = BTreeMap::new();
    let mut nodes: BTreeMap<i32, Arc<RaftNode>> = BTreeMap::new();
    for &id in &members {
        let sm = Arc::new(KvSm::default());
        let node = Arc::new(
            RaftNode::open(
                id,
                gid,
                dir.path().join(format!("n{id}")),
                members.clone(),
                Arc::clone(&sm) as Arc<dyn StateMachine>,
                Arc::clone(&router) as _,
            )
            .unwrap(),
        );
        router.register(Arc::clone(&node));
        sms.insert(id, sm);
        nodes.insert(id, node);
    }

    // 1. Elect node 1 as leader and replicate writes
    assert!(nodes[&1].campaign().unwrap());
    assert_eq!(nodes[&1].role(), RaftRole::Leader);
    for i in 0..5 {
        nodes[&1]
            .propose(ConsensusRequest::new(format!("k{i}=v{i}").into_bytes()))
            .unwrap();
    }
    // Replicate final commit index to followers
    nodes[&1].replicate_all().unwrap();
    assert_eq!(sms[&1].snapshot_map(), sms[&2].snapshot_map());
    assert_eq!(sms[&1].snapshot_map(), sms[&3].snapshot_map());

    // 2. Isolate follower 3, write 10 more entries, trigger snapshot truncating log, then heal 3 -> InstallSnapshot!
    router.isolate(3);
    for i in 5..15 {
        nodes[&1]
            .propose(ConsensusRequest::new(format!("k{i}=v{i}").into_bytes()))
            .unwrap();
    }
    let snap_idx = nodes[&1].trigger_snapshot().unwrap();
    assert!(snap_idx >= 15);
    router.heal(3);
    nodes[&1].replicate_all().unwrap();
    assert_eq!(sms[&1].snapshot_map(), sms[&3].snapshot_map());

    // 3. Kill leader 1 (isolate), elect node 2, continue writing, then heal node 1 -> converges!
    router.isolate(1);
    assert!(nodes[&2].campaign().unwrap());
    assert_eq!(nodes[&2].role(), RaftRole::Leader);
    nodes[&2]
        .propose(ConsensusRequest::new(b"after_failover=ok".to_vec()))
        .unwrap();
    router.heal(1);
    nodes[&2].replicate_all().unwrap();
    assert_eq!(nodes[&1].role(), RaftRole::Follower);
    assert_eq!(sms[&2].snapshot_map(), sms[&1].snapshot_map());
    assert_eq!(sms[&2].snapshot_map(), sms[&3].snapshot_map());

    // 4. Membership change: AddPeer(4) & RemovePeer(4)
    nodes[&2].add_peer(4).unwrap();
    assert!(nodes[&2].members().contains(&4));
    nodes[&2].remove_peer(4).unwrap();
    assert!(!nodes[&2].members().contains(&4));

    // 5. 100-round deterministic chaos fault injection (isolate/heal/step_down/campaign/snapshot)
    let mut seed: u64 = 0x5EED_CAFE_1234_5678;
    let mut leader_id = 2i32;
    for round in 0..100u64 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let action = (seed >> 32) % 5;
        match action {
            0 | 1 => {
                // Propose a key-value write on current leader
                let _ = nodes[&leader_id].propose(ConsensusRequest::new(
                    format!("chaos_{round}={round}").into_bytes(),
                ));
            }
            2 => {
                // Isolate a random follower, write, then heal
                let victim = ((seed >> 16) % 3) as i32 + 1;
                if victim != leader_id {
                    router.isolate(victim);
                    let _ = nodes[&leader_id].propose(ConsensusRequest::new(
                        format!("part_{round}={round}").into_bytes(),
                    ));
                    router.heal(victim);
                    nodes[&leader_id].replicate_all().unwrap();
                }
            }
            3 => {
                // Transfer leadership to another node
                let next_leader = (leader_id % 3) + 1;
                nodes[&leader_id].replicate_all().unwrap();
                nodes[&leader_id].step_down();
                if nodes[&next_leader].campaign().unwrap() {
                    leader_id = next_leader;
                }
            }
            _ => {
                // Trigger snapshot on leader
                let _ = nodes[&leader_id].trigger_snapshot();
            }
        }
    }

    // Heal everything, replicate, and assert ALL 3 state machines are 100% identical!
    for id in [1, 2, 3] {
        router.heal(id);
    }
    nodes[&leader_id].replicate_all().unwrap();
    let expected = sms[&leader_id].snapshot_map();
    assert!(expected.len() >= 25);
    assert_eq!(sms[&1].snapshot_map(), expected);
    assert_eq!(sms[&2].snapshot_map(), expected);
    assert_eq!(sms[&3].snapshot_map(), expected);
}
