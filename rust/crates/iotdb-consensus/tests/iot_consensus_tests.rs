use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, InMemoryIoTRouter, IoTConsensusNode,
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
fn iot_consensus_multi_leader_partition_catchup_gc_and_snapshot_add_peer() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::data_region(7);
    let peers: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryIoTRouter::new();

    let mut sms = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    for &id in &peers {
        let sm = Arc::new(KvSm::default());
        let node = Arc::new(
            IoTConsensusNode::open(
                id,
                gid,
                dir.path().join(format!("r{id}")),
                peers.clone(),
                Arc::clone(&sm) as Arc<dyn StateMachine>,
                Arc::clone(&router) as _,
            )
            .unwrap(),
        );
        router.register(Arc::clone(&node));
        sms.insert(id, sm);
        nodes.insert(id, node);
    }

    // 1. Multi-leader writes on replica 1 and replica 2 -> all 3 replicas converge!
    nodes[&1]
        .write(ConsensusRequest::new(b"devA.t1=10".to_vec()))
        .unwrap();
    nodes[&2]
        .write(ConsensusRequest::new(b"devB.t1=20".to_vec()))
        .unwrap();
    assert_eq!(sms[&1].snapshot_map(), sms[&2].snapshot_map());
    assert_eq!(sms[&1].snapshot_map(), sms[&3].snapshot_map());
    assert_eq!(nodes[&1].safely_deleted_search_index(), 1);

    // 2. Isolate replica 3 -> replica 1 writes 20 entries -> safe watermark stays at 1!
    router.isolate(3);
    for i in 0..20 {
        nodes[&1]
            .write(ConsensusRequest::new(format!("devA.p{i}={i}").into_bytes()))
            .unwrap();
    }
    assert_eq!(nodes[&1].safely_deleted_search_index(), 1);
    assert_eq!(sms[&1].snapshot_map(), sms[&2].snapshot_map());
    assert_ne!(sms[&1].snapshot_map(), sms[&3].snapshot_map());

    // 3. Heal replica 3 -> catch-up sync -> watermark advances to 21 -> purge_safe_logs cleans 21 entries!
    router.heal(3);
    nodes[&1].sync_all_peers().unwrap();
    assert_eq!(sms[&1].snapshot_map(), sms[&3].snapshot_map());
    assert_eq!(nodes[&1].safely_deleted_search_index(), 21);
    let purged = nodes[&1].purge_safe_logs().unwrap();
    assert_eq!(purged, 21);

    // 4. Add brand-new replica 4 -> receives snapshot + catches up identically!
    let sm4 = Arc::new(KvSm::default());
    let node4 = Arc::new(
        IoTConsensusNode::open(
            4,
            gid,
            dir.path().join("r4"),
            peers,
            Arc::clone(&sm4) as Arc<dyn StateMachine>,
            Arc::clone(&router) as _,
        )
        .unwrap(),
    );
    router.register(Arc::clone(&node4));
    nodes[&1].add_remote_peer(4).unwrap();
    assert_eq!(sm4.snapshot_map(), sms[&1].snapshot_map());
}
