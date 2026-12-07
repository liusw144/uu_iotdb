// Real TCP 3-node Raft cluster end-to-end integration test:
// - Leader election over live loopback TCP sockets (`TcpRaftServer` + `TcpRaftTransport`)
// - Replicated writes across all 3 nodes with `redb` persistence
// - Leader crash (shutdown TCP listener), failover election on remaining quorum, continued writes
// - Snapshot compaction + InstallSnapshot catch-up over real TCP when crashed node rejoins

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, RaftNode, RaftRole, StateMachine,
    TcpRaftServer, TcpRaftTransport,
};
use parking_lot::RwLock;
use tempfile::tempdir;
use tokio::net::TcpListener;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tcp_raft_3node_election_replication_failover_and_snapshot_catchup() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(1);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    // Bind 3 real TCP listeners.
    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = l1.local_addr().unwrap();
    let addr2 = l2.local_addr().unwrap();
    let addr3 = l3.local_addr().unwrap();

    let transport = Arc::new(TcpRaftTransport::new(Duration::from_secs(2)));
    transport.register_peer(1, addr1);
    transport.register_peer(2, addr2);
    transport.register_peer(3, addr3);

    let sm1 = Arc::new(KvSm::default());
    let sm2 = Arc::new(KvSm::default());
    let sm3 = Arc::new(KvSm::default());

    let n1 = Arc::new(
        RaftNode::open(
            1,
            gid,
            dir.path().join("n1"),
            members.clone(),
            Arc::clone(&sm1) as Arc<dyn StateMachine>,
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let n2 = Arc::new(
        RaftNode::open(
            2,
            gid,
            dir.path().join("n2"),
            members.clone(),
            Arc::clone(&sm2) as Arc<dyn StateMachine>,
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let n3 = Arc::new(
        RaftNode::open(
            3,
            gid,
            dir.path().join("n3"),
            members.clone(),
            Arc::clone(&sm3) as Arc<dyn StateMachine>,
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );

    let (tx1, rx1) = tokio::sync::watch::channel(false);
    let (tx2, rx2) = tokio::sync::watch::channel(false);
    let (tx3, rx3) = tokio::sync::watch::channel(false);

    let h1 = tokio::spawn(TcpRaftServer::serve(l1, Arc::clone(&n1), rx1));
    let h2 = tokio::spawn(TcpRaftServer::serve(l2, Arc::clone(&n2), rx2));
    let h3 = tokio::spawn(TcpRaftServer::serve(l3, Arc::clone(&n3), rx3));

    // 1. Elect node 1 over real TCP and replicate 15 commands.
    let n1_c = Arc::clone(&n1);
    let elected = tokio::task::spawn_blocking(move || n1_c.campaign().unwrap())
        .await
        .unwrap();
    assert!(elected);
    assert_eq!(n1.role(), RaftRole::Leader);

    let n1_w = Arc::clone(&n1);
    tokio::task::spawn_blocking(move || {
        for i in 0..15 {
            n1_w.propose(ConsensusRequest::new(format!("k{i}=v{i}").into_bytes()))
                .unwrap();
        }
        n1_w.replicate_all().unwrap();
    })
    .await
    .unwrap();

    assert_eq!(sm1.snapshot_map().len(), 15);
    assert_eq!(sm1.snapshot_map(), sm2.snapshot_map());
    assert_eq!(sm1.snapshot_map(), sm3.snapshot_map());

    // 2. Kill leader node 1 (stop its TCP listener) and elect node 2 over real TCP.
    let _ = tx1.send(true);
    let _ = h1.await;
    transport.unregister_peer(1);

    let n2_c = Arc::clone(&n2);
    let elected2 = tokio::task::spawn_blocking(move || n2_c.campaign().unwrap())
        .await
        .unwrap();
    assert!(elected2);
    assert_eq!(n2.role(), RaftRole::Leader);

    // Write 10 more commands while node 1 is offline, then compact log via snapshot on node 2.
    let n2_w = Arc::clone(&n2);
    tokio::task::spawn_blocking(move || {
        for i in 15..25 {
            n2_w.propose(ConsensusRequest::new(format!("k{i}=v{i}").into_bytes()))
                .unwrap();
        }
        n2_w.trigger_snapshot().unwrap();
        n2_w.replicate_all().unwrap();
    })
    .await
    .unwrap();

    assert_eq!(sm2.snapshot_map().len(), 25);
    assert_eq!(sm2.snapshot_map(), sm3.snapshot_map());
    assert_eq!(sm1.snapshot_map().len(), 15);

    // 3. Restart node 1's TCP listener and verify real TCP InstallSnapshot catch-up to all 25 keys!
    let l1_rejoin = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1_rejoin = l1_rejoin.local_addr().unwrap();
    transport.register_peer(1, addr1_rejoin);
    let (tx1b, rx1b) = tokio::sync::watch::channel(false);
    let h1b = tokio::spawn(TcpRaftServer::serve(l1_rejoin, Arc::clone(&n1), rx1b));

    let n2_hb = Arc::clone(&n2);
    tokio::task::spawn_blocking(move || {
        n2_hb.replicate_all().unwrap();
    })
    .await
    .unwrap();

    assert_eq!(sm1.snapshot_map(), sm2.snapshot_map());
    assert_eq!(sm1.snapshot_map().len(), 25);

    let _ = tx1b.send(true);
    let _ = tx2.send(true);
    let _ = tx3.send(true);
    let _ = h1b.await;
    let _ = h2.await;
    let _ = h3.await;
}
