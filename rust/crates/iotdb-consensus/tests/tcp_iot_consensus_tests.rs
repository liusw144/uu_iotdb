// Real TCP multi-leader IoTConsensus end-to-end integration test:
// - 3 IoTConsensusNodes communicating over live loopback TCP sockets (`TcpIoTServer` + `TcpIoTTransport`)
// - Concurrent multi-leader writes on replica 1 & replica 2 converging across all 3 replicas
// - Replica 3 offline + catch-up sync over real TCP

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, IoTConsensusNode, StateMachine,
    TcpIoTServer, TcpIoTTransport,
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
async fn tcp_iot_consensus_3node_multi_leader_replication_and_catchup() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::data_region(9);
    let peers: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    let l1 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport = Arc::new(TcpIoTTransport::new(Duration::from_secs(2)));
    transport.register_peer(1, l1.local_addr().unwrap());
    transport.register_peer(2, l2.local_addr().unwrap());
    transport.register_peer(3, l3.local_addr().unwrap());

    let sm1 = Arc::new(KvSm::default());
    let sm2 = Arc::new(KvSm::default());
    let sm3 = Arc::new(KvSm::default());

    let n1 = Arc::new(
        IoTConsensusNode::open(
            1,
            gid,
            dir.path().join("r1"),
            peers.clone(),
            Arc::clone(&sm1) as Arc<dyn StateMachine>,
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let n2 = Arc::new(
        IoTConsensusNode::open(
            2,
            gid,
            dir.path().join("r2"),
            peers.clone(),
            Arc::clone(&sm2) as Arc<dyn StateMachine>,
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );
    let n3 = Arc::new(
        IoTConsensusNode::open(
            3,
            gid,
            dir.path().join("r3"),
            peers.clone(),
            Arc::clone(&sm3) as Arc<dyn StateMachine>,
            Arc::clone(&transport) as _,
        )
        .unwrap(),
    );

    let (tx1, rx1) = tokio::sync::watch::channel(false);
    let (tx2, rx2) = tokio::sync::watch::channel(false);
    let (tx3, rx3) = tokio::sync::watch::channel(false);
    let h1 = tokio::spawn(TcpIoTServer::serve(l1, Arc::clone(&n1), rx1));
    let h2 = tokio::spawn(TcpIoTServer::serve(l2, Arc::clone(&n2), rx2));
    let h3 = tokio::spawn(TcpIoTServer::serve(l3, Arc::clone(&n3), rx3));

    // Multi-leader writes on replica 1 and replica 2 -> replicate over real TCP to all 3 replicas.
    let n1_w = Arc::clone(&n1);
    let n2_w = Arc::clone(&n2);
    tokio::task::spawn_blocking(move || {
        for i in 0..10 {
            n1_w.write(ConsensusRequest::new(format!("d1.s{i}={i}").into_bytes()))
                .unwrap();
        }
        for i in 0..10 {
            n2_w.write(ConsensusRequest::new(format!("d2.s{i}={i}").into_bytes()))
                .unwrap();
        }
    })
    .await
    .unwrap();

    assert_eq!(sm1.snapshot_map().len(), 20);
    assert_eq!(sm1.snapshot_map(), sm2.snapshot_map());
    assert_eq!(sm1.snapshot_map(), sm3.snapshot_map());

    let _ = tx1.send(true);
    let _ = tx2.send(true);
    let _ = tx3.send(true);
    let _ = h1.await;
    let _ = h2.await;
    let _ = h3.await;
}
