// Integration tests for Batch 4 production hardening:
// 1. DiskWatermarkMonitor hysteresis auto read-only protection & recovery
// 2. TCP connection admission control (max_connections) & idle_timeout eviction
// 3. Multi-node real TCP cluster (ConfigNode + 3 live DataNode TCP REST/RPC servers + PartitionManager routing)

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::TSStatusCode;
use iotdb_confignode::{
    ConfigNodeStateMachine, DataNodeLocation, DataNodeSyncHook, NodeManager, PartitionManager,
};
use iotdb_consensus::{ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine};
use iotdb_datanode::{
    route_data_write, ClientRpcServer, ClusterCacheBroadcaster, ClusterPartitionCache,
    DiskSpaceProbe, DiskWatermarkMonitor, RestServer, StorageEngine,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

struct MockDiskProbe(Arc<AtomicU64>);

impl DiskSpaceProbe for MockDiskProbe {
    fn free_bytes(&self, _path: &Path) -> Option<u64> {
        Some(self.0.load(Ordering::SeqCst))
    }
}

#[test]
fn disk_watermark_auto_read_only_with_hysteresis_recovery() {
    let dir = tempfile::tempdir().unwrap();
    let storage = StorageEngine::new(dir.path());
    let free = Arc::new(AtomicU64::new(1000 * 1024 * 1024)); // 1000 MiB
    let min_free = 500 * 1024 * 1024; // 500 MiB (recovery = 550 MiB)
    let monitor = DiskWatermarkMonitor::with_probe(
        dir.path(),
        min_free,
        Arc::new(MockDiskProbe(Arc::clone(&free))),
    );

    // Above threshold -> writable.
    monitor.check_once(&storage);
    assert!(!storage.is_read_only());
    assert!(storage.check_writable().is_ok());

    // Drop below 500 MiB -> engages SystemReadOnly (600).
    free.store(400 * 1024 * 1024, Ordering::SeqCst);
    monitor.check_once(&storage);
    assert!(storage.is_read_only());
    let err = storage.check_writable().unwrap_err();
    assert_eq!(err.status_code(), TSStatusCode::SystemReadOnly);

    // Rise to 520 MiB (between 500 and 550 MiB hysteresis band) -> stays read-only.
    free.store(520 * 1024 * 1024, Ordering::SeqCst);
    monitor.check_once(&storage);
    assert!(storage.is_read_only());

    // Rise to 600 MiB (>= 550 MiB) -> auto-recovers to writable.
    free.store(600 * 1024 * 1024, Ordering::SeqCst);
    monitor.check_once(&storage);
    assert!(!storage.is_read_only());
    assert_eq!(monitor.last_free_bytes(), 600 * 1024 * 1024);
}

#[tokio::test]
async fn tcp_connection_admission_limit_and_idle_timeout_eviction() {
    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(
        ClientRpcServer::open_with_limits(
            dir.path(),
            64 * 1024 * 1024,
            2, // max 2 concurrent TCP connections
            Duration::from_millis(180),
            0,
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let srv_handle = tokio::spawn({
        let s = Arc::clone(&server);
        async move {
            let _ = s.serve(listener, rx).await;
        }
    });

    // Open 2 idle connections.
    let _c1 = TcpStream::connect(addr).await.unwrap();
    let _c2 = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(server.active_connections.load(Ordering::Relaxed), 2);

    // 3rd connection is rejected immediately by semaphore admission guard.
    let mut c3 = TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 8];
    let n = tokio::time::timeout(Duration::from_millis(100), c3.read(&mut buf))
        .await
        .expect("3rd connection should be closed promptly")
        .unwrap_or(0);
    assert_eq!(n, 0);

    // After idle_timeout (180ms), the 2 idle connections are automatically closed and evicted.
    tokio::time::sleep(Duration::from_millis(280)).await;
    assert_eq!(server.active_connections.load(Ordering::Relaxed), 0);

    let _ = tx.send(true);
    let _ = srv_handle.await;
}

async fn rest_post(addr: std::net::SocketAddr, path: &str, json_body: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    // Basic Auth: base64("root:root") = "cm9vdDpyb290"
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDpyb290\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{json_body}",
        json_body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    String::from_utf8_lossy(&resp).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_node_real_tcp_cluster_partition_routing_and_cache_sync() {
    let dir = tempfile::tempdir().unwrap();

    // 1. Start ConfigNode Raft + NodeManager + PartitionManager.
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(ConfigNodeStateMachine::new("prodTcpCluster"));
    let raft = Arc::new(
        RaftNode::open(
            1,
            gid,
            dir.path().join("cn1"),
            members,
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            router,
        )
        .unwrap(),
    );
    assert!(raft.campaign().unwrap());
    let nm = NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 10_000);
    let pm = PartitionManager::new(Arc::clone(&raft), Arc::clone(&sm), 1000, 604_800_000);
    let broadcaster = ClusterCacheBroadcaster::new();

    // 2. Start 3 real TCP DataNodes (each with live RestServer + PartitionCache).
    let (tx, rx) = tokio::sync::watch::channel(false);
    let mut node_addrs: HashMap<i32, std::net::SocketAddr> = HashMap::new();
    let mut node_caches: HashMap<i32, Arc<ClusterPartitionCache>> = HashMap::new();
    let mut handles = Vec::new();

    for id in 1..=3 {
        let srv = Arc::new(ClientRpcServer::open(dir.path().join(format!("dn{id}"))).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let rest = Arc::new(RestServer::new(Arc::clone(&srv)));
        let node_rx = rx.clone();
        handles.push(tokio::spawn(async move {
            let _ = rest.serve(listener, node_rx).await;
        }));

        nm.register_data_node(
            DataNodeLocation {
                node_id: id,
                client_rpc_ip: "127.0.0.1".into(),
                client_rpc_port: addr.port(),
                internal_ip: "127.0.0.1".into(),
                internal_port: 10730 + id as u16,
                mpp_port: 10740 + id as u16,
                data_consensus_port: 10760 + id as u16,
                schema_consensus_port: 10750 + id as u16,
            },
            16,
            16 * 1024 * 1024 * 1024,
            1_000,
        )
        .unwrap();
        let cache = Arc::new(ClusterPartitionCache::new());
        broadcaster.register_datanode(id, Arc::clone(&cache));
        node_addrs.insert(id, addr);
        node_caches.insert(id, cache);
    }

    // 3. Route writes for 6 devices via PartitionManager & execute over real TCP to owning DataNode.
    let mut written_nodes = BTreeSet::new();
    for dev_idx in 0..6 {
        let dev = format!("root.cluster_db.d{dev_idx}");
        let replica_set =
            route_data_write("root.cluster_db", &dev, 1_000, 1, &node_caches[&1], &pm).unwrap();
        let owner_id = replica_set.data_node_ids[0];
        written_nodes.insert(owner_id);
        let addr = node_addrs[&owner_id];

        let sql = format!("INSERT INTO {dev}(timestamp, s1) VALUES (1000, {dev_idx})");
        let resp = rest_post(addr, "/rest/v2/nonQuery", &format!("{{\"sql\":\"{sql}\"}}")).await;
        assert!(resp.starts_with("HTTP/1.1 200 OK"), "{resp}");
        assert!(resp.contains("\"code\":200"), "{resp}");

        let q = rest_post(
            addr,
            "/rest/v2/query",
            &format!("{{\"sql\":\"SELECT s1 FROM {dev}\"}}"),
        )
        .await;
        assert!(q.starts_with("HTTP/1.1 200 OK"), "{q}");
        assert!(q.contains(&dev_idx.to_string()), "{q}");
    }
    assert!(
        !written_nodes.is_empty(),
        "writes should be routed to registered TCP DataNodes"
    );

    // 4. Verify ClusterCacheBroadcaster syncs & invalidates table schemas across all 3 nodes.
    broadcaster
        .sync_table_create("cluster_db", "sensors", "{\"cols\":[\"s1\"]}")
        .unwrap();
    for id in 1..=3 {
        assert_eq!(
            node_caches[&id]
                .get_table_schema("cluster_db", "sensors")
                .as_deref(),
            Some("{\"cols\":[\"s1\"]}")
        );
    }
    broadcaster
        .invalidate_table("cluster_db", "sensors")
        .unwrap();
    for id in 1..=3 {
        assert!(node_caches[&id]
            .get_table_schema("cluster_db", "sensors")
            .is_none());
    }

    let _ = tx.send(true);
    for h in handles {
        let _ = h.await;
    }
}
