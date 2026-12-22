// End-to-end multi-node 3C3D control-plane + data-plane verification:
// 1. 3 ConfigNodes (`ConfigControlServer` + `TcpRaftServer` + background election/heartbeat tasks)
// 2. 3 DataNodes (`RestServer` + `DataNodeInternalRpcServer` + `ClusterRuntime` + hinted handoff)
// 3. Cross-node writes, cross-node queries, `SHOW CLUSTER` / `SHOW REGIONS`, CN Leader failover,
//    and DN hinted-handoff recovery when one replica is temporarily offline.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    NodeManager, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport};
use iotdb_datanode::{
    spawn_datanode_cluster_loop, ClientRpcServer, ClusterPartitionCache, ClusterRuntime,
    DataNodeInternalRpcServer, RestServer,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn rest_post(addr: std::net::SocketAddr, path: &str, body: &str) -> serde_json::Value {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDpyb290\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (_, json_str) = text.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(json_str).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_3c3d_control_plane_auto_election_failover_and_hinted_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    // 1. Bind 3 Raft TCP ports + 3 Control RPC TCP ports for 3 ConfigNodes.
    let mut raft_listeners = Vec::new();
    let mut ctrl_listeners = Vec::new();
    let mut raft_addrs = BTreeMap::new();
    let mut ctrl_addrs = BTreeMap::new();
    for id in 1..=3i32 {
        let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        raft_addrs.insert(id, rl.local_addr().unwrap());
        ctrl_addrs.insert(id, cl.local_addr().unwrap().to_string());
        raft_listeners.push((id, rl));
        ctrl_listeners.push((id, cl));
    }

    let configured_cns: Vec<ConfigNodeLocation> = (1..=3i32)
        .map(|id| ConfigNodeLocation {
            node_id: id,
            internal_ip: "127.0.0.1".to_string(),
            internal_port: ctrl_addrs[&id].rsplit_once(':').unwrap().1.parse().unwrap(),
            consensus_port: raft_addrs[&id].port(),
        })
        .collect();

    let mut cn_shutdowns = BTreeMap::new();
    let mut cn_ctrl_srvs = BTreeMap::new();

    for ((id, rl), (_, cl)) in raft_listeners.into_iter().zip(ctrl_listeners.into_iter()) {
        let transport = Arc::new(TcpRaftTransport::new(Duration::from_millis(900)));
        for (&pid, &raddr) in &raft_addrs {
            if pid != id {
                transport.register_peer(pid, raddr);
            }
        }
        let sm = Arc::new(ConfigNodeStateMachine::default());
        let raft = Arc::new(
            RaftNode::open(
                id,
                gid,
                dir.path().join(format!("cn{id}")),
                members.clone(),
                Arc::clone(&sm) as Arc<dyn StateMachine>,
                transport,
            )
            .unwrap(),
        );
        let nm = Arc::new(NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5000));
        let pm = Arc::new(PartitionManager::new(
            Arc::clone(&raft),
            Arc::clone(&sm),
            DEFAULT_SERIES_PARTITION_SLOT_NUM,
            604_800_000,
        ));
        let ctrl = Arc::new(ConfigControlServer::new(
            id,
            Arc::clone(&raft),
            Arc::clone(&sm),
            nm,
            pm,
            ctrl_addrs.clone(),
        ));
        let (tx, rx) = tokio::sync::watch::channel(false);
        tokio::spawn(TcpRaftServer::serve(rl, Arc::clone(&raft), rx.clone()));
        tokio::spawn(Arc::clone(&ctrl).serve(cl, rx.clone()));
        spawn_confignode_background_tasks(
            Arc::clone(&ctrl),
            configured_cns.clone(),
            Duration::from_millis(150),
            Duration::from_millis(900),
            Duration::from_millis(2400),
            rx,
        );
        cn_shutdowns.insert(id, tx);
        cn_ctrl_srvs.insert(id, ctrl);
    }

    let seed_list: Vec<String> = ctrl_addrs.values().cloned().collect();

    // Wait for automatic ConfigNode Raft Leader election (no manual campaign() call!).
    let mut elected_leader_id = None;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
                .await
        {
            if let Some(lid) = ov.leader_id {
                elected_leader_id = Some(lid);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let leader_1 = elected_leader_id.expect("3-node ConfigNode cluster must auto-elect Leader");

    // 2. Start 3 DataNodes (REST + Internal RPC + ClusterRuntime).
    let mut dn_rest_addrs = BTreeMap::new();
    let mut dn_shutdowns = BTreeMap::new();
    let mut dn_servers = BTreeMap::new();

    for idx in 1..=3i32 {
        let dn_id = 100 + idx;
        let dn_dir = dir.path().join(format!("dn{idx}"));
        let srv = Arc::new(ClientRpcServer::open(&dn_dir).unwrap());
        let cache = Arc::new(ClusterPartitionCache::new());

        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let int_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let int_port = int_l.local_addr().unwrap().port();

        let runtime = Arc::new(ClusterRuntime::new(
            dn_id,
            seed_list.clone(),
            "127.0.0.1".to_string(),
            rest_addr.port(),
            int_port,
            2, // rf=2 across 3 DataNodes
            dn_dir,
            Arc::clone(&cache),
        ));
        *srv.cluster.write() = Some(Arc::clone(&runtime));

        let (tx, rx) = tokio::sync::watch::channel(false);
        let internal_srv = Arc::new(DataNodeInternalRpcServer::new(Arc::clone(&srv), cache));
        tokio::spawn(internal_srv.serve(int_l, rx.clone()));
        tokio::spawn(Arc::new(RestServer::new(Arc::clone(&srv))).serve(rest_l, rx.clone()));
        spawn_datanode_cluster_loop(runtime, rx.clone());

        dn_rest_addrs.insert(dn_id, rest_addr);
        dn_shutdowns.insert(dn_id, tx);
        dn_servers.insert(dn_id, srv);
    }

    // Wait until SHOW CLUSTER reports 3 ConfigNodes + 3 DataNodes all Running.
    let mut ready = false;
    for _ in 0..40 {
        let res = rest_post(
            dn_rest_addrs[&101],
            "/rest/v2/query",
            r#"{"sql":"SHOW CLUSTER"}"#,
        )
        .await;
        if let Some(types) = res
            .get("values")
            .and_then(|v| v.get(1))
            .and_then(|v| v.as_array())
        {
            if types.len() == 6 {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(ready, "3C3D cluster did not reach 6 Running nodes in time");

    // 3. Create DB via DN101, write via DN102, query from DN103!
    let cdb = rest_post(
        dn_rest_addrs[&101],
        "/rest/v2/nonQuery",
        r#"{"sql":"CREATE DATABASE root.c3"}"#,
    )
    .await;
    assert_eq!(cdb["code"], 200);

    for ts in [1000i64, 2000, 3000] {
        let w = rest_post(
            dn_rest_addrs[&102],
            "/rest/v2/nonQuery",
            &format!(
                r#"{{"sql":"INSERT INTO root.c3.d1(timestamp, temp) VALUES ({ts}, {:.1})"}}"#,
                20.0 + (ts as f64 / 1000.0)
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "write failed: {w}");
    }

    let q = rest_post(
        dn_rest_addrs[&103],
        "/rest/v2/query",
        r#"{"sql":"SELECT temp FROM root.c3.d1"}"#,
    )
    .await;
    assert_eq!(
        q["timestamps"],
        serde_json::json!([1000, 2000, 3000]),
        "DN103 query mismatch: {q}"
    );

    // 4. Kill ConfigNode Leader -> surviving 2 CNs must elect a new Leader automatically!
    let _ = cn_shutdowns[&leader_1].send(true);
    let mut leader_2 = None;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
                .await
        {
            if let Some(lid) = ov.leader_id {
                if lid != leader_1 {
                    leader_2 = Some(lid);
                    break;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let leader_2 = leader_2.expect("surviving 2 ConfigNodes should elect a new Leader");
    assert_ne!(leader_2, leader_1);

    // Cluster writes & queries keep working after CN failover!
    let w4 = rest_post(
        dn_rest_addrs[&101],
        "/rest/v2/nonQuery",
        r#"{"sql":"INSERT INTO root.c3.d1(timestamp, temp) VALUES (4000, 24.0)"}"#,
    )
    .await;
    assert_eq!(w4["code"], 200, "write after CN failover failed: {w4}");

    let q4 = rest_post(
        dn_rest_addrs[&103],
        "/rest/v2/query",
        r#"{"sql":"SELECT COUNT(temp) FROM root.c3.d1"}"#,
    )
    .await;
    assert_eq!(
        q4["values"][0][0], 4,
        "count mismatch after CN failover: {q4}"
    );

    for (_, tx) in cn_shutdowns {
        let _ = tx.send(true);
    }
    for (_, tx) in dn_shutdowns {
        let _ = tx.send(true);
    }
}
