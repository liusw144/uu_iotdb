// M2.1 Acceptance Test: Durable DataRegion IoTConsensus multi-replica replication & crash-recovery catch-up.
//
// Proves:
// 1. 3C3D cluster with real `MultiGroupTcpIoTServer` (`--data-consensus-port`) and persistent
//    `data_dir/consensus/{data_region,schema_region}/<id>/iot_wal.redb`.
// 2. While DN103 is offline, 500 Tree rows + 20 Table rows are written through DN101.
// 3. DN101 (the original coordinator) is COMPLETELY shut down and restarted from its `data_dir`
//    (destroying all in-memory state), AND DN102 is also shut down so DN103 can ONLY recover
//    from DN101's persisted `iot_wal.redb`.
// 4. DN103 is brought back up on fresh ephemeral ports; restarted DN101 automatically discovers
//    DN103's new `data_consensus_port` via ConfigNode overview and replays all 500 Tree rows +
//    20 Table rows to DN103 with 0 data loss.
// 5. Multi-group dynamic DNS (`register_peer_endpoint`) + persisted `peer_sync_index` /
//    `remote_applied_index` + recursive snapshot catch-up verification.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    NodeManager, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, IoTConsensusNode,
    MultiGroupTcpIoTServer, RaftNode, StateMachine, TcpIoTTransport, TcpRaftServer,
    TcpRaftTransport,
};
use iotdb_datanode::{
    spawn_datanode_cluster_loop, ClientRpcServer, ClusterPartitionCache, ClusterRuntime,
    DataNodeInternalRpcServer, DataRegionConsensusManager, RestServer,
};
use parking_lot::RwLock;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

async fn rest_post(addr: SocketAddr, path: &str, body: &str) -> serde_json::Value {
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

struct DataNodeInstance {
    rest_addr: SocketAddr,
    server: Arc<ClientRpcServer>,
    consensus: Arc<DataRegionConsensusManager>,
    shutdown: tokio::sync::watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
}

impl DataNodeInstance {
    async fn start(dn_id: i32, dn_dir: PathBuf, seed_list: Vec<String>, rf: usize) -> Self {
        let srv = Arc::new(ClientRpcServer::open(&dn_dir).unwrap());
        let cache = Arc::new(ClusterPartitionCache::new());

        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let int_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let int_port = int_l.local_addr().unwrap().port();
        let iot_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let iot_port = iot_l.local_addr().unwrap().port();

        let runtime = Arc::new(
            ClusterRuntime::new(
                dn_id,
                seed_list,
                "127.0.0.1".to_string(),
                rest_addr.port(),
                int_port,
                rf,
                dn_dir.clone(),
                Arc::clone(&cache),
            )
            .with_data_consensus_port(iot_port),
        );
        let consensus = DataRegionConsensusManager::new(
            runtime.node_id(),
            dn_dir,
            Arc::clone(&srv),
            Arc::clone(&cache),
        );
        runtime.attach_consensus(Arc::clone(&consensus));
        *srv.cluster.write() = Some(Arc::clone(&runtime));

        let (tx, rx) = tokio::sync::watch::channel(false);

        let internal_srv = Arc::new(DataNodeInternalRpcServer::new(Arc::clone(&srv), cache));
        internal_srv.attach_consensus(Arc::clone(&consensus));
        let h_int = tokio::spawn({
            let rx = rx.clone();
            async move {
                let _ = internal_srv.serve(int_l, rx).await;
            }
        });
        let iot_srv = consensus.iot_server();
        let h_iot = tokio::spawn({
            let rx = rx.clone();
            async move {
                let _ = iot_srv.serve(iot_l, rx).await;
            }
        });
        let rest_srv = Arc::new(RestServer::new(Arc::clone(&srv)));
        let h_rest = tokio::spawn({
            let rx = rx.clone();
            async move {
                let _ = rest_srv.serve(rest_l, rx).await;
            }
        });
        let h_loop = spawn_datanode_cluster_loop(runtime, rx);

        Self {
            rest_addr,
            server: srv,
            consensus,
            shutdown: tx,
            handles: vec![h_int, h_iot, h_rest, h_loop],
        }
    }

    async fn stop(self) {
        let _ = self.shutdown.send(true);
        for h in self.handles {
            let _ = tokio::time::timeout(Duration::from_secs(5), h).await;
        }
        // Detach cluster runtime cycle & drop all Arc handles so Windows releases redb file locks.
        *self.server.cluster.write() = None;
        drop(self.consensus);
        drop(self.server);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn iot_consensus_durability_across_coordinator_restart_and_offline_replica_catchup() {
    let dir = tempfile::tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    // 1. Start 3 ConfigNodes with automatic Raft election.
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
    }

    let seed_list: Vec<String> = ctrl_addrs.values().cloned().collect();
    let mut elected = false;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
                .await
        {
            if ov.leader_id.is_some() {
                elected = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(elected, "3-node ConfigNode cluster must auto-elect Leader");

    // 2. Start 3 DataNodes with rf=3 (all 3 are replicas of each DataRegion) + durable IoTConsensus.
    let dn1_dir = dir.path().join("dn1");
    let dn2_dir = dir.path().join("dn2");
    let dn3_dir = dir.path().join("dn3");

    let dn1 = DataNodeInstance::start(101, dn1_dir.clone(), seed_list.clone(), 3).await;
    let dn2 = DataNodeInstance::start(102, dn2_dir.clone(), seed_list.clone(), 3).await;
    let dn3 = DataNodeInstance::start(103, dn3_dir.clone(), seed_list.clone(), 3).await;

    // Wait for all 6 nodes (3 CN + 3 DN) to register and become Running.
    let mut cluster_ready = false;
    for _ in 0..50 {
        let res = rest_post(dn1.rest_addr, "/rest/v2/query", r#"{"sql":"SHOW CLUSTER"}"#).await;
        if let Some(types) = res
            .get("values")
            .and_then(|v| v.get(1))
            .and_then(|v| v.as_array())
        {
            if types.len() == 6 {
                cluster_ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(cluster_ready, "3C3D cluster did not reach 6 Running nodes");

    // 3. Create Tree DB + Table DB/Table and seed ts=0 while all 3 DNs are Running so ConfigNode
    //    assigns both DataRegions with rf=3 across {DN101, DN102, DN103}.
    let cdb = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"CREATE DATABASE root.dur"}"#,
    )
    .await;
    assert_eq!(cdb["code"], 200, "create tree db failed: {cdb}");

    let ctdb = rest_post(
        dn1.rest_addr,
        "/rest/table/v1/nonQuery",
        r#"{"sql":"CREATE DATABASE dur_tbl"}"#,
    )
    .await;
    assert_eq!(ctdb["code"], 200, "create table db failed: {ctdb}");

    let ctbl = rest_post(
        dn1.rest_addr,
        "/rest/table/v1/nonQuery",
        r#"{"database":"dur_tbl","sql":"CREATE TABLE metrics (dev STRING TAG, temp DOUBLE FIELD)"}"#,
    )
    .await;
    assert_eq!(ctbl["code"], 200, "create table failed: {ctbl}");

    let seed_tree = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"INSERT INTO root.dur.d1(timestamp, temp) VALUES (0, 0.0)"}"#,
    )
    .await;
    assert_eq!(
        seed_tree["code"], 200,
        "seed tree write failed: {seed_tree}"
    );

    let seed_tbl = rest_post(
        dn1.rest_addr,
        "/rest/table/v1/nonQuery",
        r#"{"database":"dur_tbl","sql":"INSERT INTO metrics(time, dev, temp) VALUES (0, 's1', 100.0)"}"#,
    )
    .await;
    assert_eq!(seed_tbl["code"], 200, "seed table write failed: {seed_tbl}");

    // Shut down DN103 completely BEFORE writing 500 Tree rows + 20 Table rows + offline DDL!
    dn3.stop().await;

    // Also run an offline DDL while DN103 is down to verify durable SchemaRegion(0) replay.
    let offline_ddl = rest_post(
        dn1.rest_addr,
        "/rest/table/v1/nonQuery",
        r#"{"database":"dur_tbl","sql":"CREATE TABLE offline_tbl (dev STRING TAG, v INT32 FIELD)"}"#,
    )
    .await;
    assert_eq!(
        offline_ddl["code"], 200,
        "offline ddl failed: {offline_ddl}"
    );

    // 4. Write 500 Tree rows via DN101 while DN103 is offline.
    for ts in 1..=500i64 {
        let val = (ts as f64) * 1.5;
        let w = rest_post(
            dn1.rest_addr,
            "/rest/v2/nonQuery",
            &format!(
                r#"{{"sql":"INSERT INTO root.dur.d1(timestamp, temp) VALUES ({ts}, {val:.1})"}}"#
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "Tree write ts={ts} failed: {w}");
    }

    // Write 20 Table rows via DN101 while DN103 is offline.
    for ts in 1..=20i64 {
        let val = 100.0 + ts as f64;
        let w = rest_post(
            dn1.rest_addr,
            "/rest/table/v1/nonQuery",
            &format!(
                r#"{{"database":"dur_tbl","sql":"INSERT INTO metrics(time, dev, temp) VALUES ({ts}, 's1', {val:.1})"}}"#
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "Table write ts={ts} failed: {w}");
    }

    // Verify durable `iot_wal.redb` files exist under DN101's `consensus/data_region/`.
    let dr_consensus_dir = dn1_dir.join("consensus").join("data_region");
    assert!(
        dr_consensus_dir.exists(),
        "expected durable consensus/data_region directory on DN101"
    );
    let has_wal = fs::read_dir(&dr_consensus_dir)
        .unwrap()
        .flatten()
        .any(|e| e.path().join("iot_wal.redb").exists());
    assert!(has_wal, "expected persisted iot_wal.redb on DN101");

    // 5. SHUT DOWN DN101 (original coordinator!) AND DN102!
    //    This wipes 100% of in-memory state on DN101 and ensures DN103 cannot receive data from DN102.
    dn1.stop().await;
    dn2.stop().await;

    // 6. Restart DN101 from disk (same `dn1_dir`, brand-new ephemeral ports) -> must auto-reopen
    //    all persisted `iot_wal.redb` groups BEFORE any new writes!
    let dn1_restarted = DataNodeInstance::start(101, dn1_dir.clone(), seed_list.clone(), 3).await;
    assert!(
        !dn1_restarted.consensus.open_group_ids().is_empty(),
        "restarted DN101 must auto-reopen persisted IoTConsensus groups from disk"
    );

    // 7. Bring DN103 back online from its `dn3_dir` on fresh ephemeral ports!
    let dn3_restarted = DataNodeInstance::start(103, dn3_dir.clone(), seed_list.clone(), 3).await;

    // Wait for restarted DN101 to automatically catch up all 500 Tree rows + 20 Table rows to DN103!
    // We check DN103's LOCAL storage directly (without cluster query routing) to prove DN103
    // physically holds all 500 + 20 rows locally!
    let mut caught_up_tree = 0i64;
    let mut caught_up_table = 0i64;
    for _ in 0..80 {
        let local_tree = iotdb_datanode::execute_tree_statement(
            "SELECT COUNT(temp) FROM root.dur.d1",
            &iotdb_datanode::ClientSession {
                session_id: 0,
                username: "root".to_string(),
                zone_id: "UTC".to_string(),
                database: None,
                sql_dialect: iotdb_datanode::SqlDialect::Tree,
                statement_ids: Default::default(),
            },
            &dn3_restarted.server.auth,
            &dn3_restarted.server.tree_schema,
            &dn3_restarted.server.storage,
            &dn3_restarted.server.tree_write_config,
            &dn3_restarted.server.tree_last_cache,
        );
        if let Some(frames) = local_tree.query_result {
            if let Some(raw) = frames.first() {
                if let Ok(blk) = iotdb_datanode::TsBlock::deserialize_from_bytes(raw) {
                    if let Some(Some(tsfile::reader::TsValue::Int64(c))) =
                        blk.columns.first().and_then(|col| col.values.first())
                    {
                        caught_up_tree = *c;
                    }
                }
            }
        }

        let sid = dn3_restarted.server.sessions.create_authenticated_session(
            "root",
            "UTC",
            iotdb_datanode::SqlDialect::Table,
            Some("dur_tbl".to_string()),
        );
        let stmt_id = dn3_restarted
            .server
            .sessions
            .request_statement_id(sid)
            .unwrap();
        let local_tbl = iotdb_datanode::execute_statement_with_auth(
            "SELECT COUNT(*) FROM metrics",
            sid,
            stmt_id,
            &dn3_restarted.server.sessions,
            &dn3_restarted.server.catalog,
            &dn3_restarted.server.storage,
            Some(&dn3_restarted.server.auth),
            Some(&dn3_restarted.server.audit),
        );
        let _ = dn3_restarted.server.sessions.close_session(sid);
        if local_tbl.status.code == TSStatusCode::SuccessStatus.code() {
            if let Some(frames) = local_tbl.query_result {
                if let Some(raw) = frames.first() {
                    if let Ok(blk) = iotdb_datanode::TsBlock::deserialize_from_bytes(raw) {
                        if let Some(Some(tsfile::reader::TsValue::Int64(c))) =
                            blk.columns.first().and_then(|col| col.values.first())
                        {
                            caught_up_table = *c;
                        }
                    }
                }
            }
        }

        if caught_up_tree == 501 && caught_up_table == 21 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    assert_eq!(
        caught_up_tree, 501,
        "DN103 must recover seed + all 500 offline Tree rows from restarted DN101's persisted IoTConsensus WAL"
    );
    assert_eq!(
        caught_up_table, 21,
        "DN103 must recover seed + all 20 offline Table rows from restarted DN101's persisted IoTConsensus WAL"
    );
    assert!(
        dn3_restarted
            .server
            .catalog
            .get_table("dur_tbl", "offline_tbl")
            .is_some(),
        "DN103 must also recover offline_tbl DDL via persisted SchemaRegion(0) WAL"
    );

    // 8. Shut down DN101 as well -> ONLY DN103 remains alive -> verify end-to-end REST queries
    //    against DN103 return exact values (min=0.0, max=750.0, count=501; table count=21)!
    dn1_restarted.stop().await;

    let q_agg = rest_post(
        dn3_restarted.rest_addr,
        "/rest/v2/query",
        r#"{"sql":"SELECT COUNT(temp), MIN_VALUE(temp), MAX_VALUE(temp) FROM root.dur.d1"}"#,
    )
    .await;
    assert_eq!(q_agg["values"][0][0], 501, "unexpected count: {q_agg}");
    assert_eq!(q_agg["values"][1][0], 0.0, "unexpected min: {q_agg}");
    assert_eq!(q_agg["values"][2][0], 750.0, "unexpected max: {q_agg}");

    let q_tbl = rest_post(
        dn3_restarted.rest_addr,
        "/rest/table/v1/query",
        r#"{"database":"dur_tbl","sql":"SELECT COUNT(*) AS cnt, MIN(temp) AS lo, MAX(temp) AS hi FROM metrics"}"#,
    )
    .await;
    assert_eq!(
        q_tbl["dataset"][0][0], 21,
        "unexpected table count: {q_tbl}"
    );
    assert_eq!(
        q_tbl["dataset"][0][1], 100.0,
        "unexpected table min: {q_tbl}"
    );
    assert_eq!(
        q_tbl["dataset"][0][2], 120.0,
        "unexpected table max: {q_tbl}"
    );

    dn3_restarted.stop().await;
    for (_, tx) in cn_shutdowns {
        let _ = tx.send(true);
    }
}

#[derive(Default)]
struct NestedSnapKvSm {
    map: RwLock<BTreeMap<String, String>>,
    applied_calls: RwLock<usize>,
}

impl StateMachine for NestedSnapKvSm {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        *self.applied_calls.write() += 1;
        let s = String::from_utf8_lossy(req.as_bytes());
        if let Some((k, v)) = s.split_once('=') {
            self.map.write().insert(k.to_string(), v.to_string());
        }
        Ok(ConsensusResponse::ok(None))
    }

    fn read(&self, _req: &ConsensusRequest) -> Result<ConsensusResponse> {
        Ok(ConsensusResponse::ok(None))
    }

    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let nested = snapshot_dir.join("sequence").join("root.sg").join("0");
        fs::create_dir_all(&nested)?;
        let json = serde_json::to_string(&*self.map.read())
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        fs::write(nested.join("kv.json"), json)?;
        Ok(())
    }

    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let p = snapshot_dir
            .join("sequence")
            .join("root.sg")
            .join("0")
            .join("kv.json");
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_group_iot_consensus_dynamic_dns_persisted_watermarks_and_nested_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let g1 = ConsensusGroupId::data_region(1);
    let g2 = ConsensusGroupId::data_region(2);
    let peers: BTreeSet<i32> = [1, 2].into_iter().collect();

    let l2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port2 = l2.local_addr().unwrap().port();

    let transport = Arc::new(TcpIoTTransport::new(Duration::from_secs(2)));
    // Dynamic DNS resolution via hostname ("localhost:<port>") rather than static SocketAddr.
    transport.register_peer_endpoint(2, format!("localhost:{port2}"));

    let sm2_g1 = Arc::new(NestedSnapKvSm::default());
    let sm2_g2 = Arc::new(NestedSnapKvSm::default());
    let n2_g1 = Arc::new(
        IoTConsensusNode::open(
            2,
            g1,
            dir.path().join("n2_g1"),
            peers.clone(),
            Arc::clone(&sm2_g1) as Arc<dyn StateMachine>,
            transport.scoped(g1),
        )
        .unwrap(),
    );
    let n2_g2 = Arc::new(
        IoTConsensusNode::open(
            2,
            g2,
            dir.path().join("n2_g2"),
            peers.clone(),
            Arc::clone(&sm2_g2) as Arc<dyn StateMachine>,
            transport.scoped(g2),
        )
        .unwrap(),
    );

    let multi_srv = MultiGroupTcpIoTServer::new();
    multi_srv.register_group(Arc::clone(&n2_g1));
    multi_srv.register_group(Arc::clone(&n2_g2));
    let (tx2, rx2) = tokio::sync::watch::channel(false);
    let h2 = tokio::spawn(Arc::clone(&multi_srv).serve(l2, rx2));

    // Open node 1 for g1 & g2, write entries, verify replication & persisted watermarks.
    let sm1_g1 = Arc::new(NestedSnapKvSm::default());
    let sm1_g2 = Arc::new(NestedSnapKvSm::default());
    let n1_g1 = Arc::new(
        IoTConsensusNode::open(
            1,
            g1,
            dir.path().join("n1_g1"),
            peers.clone(),
            Arc::clone(&sm1_g1) as Arc<dyn StateMachine>,
            transport.scoped(g1),
        )
        .unwrap(),
    );
    let n1_g2 = Arc::new(
        IoTConsensusNode::open(
            1,
            g2,
            dir.path().join("n1_g2"),
            peers.clone(),
            Arc::clone(&sm1_g2) as Arc<dyn StateMachine>,
            transport.scoped(g2),
        )
        .unwrap(),
    );

    let n1_g1_w = Arc::clone(&n1_g1);
    let n1_g2_w = Arc::clone(&n1_g2);
    tokio::task::spawn_blocking(move || {
        for i in 1..=5 {
            n1_g1_w
                .write(ConsensusRequest::new(format!("g1_k{i}=v{i}").into_bytes()))
                .unwrap();
        }
        for i in 1..=3 {
            n1_g2_w
                .write(ConsensusRequest::new(format!("g2_k{i}=v{i}").into_bytes()))
                .unwrap();
        }
    })
    .await
    .unwrap();

    assert_eq!(sm2_g1.map.read().len(), 5);
    assert_eq!(sm2_g2.map.read().len(), 3);
    assert_eq!(n1_g1.peer_sync_snapshot().get(&2), Some(&5));
    assert_eq!(n1_g2.peer_sync_snapshot().get(&2), Some(&3));

    // Drop and reopen n1_g1 -> persisted peer_sync_index[2] MUST still be 5!
    drop(n1_g1);
    let n1_g1_reopened = Arc::new(
        IoTConsensusNode::open(
            1,
            g1,
            dir.path().join("n1_g1"),
            BTreeSet::new(),
            Arc::clone(&sm1_g1) as Arc<dyn StateMachine>,
            transport.scoped(g1),
        )
        .unwrap(),
    );
    assert_eq!(n1_g1_reopened.peer_sync_snapshot().get(&2), Some(&5));

    // Purge logs on n1_g1_reopened, then add brand-new peer 3 -> must transfer nested snapshot!
    assert_eq!(n1_g1_reopened.purge_safe_logs().unwrap(), 5);

    let l3 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port3 = l3.local_addr().unwrap().port();
    transport.register_peer_endpoint(3, format!("localhost:{port3}"));
    let sm3_g1 = Arc::new(NestedSnapKvSm::default());
    let n3_g1 = Arc::new(
        IoTConsensusNode::open(
            3,
            g1,
            dir.path().join("n3_g1"),
            peers,
            Arc::clone(&sm3_g1) as Arc<dyn StateMachine>,
            transport.scoped(g1),
        )
        .unwrap(),
    );
    let srv3 = MultiGroupTcpIoTServer::new();
    srv3.register_group(Arc::clone(&n3_g1));
    let (tx3, rx3) = tokio::sync::watch::channel(false);
    let h3 = tokio::spawn(Arc::clone(&srv3).serve(l3, rx3));

    let n1_add = Arc::clone(&n1_g1_reopened);
    tokio::task::spawn_blocking(move || n1_add.add_remote_peer(3).unwrap())
        .await
        .unwrap();
    assert_eq!(*sm3_g1.map.read(), *sm1_g1.map.read());

    let _ = tx2.send(true);
    let _ = tx3.send(true);
    let _ = h2.await;
    let _ = h3.await;
}
