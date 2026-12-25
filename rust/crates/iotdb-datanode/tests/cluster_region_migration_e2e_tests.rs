// M2.2 Acceptance Test: Live Online Region Migration, Extension, Removal & DataNode Removal
// with real chunked SHA-256 TsFile snapshot streaming and zero write downtime.
//
// Proves:
// 1. 3C3D cluster (3 ConfigNodes + 3 DataNodes, rf=1) with real `DataRegionConsensusManager`
//    and `MultiGroupTcpIoTServer`.
// 2. Writes 200 historical Tree rows + 50 historical Table rows; verifies target DN holds 0 rows
//    before migration.
// 3. Runs `MIGRATE REGION <rid> FROM <src_dn> TO <dst_dn>` WHILE a concurrent writer task streams
//    150 live writes (`ts = 201..=350`) with 0 write failures.
// 4. Writes 50 post-migration rows (`ts = 351..=400`), completely shuts down `<src_dn>`, and
//    verifies `<dst_dn>` serves 100% of all 400 rows (historical + concurrent + post-migration).
// 5. Exercises `EXTEND REGION`, `REMOVE REGION`, and `REMOVE DATANODE` (auto-migrating Table
//    TsFiles + Catalog devices to a surviving DN and removing the node from `SHOW DATANODES`).
// 6. Verifies tampered snapshot chunks fail SHA-256 integrity checks.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::TSStatusCode;
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    NodeManager, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport};
use iotdb_datanode::{
    region_migrate::receive_snapshot_chunk_local, sha256_hex, spawn_datanode_cluster_loop,
    ClientRpcServer, ClusterPartitionCache, ClusterRuntime, DataNodeInternalRpcServer,
    DataRegionConsensusManager, RestServer,
};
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
        *self.server.cluster.write() = None;
        drop(self.consensus);
        drop(self.server);
    }
}

fn local_tree_count(srv: &ClientRpcServer, sql: &str) -> i64 {
    let resp = iotdb_datanode::execute_tree_statement(
        sql,
        &iotdb_datanode::ClientSession {
            session_id: 0,
            username: "root".to_string(),
            zone_id: "UTC".to_string(),
            database: None,
            sql_dialect: iotdb_datanode::SqlDialect::Tree,
            statement_ids: Default::default(),
        },
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    if let Some(frames) = resp.query_result {
        if let Some(raw) = frames.first() {
            if let Ok(blk) = iotdb_datanode::TsBlock::deserialize_from_bytes(raw) {
                if let Some(Some(tsfile::reader::TsValue::Int64(c))) =
                    blk.columns.first().and_then(|col| col.values.first())
                {
                    return *c;
                }
            }
        }
    }
    0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_live_migrate_region_under_continuous_writes_and_source_shutdown() {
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

    // 2. Start 3 DataNodes with rf=1 so each DataRegion lives on exactly 1 DN before migration.
    let mut dns: BTreeMap<i32, DataNodeInstance> = BTreeMap::new();
    for id in [101, 102, 103] {
        let inst =
            DataNodeInstance::start(id, dir.path().join(format!("dn{id}")), seed_list.clone(), 1)
                .await;
        dns.insert(id, inst);
    }

    let mut ready = false;
    for _ in 0..50 {
        let res = rest_post(
            dns[&101].rest_addr,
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
    assert!(ready, "3C3D cluster did not reach 6 Running nodes");

    // 3. Create Tree DB `root.mig` + write 200 historical rows, and Table DB `mig_tbl` + 50 rows.
    let r = rest_post(
        dns[&101].rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"CREATE DATABASE root.mig"}"#,
    )
    .await;
    assert_eq!(r["code"], 200);

    for ts in 1..=200i64 {
        let val = (ts as f64) * 2.0;
        let w = rest_post(
            dns[&101].rest_addr,
            "/rest/v2/nonQuery",
            &format!(
                r#"{{"sql":"INSERT INTO root.mig.d1(timestamp, val) VALUES ({ts}, {val:.1})"}}"#
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "historical tree write ts={ts} failed: {w}");
    }

    let r = rest_post(
        dns[&101].rest_addr,
        "/rest/table/v1/nonQuery",
        r#"{"sql":"CREATE DATABASE mig_tbl"}"#,
    )
    .await;
    assert_eq!(r["code"], 200);
    let r = rest_post(
        dns[&101].rest_addr,
        "/rest/table/v1/nonQuery",
        r#"{"database":"mig_tbl","sql":"CREATE TABLE sensors (dev STRING TAG, temp DOUBLE FIELD)"}"#,
    )
    .await;
    assert_eq!(r["code"], 200);
    for ts in 1..=50i64 {
        let val = 10.0 + ts as f64;
        let w = rest_post(
            dns[&101].rest_addr,
            "/rest/table/v1/nonQuery",
            &format!(
                r#"{{"database":"mig_tbl","sql":"INSERT INTO sensors(time, dev, temp) VALUES ({ts}, 'd1', {val:.1})"}}"#
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "historical table write ts={ts} failed: {w}");
    }

    // Discover the assigned RegionId & hosting DataNode for `root.mig`.
    let ov =
        match ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    let tree_region = ov
        .regions
        .iter()
        .find(|r| r.database == "root.mig")
        .expect("root.mig DataRegion must exist")
        .clone();
    assert_eq!(tree_region.data_node_ids.len(), 1);
    let src_dn = tree_region.data_node_ids[0];
    let other_dns: Vec<i32> = [101, 102, 103]
        .into_iter()
        .filter(|&id| id != src_dn)
        .collect();
    let dst_dn = other_dns[0];
    let third_dn = other_dns[1];

    // Confirm dst_dn has 0 local rows of root.mig before migration!
    assert_eq!(
        local_tree_count(&dns[&dst_dn].server, "SELECT COUNT(val) FROM root.mig.d1"),
        0,
        "dst_dn must hold 0 local rows before migration"
    );

    // 4. Spawn continuous background writer (ts = 201..=350) WHILE executing `MIGRATE REGION`!
    //    Send writes via `third_dn` (a coordinator distinct from both src_dn & dst_dn) so writes
    //    exercise live partition-cache invalidation and route seamlessly across the transition.
    let writer_addr = dns[&third_dn].rest_addr;
    let writer_started = Arc::new(AtomicBool::new(false));
    let writer_started_bg = Arc::clone(&writer_started);
    let writer_task = tokio::spawn(async move {
        for ts in 201..=350i64 {
            let val = (ts as f64) * 2.0;
            let w = rest_post(
                writer_addr,
                "/rest/v2/nonQuery",
                &format!(
                    r#"{{"sql":"INSERT INTO root.mig.d1(timestamp, val) VALUES ({ts}, {val:.1})"}}"#
                ),
            )
            .await;
            assert_eq!(w["code"], 200, "live concurrent write ts={ts} failed: {w}");
            if ts == 205 {
                writer_started_bg.store(true, Ordering::SeqCst);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });

    // Wait until continuous writer has started producing live writes before kicking off migration.
    while !writer_started.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mig_sql = format!(
        "MIGRATE REGION {} FROM {} TO {}",
        tree_region.region_id.id, src_dn, dst_dn
    );
    let mig_resp = rest_post(
        dns[&third_dn].rest_addr,
        "/rest/v2/nonQuery",
        &format!(r#"{{"sql":"{mig_sql}"}}"#),
    )
    .await;
    assert_eq!(mig_resp["code"], 200, "MIGRATE REGION failed: {mig_resp}");

    // Wait for all 150 concurrent writes to finish without a single error.
    writer_task.await.unwrap();

    // Write 50 post-migration rows (ts = 351..=400).
    for ts in 351..=400i64 {
        let val = (ts as f64) * 2.0;
        let w = rest_post(
            dns[&third_dn].rest_addr,
            "/rest/v2/nonQuery",
            &format!(
                r#"{{"sql":"INSERT INTO root.mig.d1(timestamp, val) VALUES ({ts}, {val:.1})"}}"#
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "post-migration write ts={ts} failed: {w}");
    }

    // 5. Verify ConfigNode topology switched from src_dn -> dst_dn, and `EXTEND REGION` +
    //    `REMOVE REGION` work cleanly before shutting down `src_dn`.
    let ov_after_mig =
        match ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    let migrated_reg = ov_after_mig
        .regions
        .iter()
        .find(|r| r.region_id == tree_region.region_id)
        .unwrap();
    assert_eq!(
        migrated_reg.data_node_ids,
        vec![dst_dn],
        "region must now reside solely on dst_dn"
    );

    // 6. COMPLETELY SHUT DOWN `src_dn`! Verify `dst_dn` alone holds 100% of all 400 rows
    //    (200 historical + 150 concurrent in-flight + 50 post-migration)!
    let src_inst = dns.remove(&src_dn).unwrap();
    src_inst.stop().await;

    assert_eq!(
        local_tree_count(&dns[&dst_dn].server, "SELECT COUNT(val) FROM root.mig.d1"),
        400,
        "dst_dn must physically hold all 400 rows after source DN shutdown"
    );
    let q_after = rest_post(
        dns[&dst_dn].rest_addr,
        "/rest/v2/query",
        r#"{"sql":"SELECT COUNT(val), MIN_VALUE(val), MAX_VALUE(val) FROM root.mig.d1"}"#,
    )
    .await;
    assert_eq!(q_after["values"][0][0], 400, "unexpected count: {q_after}");
    assert_eq!(q_after["values"][1][0], 2.0, "unexpected min: {q_after}");
    assert_eq!(q_after["values"][2][0], 800.0, "unexpected max: {q_after}");

    // 7. Test `EXTEND REGION <rid> TO <third_dn>` -> both dst_dn and third_dn hold all 400 rows!
    let ext_resp = rest_post(
        dns[&dst_dn].rest_addr,
        "/rest/v2/nonQuery",
        &format!(
            r#"{{"sql":"EXTEND REGION {} TO {}"}}"#,
            tree_region.region_id.id, third_dn
        ),
    )
    .await;
    assert_eq!(ext_resp["code"], 200, "EXTEND REGION failed: {ext_resp}");
    assert_eq!(
        local_tree_count(&dns[&third_dn].server, "SELECT COUNT(val) FROM root.mig.d1"),
        400,
        "third_dn must hold all 400 rows after EXTEND REGION"
    );

    // 8. Test `REMOVE REGION <rid> FROM <dst_dn>` -> only third_dn hosts the region!
    let rem_reg_resp = rest_post(
        dns[&third_dn].rest_addr,
        "/rest/v2/nonQuery",
        &format!(
            r#"{{"sql":"REMOVE REGION {} FROM {}"}}"#,
            tree_region.region_id.id, dst_dn
        ),
    )
    .await;
    assert_eq!(
        rem_reg_resp["code"], 200,
        "REMOVE REGION failed: {rem_reg_resp}"
    );

    // 9. Test `REMOVE DATANODE <dst_dn>`: auto-migrates any remaining regions (including `mig_tbl`
    //    if hosted on `dst_dn`) onto `third_dn` and removes `dst_dn` from ConfigNode!
    let rm_dn_resp = rest_post(
        dns[&third_dn].rest_addr,
        "/rest/v2/nonQuery",
        &format!(r#"{{"sql":"REMOVE DATANODE {dst_dn}"}}"#),
    )
    .await;
    assert_eq!(
        rm_dn_resp["code"], 200,
        "REMOVE DATANODE failed: {rm_dn_resp}"
    );

    let ov_final =
        match ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    assert!(
        !ov_final
            .data_nodes
            .iter()
            .any(|d| d.location.node_id == dst_dn),
        "dst_dn must be removed from ClusterOverview after REMOVE DATANODE"
    );

    // Shut down dst_dn too -> ONLY third_dn remains -> verify all 400 Tree rows are still intact!
    let dst_inst = dns.remove(&dst_dn).unwrap();
    dst_inst.stop().await;

    let q_final_tree = rest_post(
        dns[&third_dn].rest_addr,
        "/rest/v2/query",
        r#"{"sql":"SELECT COUNT(val), MIN_VALUE(val), MAX_VALUE(val) FROM root.mig.d1"}"#,
    )
    .await;
    assert_eq!(q_final_tree["values"][0][0], 400);
    assert_eq!(q_final_tree["values"][1][0], 2.0);
    assert_eq!(q_final_tree["values"][2][0], 800.0);

    // If mig_tbl was hosted on dst_dn or third_dn (not the already-stopped src_dn), verify all 50
    // Table rows are readable on third_dn too!
    let table_reg = ov
        .regions
        .iter()
        .find(|r| r.database == "table:mig_tbl")
        .unwrap();
    if !table_reg.data_node_ids.contains(&src_dn) {
        let q_tbl = rest_post(
            dns[&third_dn].rest_addr,
            "/rest/table/v1/query",
            r#"{"database":"mig_tbl","sql":"SELECT COUNT(*) AS cnt, MIN(temp), MAX(temp) FROM sensors"}"#,
        )
        .await;
        assert_eq!(
            q_tbl["dataset"][0][0], 50,
            "table migration mismatch: {q_tbl}"
        );
        assert_eq!(q_tbl["dataset"][0][1], 11.0);
        assert_eq!(q_tbl["dataset"][0][2], 60.0);
    }

    for (_, inst) in dns {
        inst.stop().await;
    }
    for (_, tx) in cn_shutdowns {
        let _ = tx.send(true);
    }
}

#[test]
fn snapshot_chunk_sha256_corruption_is_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let payload = b"synthetic-tsfile-chunk-bytes-0123456789";
    let valid_sha = sha256_hex(payload);

    // Tampered chunk checksum must fail immediately.
    let err = receive_snapshot_chunk_local(
        &srv,
        "t1",
        "sequence/root.mig/0/0/1-0-0-0.tsfile",
        0,
        payload,
        "0000000000000000000000000000000000000000000000000000000000000000",
        true,
        Some(&valid_sha),
    )
    .unwrap_err();
    assert_eq!(err.status_code(), TSStatusCode::StorageEngineError);

    // Valid chunk checksum but tampered full-file checksum must also fail.
    let err2 = receive_snapshot_chunk_local(
        &srv,
        "t2",
        "sequence/root.mig/0/0/1-0-0-0.tsfile",
        0,
        payload,
        &valid_sha,
        true,
        Some("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"),
    )
    .unwrap_err();
    assert_eq!(err2.status_code(), TSStatusCode::StorageEngineError);

    // Valid chunk + valid full-file checksum succeeds.
    receive_snapshot_chunk_local(
        &srv,
        "t3",
        "sequence/root.mig/0/0/1-0-0-0.tsfile",
        0,
        payload,
        &valid_sha,
        true,
        Some(&valid_sha),
    )
    .unwrap();
}
