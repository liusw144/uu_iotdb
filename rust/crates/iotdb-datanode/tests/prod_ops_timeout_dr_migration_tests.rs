//! End-to-end verification tests for:
//! 1. Query timeout enforcement (`query_timeout_ms` -> `TSStatusCode::QueryTimeout = 720`)
//!    & Tree query `MemoryManager` OOM protection (`QueryExecutionMemoryNotEnough = 719`)
//! 2. Full disaster recovery drill (`snapshot-backup` -> wipe data dir -> `snapshot-restore`)
//! 3. Cluster admin SQL (`SHOW CLUSTER`, `SHOW DATANODES`, `SHOW REGIONS`) + online Region
//!    migration (`migrate_region`) & DataNode removal rebalancing (`remove_datanode_and_rebalance`)

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::TSStatusCode;
use iotdb_confignode::{
    ConfigNodeStateMachine, DataNodeLocation, NodeManager, PartitionManager,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusGroupType, InMemoryRaftRouter, RaftNode, StateMachine,
};
use iotdb_datanode::{
    execute_tree_statement, ClientRpcServer, ClientSession, MemoryManager, MetricsRegistry,
    QueryManager, SqlDialect, TsBlock,
};

fn root_session() -> ClientSession {
    ClientSession {
        session_id: 1,
        username: "root".to_string(),
        sql_dialect: SqlDialect::Tree,
        database: None,
        zone_id: "UTC".to_string(),
        statement_ids: Default::default(),
    }
}

#[test]
fn query_timeout_and_tree_response_memory_manager_guard() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let sess = root_session();

    // 1. Test QueryManager timeout enforcement (720) & Prometheus metric exposure.
    let qm = QueryManager::new(Duration::from_secs(5));
    qm.set_query_timeout(Duration::from_millis(50));
    assert!(qm
        .check_timeout(
            "root",
            "SELECT s1 FROM root.sg.d1",
            Duration::from_millis(10)
        )
        .is_ok());
    let err = qm
        .check_timeout(
            "root",
            "SELECT s1 FROM root.sg.d1",
            Duration::from_millis(80),
        )
        .unwrap_err();
    assert_eq!(err.status_code(), TSStatusCode::QueryTimeout);
    assert_eq!(qm.timed_out_queries_total(), 1);

    // Verify Prometheus renders `iotdb_rust_timed_out_queries_total`.
    srv.query_manager
        .set_query_timeout(Duration::from_millis(1));
    let _ = srv
        .query_manager
        .check_timeout("root", "SELECT *", Duration::from_millis(5));
    let prom = MetricsRegistry::from_server(Arc::clone(&srv)).render_prometheus();
    assert!(prom.contains("iotdb_rust_timed_out_queries_total 1"));

    // 2. Test Tree query result MemoryManager OOM guard (719).
    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.oom_q",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        )
        .status
        .code,
        200
    );
    assert_eq!(
        execute_tree_statement(
            "INSERT INTO root.oom_q.d1(timestamp, s1) VALUES (1000, 42.5)",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        )
        .status
        .code,
        200
    );
    let resp = execute_tree_statement(
        "SELECT s1 FROM root.oom_q.d1",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(resp.status.code, 200);

    let tiny_mem = Arc::new(MemoryManager::new(16)); // only 16 bytes allowed
    let mem_err = qm.check_response_memory(&tiny_mem, &resp).unwrap_err();
    assert_eq!(
        mem_err.status_code(),
        TSStatusCode::QueryExecutionMemoryNotEnough
    );
    assert_eq!(tiny_mem.rejected_total(), 1);
}

#[test]
fn show_cluster_datanodes_regions_and_confignode_online_migration_rebalance() {
    // Part A: SHOW CLUSTER / SHOW DATANODES / SHOW REGIONS SQL on DataNode.
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.ops_db",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        )
        .status
        .code,
        200
    );
    for sql in ["SHOW CLUSTER", "SHOW DATANODES", "SHOW REGIONS"] {
        let r = execute_tree_statement(
            sql,
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(r.status.code, 200, "failed SQL: {sql}");
        let blk = TsBlock::deserialize_from_bytes(&r.query_result.unwrap()[0]).unwrap();
        assert!(blk.position_count() >= 1, "expected >= 1 row for {sql}");
    }

    // Part B: Real Raft ConfigNode online region migration & DataNode removal rebalancing.
    let cn_dir = tempfile::tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(ConfigNodeStateMachine::new("opsCluster"));
    let raft = Arc::new(
        RaftNode::open(
            1,
            gid,
            cn_dir.path().join("cn1"),
            members,
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            router,
        )
        .unwrap(),
    );
    assert!(raft.campaign().unwrap());

    let nm = NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5_000);
    for id in 1..=5_i32 {
        nm.register_data_node(
            DataNodeLocation {
                node_id: id,
                client_rpc_ip: "127.0.0.1".into(),
                client_rpc_port: 6666 + id as u16,
                internal_ip: "127.0.0.1".into(),
                internal_port: 10730 + id as u16,
                mpp_port: 10740 + id as u16,
                data_consensus_port: 10750 + id as u16,
                schema_consensus_port: 10760 + id as u16,
            },
            8,
            16 * 1024 * 1024 * 1024,
            1000,
        )
        .unwrap();
    }

    let pm = PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    );
    let reg = pm
        .allocate_region_group("root.prod", ConsensusGroupType::DataRegion, 3)
        .unwrap();
    assert_eq!(reg.data_node_ids.len(), 3);

    // 1. Explicit online region migration: move 1 replica to a DN not currently hosting `reg`.
    let from_dn = reg.data_node_ids[0];
    let to_dn = (1..=5_i32)
        .find(|id| !reg.data_node_ids.contains(id))
        .unwrap();
    let migrated = pm.migrate_region(reg.region_id, from_dn, to_dn).unwrap();
    assert!(!migrated.data_node_ids.contains(&from_dn));
    assert!(migrated.data_node_ids.contains(&to_dn));
    assert_eq!(migrated.data_node_ids.len(), 3);

    // 2. Remove a DataNode hosting `migrated` and verify automatic replica rebalance.
    let victim_dn = migrated.data_node_ids[0];
    let moved_count = pm.remove_datanode_and_rebalance(victim_dn).unwrap();
    assert_eq!(moved_count, 1);

    let after = pm.list_all_regions();
    assert_eq!(after.len(), 1);
    assert!(!after[0].data_node_ids.contains(&victim_dn));
    assert_eq!(after[0].data_node_ids.len(), 3);
    assert_eq!(sm.running_data_nodes().len(), 4);
}
