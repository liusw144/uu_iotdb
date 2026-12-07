use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{Result, TSStatusCode};
use iotdb_confignode::{
    ConfigNodeLocation, ConfigNodeStateMachine, CreateDbStep, CreateTableStep, DataNodeLocation,
    NodeManager, PartitionManager, ProcedureExecutor, ProcedureKind, ProcedureState,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, InMemoryIoTRouter, InMemoryRaftRouter,
    IoTConsensusNode, RaftNode, StateMachine,
};
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::tsblock::TsBlock;
use iotdb_datanode::{route_data_write, ClusterCacheBroadcaster, ClusterPartitionCache};
use tempfile::tempdir;
use tsfile::reader::TsValue;

/// Bridges `IoTConsensusNode` to a real `DataNode` (`Catalog` + `StorageEngine`) for 3-replica SQL writes.
struct DataNodeSqlStateMachine {
    catalog: Arc<Catalog>,
    storage: Arc<StorageEngine>,
    sessions: Arc<SessionManager>,
    sid: i64,
}

impl StateMachine for DataNodeSqlStateMachine {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let sql = String::from_utf8_lossy(req.as_bytes());
        let resp = execute_statement(
            &sql,
            self.sid,
            1,
            &self.sessions,
            &self.catalog,
            &self.storage,
        );
        if resp.status.code == TSStatusCode::SuccessStatus.code() {
            Ok(ConsensusResponse::ok(None))
        } else {
            Ok(ConsensusResponse::err(
                TSStatusCode::WriteProcessError,
                resp.status
                    .message
                    .map(|m| m.to_string())
                    .unwrap_or_default(),
            ))
        }
    }

    fn read(&self, _req: &ConsensusRequest) -> Result<ConsensusResponse> {
        Ok(ConsensusResponse::ok(None))
    }

    fn take_snapshot(&self, _snapshot_dir: &Path) -> Result<()> {
        self.storage.flush_all()
    }

    fn load_snapshot(&self, _snapshot_dir: &Path) -> Result<()> {
        Ok(())
    }
}

#[test]
fn cluster_3cn_3dn_end_to_end_and_fault_injection_recovery() {
    let dir = tempdir().unwrap();

    // -----------------------------------------------------------------------
    // 1. Boot 3-node ConfigNode Raft cluster
    // -----------------------------------------------------------------------
    let cn_gid = ConsensusGroupId::config_region(0);
    let cn_members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let cn_router = InMemoryRaftRouter::new();
    let mut cn_sms = BTreeMap::new();
    let mut cn_rafts = BTreeMap::new();
    for &id in &cn_members {
        let sm = Arc::new(ConfigNodeStateMachine::new("prodCluster"));
        let raft = Arc::new(
            RaftNode::open(
                id,
                cn_gid,
                dir.path().join(format!("cn{id}")),
                cn_members.clone(),
                Arc::clone(&sm) as Arc<dyn StateMachine>,
                Arc::clone(&cn_router) as _,
            )
            .unwrap(),
        );
        cn_router.register(Arc::clone(&raft));
        cn_sms.insert(id, sm);
        cn_rafts.insert(id, raft);
    }
    assert!(cn_rafts[&1].campaign().unwrap());

    let nm = NodeManager::new(Arc::clone(&cn_rafts[&1]), Arc::clone(&cn_sms[&1]), 5_000);
    let broadcaster = Arc::new(ClusterCacheBroadcaster::new());

    // -----------------------------------------------------------------------
    // 2. Boot 3 DataNodes with 3-replica IoTConsensus DataRegions
    // -----------------------------------------------------------------------
    let dn_ids: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let iot_router = InMemoryIoTRouter::new();
    let mut dn_caches = BTreeMap::new();
    let mut dn_catalogs = BTreeMap::new();
    let mut dn_storages = BTreeMap::new();
    let mut dn_sessions = BTreeMap::new();
    let mut dn_sids = BTreeMap::new();
    let mut dn_iot_nodes = BTreeMap::new();

    for &id in &dn_ids {
        nm.register_config_node(
            ConfigNodeLocation {
                node_id: id,
                internal_ip: "127.0.0.1".into(),
                internal_port: 10710 + id as u16,
                consensus_port: 10720 + id as u16,
            },
            1000,
        )
        .unwrap();
        nm.register_data_node(
            DataNodeLocation {
                node_id: id,
                client_rpc_ip: "127.0.0.1".into(),
                client_rpc_port: 6666 + id as u16,
                internal_ip: "127.0.0.1".into(),
                internal_port: 10730 + id as u16,
                mpp_port: 10740 + id as u16,
                data_consensus_port: 10760 + id as u16,
                schema_consensus_port: 10750 + id as u16,
            },
            8,
            8 * 1024 * 1024 * 1024,
            1000,
        )
        .unwrap();

        let dn_dir = dir.path().join(format!("dn{id}"));
        let cat = Arc::new(Catalog::open(dn_dir.join("catalog.redb")).unwrap());
        let st = Arc::new(StorageEngine::new(&dn_dir));
        let sess = Arc::new(SessionManager::new());
        let sid = sess
            .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
            .unwrap();
        // Prepare local schema on each DataNode
        for sql in [
            "CREATE DATABASE cdb",
            "USE cdb",
            "CREATE TABLE sensors (region TAG, dev TAG, temp DOUBLE FIELD)",
        ] {
            assert_eq!(
                execute_statement(sql, sid, 1, &sess, &cat, &st).status.code,
                TSStatusCode::SuccessStatus.code()
            );
        }

        let cache = Arc::new(ClusterPartitionCache::new());
        broadcaster.register_datanode(id, Arc::clone(&cache));

        let sm = Arc::new(DataNodeSqlStateMachine {
            catalog: Arc::clone(&cat),
            storage: Arc::clone(&st),
            sessions: Arc::clone(&sess),
            sid,
        });
        let iot = Arc::new(
            IoTConsensusNode::open(
                id,
                ConsensusGroupId::data_region(1),
                dn_dir.join("iot_consensus"),
                dn_ids.clone(),
                sm as Arc<dyn StateMachine>,
                Arc::clone(&iot_router) as _,
            )
            .unwrap(),
        );
        iot_router.register(Arc::clone(&iot));

        dn_caches.insert(id, cache);
        dn_catalogs.insert(id, cat);
        dn_storages.insert(id, st);
        dn_sessions.insert(id, sess);
        dn_sids.insert(id, sid);
        dn_iot_nodes.insert(id, iot);
    }

    // -----------------------------------------------------------------------
    // 3. Cluster DDL via ConfigNode ProcedureExecutor + Partition Routing
    // -----------------------------------------------------------------------
    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&cn_rafts[&1]),
        Arc::clone(&cn_sms[&1]),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));
    let proc_exec = ProcedureExecutor::open(
        dir.path().join("cn_proc.redb"),
        Arc::clone(&cn_rafts[&1]),
        Arc::clone(&cn_sms[&1]),
        Arc::clone(&pm),
        Arc::clone(&broadcaster) as _,
    )
    .unwrap();
    assert_eq!(
        proc_exec
            .submit_and_run(ProcedureKind::CreateDatabase {
                database: "cdb".into(),
                ttl_ms: None,
                schema_rf: 3,
                data_rf: 3,
                step: CreateDbStep::PersistMeta,
            })
            .unwrap()
            .state,
        ProcedureState::Success
    );
    assert_eq!(
        proc_exec
            .submit_and_run(ProcedureKind::CreateTable {
                database: "cdb".into(),
                table: "sensors".into(),
                schema_json: "{\"cols\":[\"region\",\"dev\",\"temp\"]}".into(),
                step: CreateTableStep::PreCreate,
            })
            .unwrap()
            .state,
        ProcedureState::Success
    );

    let target_region =
        route_data_write("cdb", "sensors.us.d1", 1000, 3, &dn_caches[&1], &pm).unwrap();
    assert_eq!(target_region.data_node_ids.len(), 3);
    cn_rafts[&1].replicate_all().unwrap();

    // Write batch 1 via IoTConsensus on DN 1 -> replicated to DN 1, 2, 3
    dn_iot_nodes[&1]
        .write(ConsensusRequest::new(
            b"INSERT INTO sensors(time, region, dev, temp) VALUES (1000, 'us', 'd1', 10.0), (2000, 'eu', 'd2', 20.0)"
                .to_vec(),
        ))
        .unwrap();

    // -----------------------------------------------------------------------
    // 4. Fault Injection: Kill CN 1 (Leader) AND Isolate DN 3!
    // -----------------------------------------------------------------------
    cn_router.isolate(1);
    assert!(cn_rafts[&2].campaign().unwrap()); // CN 2 elected new leader!
    iot_router.isolate(3);

    // Continue writing while CN 1 and DN 3 are down!
    dn_iot_nodes[&1]
        .write(ConsensusRequest::new(
            b"INSERT INTO sensors(time, region, dev, temp) VALUES (3000, 'us', 'd1', 30.0)"
                .to_vec(),
        ))
        .unwrap();

    // DN 1 and DN 2 immediately see all 3 rows (sum = 60.0)!
    for &id in &[1, 2] {
        let resp = execute_statement(
            "SELECT count(temp), sum(temp) FROM sensors",
            dn_sids[&id],
            10,
            &dn_sessions[&id],
            &dn_catalogs[&id],
            &dn_storages[&id],
        );
        assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
        let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
        assert_eq!(blk.columns[0].values[0], Some(TsValue::Int64(3)));
        assert_eq!(blk.columns[1].values[0], Some(TsValue::Double(60.0)));
    }

    // -----------------------------------------------------------------------
    // 5. Heal CN 1 & DN 3 -> full cluster convergence with ZERO data loss!
    // -----------------------------------------------------------------------
    cn_router.heal(1);
    cn_rafts[&2].replicate_all().unwrap();
    assert_eq!(cn_sms[&2].snapshot_state(), cn_sms[&1].snapshot_state());
    assert_eq!(cn_sms[&2].snapshot_state(), cn_sms[&3].snapshot_state());

    iot_router.heal(3);
    dn_iot_nodes[&1].sync_all_peers().unwrap();

    // DN 3 now also has all 3 rows (sum = 60.0)!
    let resp3 = execute_statement(
        "SELECT count(temp), sum(temp) FROM sensors",
        dn_sids[&3],
        11,
        &dn_sessions[&3],
        &dn_catalogs[&3],
        &dn_storages[&3],
    );
    assert_eq!(resp3.status.code, TSStatusCode::SuccessStatus.code());
    let blk3 = TsBlock::deserialize_from_bytes(&resp3.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk3.columns[0].values[0], Some(TsValue::Int64(3)));
    assert_eq!(blk3.columns[1].values[0], Some(TsValue::Double(60.0)));
}
