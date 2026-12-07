use std::collections::BTreeSet;
use std::sync::Arc;

use iotdb_confignode::{
    ConfigNodeStateMachine, CreateDbStep, CreateTableStep, DataNodeLocation, DropTableStep,
    NodeManager, PartitionManager, ProcedureExecutor, ProcedureKind, ProcedureState,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine};
use iotdb_datanode::{route_data_write, ClusterCacheBroadcaster, ClusterPartitionCache};
use tempfile::tempdir;

#[test]
fn cluster_cache_broadcast_and_partition_write_routing() {
    let dir = tempdir().unwrap();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(ConfigNodeStateMachine::new("cacheCluster"));
    let raft = Arc::new(
        RaftNode::open(
            1,
            ConsensusGroupId::config_region(0),
            dir.path().join("cn1"),
            [1].into_iter().collect::<BTreeSet<_>>(),
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            router,
        )
        .unwrap(),
    );
    assert!(raft.campaign().unwrap());

    let nm = NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5_000);
    let broadcaster = Arc::new(ClusterCacheBroadcaster::new());
    let mut dn_caches = Vec::new();
    for id in 1..=3 {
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
            4,
            4 * 1024 * 1024 * 1024,
            1000,
        )
        .unwrap();
        let c = Arc::new(ClusterPartitionCache::new());
        broadcaster.register_datanode(id, Arc::clone(&c));
        dn_caches.push(c);
    }

    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));
    let exec = ProcedureExecutor::open(
        dir.path().join("proc.redb"),
        Arc::clone(&raft),
        Arc::clone(&sm),
        Arc::clone(&pm),
        Arc::clone(&broadcaster) as _,
    )
    .unwrap();

    // CreateDatabase + CreateTable -> broadcasted to ALL 3 DataNode caches!
    assert_eq!(
        exec.submit_and_run(ProcedureKind::CreateDatabase {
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
        exec.submit_and_run(ProcedureKind::CreateTable {
            database: "cdb".into(),
            table: "sensors".into(),
            schema_json: "{\"cols\":[\"temp\"]}".into(),
            step: CreateTableStep::PreCreate,
        })
        .unwrap()
        .state,
        ProcedureState::Success
    );
    for c in &dn_caches {
        assert_eq!(
            c.get_table_schema("cdb", "sensors").as_deref(),
            Some("{\"cols\":[\"temp\"]}")
        );
    }

    // Route write -> populates partition cache on DN 1
    let r1 = route_data_write("cdb", "sensors.us.d1", 1000, 3, &dn_caches[0], &pm).unwrap();
    let r2 = route_data_write("cdb", "sensors.us.d1", 2000, 3, &dn_caches[0], &pm).unwrap();
    assert_eq!(r1.region_id, r2.region_id);
    assert_eq!(r1.data_node_ids.len(), 3);

    // DropTable -> invalidates ALL 3 DataNode caches!
    assert_eq!(
        exec.submit_and_run(ProcedureKind::DropTable {
            database: "cdb".into(),
            table: "sensors".into(),
            step: DropTableStep::InvalidateDataNodes,
        })
        .unwrap()
        .state,
        ProcedureState::Success
    );
    for c in &dn_caches {
        assert!(c.get_table_schema("cdb", "sensors").is_none());
    }
}
