use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use iotdb_confignode::{
    ConfigNodeStateMachine, DataNodeLocation, NodeManager, PartitionManager,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusGroupType, InMemoryRaftRouter, RaftNode, StateMachine,
};
use tempfile::tempdir;

#[test]
fn partition_routing_and_greedy_load_balancer_across_5_datanodes() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(ConfigNodeStateMachine::new("balCluster"));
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

    let nm = NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5_000);
    for id in 1..=5 {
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
    }

    let pm = PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    );

    // Allocate 5 DataRegion groups with replication factor 3 (total 15 replicas across 5 DNs -> 3 each!)
    let mut replica_counts: HashMap<i32, usize> = HashMap::new();
    let mut leader_counts: HashMap<i32, usize> = HashMap::new();
    for _ in 0..5 {
        let reg = pm
            .allocate_region_group("db1", ConsensusGroupType::DataRegion, 3)
            .unwrap();
        assert_eq!(reg.data_node_ids.len(), 3);
        for dn in &reg.data_node_ids {
            *replica_counts.entry(*dn).or_insert(0) += 1;
        }
        *leader_counts.entry(reg.leader_id).or_insert(0) += 1;
    }

    // Perfectly balanced: every DN holds exactly 3 replicas and 1 leader!
    for id in 1..=5 {
        assert_eq!(replica_counts[&id], 3);
        assert_eq!(leader_counts[&id], 1);
    }

    // Schema & Data partition routing is deterministic and idempotent
    let sp1 = pm
        .get_or_create_schema_partition("db1", "sensors.us.d1", 3)
        .unwrap();
    let sp2 = pm
        .get_or_create_schema_partition("db1", "sensors.us.d1", 3)
        .unwrap();
    assert_eq!(sp1.region_id, sp2.region_id);

    let dp1 = pm
        .get_or_create_data_partition("db1", "sensors.us.d1", 1000, 3)
        .unwrap();
    let dp2 = pm
        .get_or_create_data_partition("db1", "sensors.us.d1", 2000, 3)
        .unwrap();
    assert_eq!(dp1.region_id, dp2.region_id); // same 7-day time partition!
}
