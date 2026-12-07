use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use iotdb_confignode::{
    ConfigNodeLocation, ConfigNodeStateMachine, DataNodeLocation, NodeManager, NodeStatus,
};
use iotdb_consensus::{ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine};
use tempfile::tempdir;

#[test]
fn confignode_3node_raft_registration_heartbeat_and_failover() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryRaftRouter::new();

    let mut sms = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    for &id in &members {
        let sm = Arc::new(ConfigNodeStateMachine::new("testCluster"));
        let raft = Arc::new(
            RaftNode::open(
                id,
                gid,
                dir.path().join(format!("cn{id}")),
                members.clone(),
                Arc::clone(&sm) as Arc<dyn StateMachine>,
                Arc::clone(&router) as _,
            )
            .unwrap(),
        );
        router.register(Arc::clone(&raft));
        sms.insert(id, sm);
        nodes.insert(id, raft);
    }

    assert!(nodes[&1].campaign().unwrap());
    let nm = NodeManager::new(Arc::clone(&nodes[&1]), Arc::clone(&sms[&1]), 5_000);

    // Register 3 ConfigNodes & 3 DataNodes
    for i in 1..=3 {
        nm.register_config_node(
            ConfigNodeLocation {
                node_id: i,
                internal_ip: "127.0.0.1".into(),
                internal_port: 10710 + i as u16,
                consensus_port: 10720 + i as u16,
            },
            1000,
        )
        .unwrap();
        nm.register_data_node(
            DataNodeLocation {
                node_id: 10 + i,
                client_rpc_ip: "127.0.0.1".into(),
                client_rpc_port: 6666 + i as u16,
                internal_ip: "127.0.0.1".into(),
                internal_port: 10730 + i as u16,
                mpp_port: 10740 + i as u16,
                data_consensus_port: 10760 + i as u16,
                schema_consensus_port: 10750 + i as u16,
            },
            8,
            8 * 1024 * 1024 * 1024,
            1000,
        )
        .unwrap();
    }

    // Heartbeat on DN 11 & 12 at t=7000; DN 13 misses heartbeat -> becomes Unknown!
    nm.record_heartbeat(11, 7000).unwrap();
    nm.record_heartbeat(12, 7000).unwrap();
    let timed_out = nm.check_liveness(7000).unwrap();
    assert_eq!(timed_out, vec![13]);

    // All 3 ConfigNode replicas converge identically!
    nodes[&1].replicate_all().unwrap();
    assert_eq!(sms[&1].snapshot_state(), sms[&2].snapshot_state());
    assert_eq!(sms[&1].snapshot_state(), sms[&3].snapshot_state());
    assert_eq!(sms[&2].running_data_nodes().len(), 2);

    // Failover: isolate CN 1, elect CN 2, DN 13 recovers heartbeat -> restored to Running!
    router.isolate(1);
    assert!(nodes[&2].campaign().unwrap());
    let nm2 = NodeManager::new(Arc::clone(&nodes[&2]), Arc::clone(&sms[&2]), 5_000);
    nm2.record_heartbeat(13, 8000).unwrap();
    assert_eq!(sms[&2].running_data_nodes().len(), 3);
    assert!(sms[&2]
        .list_data_nodes()
        .iter()
        .all(|d| d.status == NodeStatus::Running));
}
