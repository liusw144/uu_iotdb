use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{format_host_port, parse_host_port};
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    DataNodeLocation, NodeManager, NodeStatus, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport,
};
use tempfile::tempdir;
use tokio::net::TcpListener;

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn confignode_3node_ipv6_loopback_raft_and_control_rpc_interop() {
    let ipv6_bind = format_host_port("::1", 0);
    assert_eq!(ipv6_bind, "[::1]:0");

    // Verify OS supports IPv6 loopback; skip only on IPv4-only environments where `[::1]` is disabled.
    let Ok(probe) = TcpListener::bind(&ipv6_bind).await else {
        return;
    };
    assert!(probe.local_addr().unwrap().is_ipv6());
    drop(probe);

    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    let mut raft_listeners = Vec::new();
    let mut ctrl_listeners = Vec::new();
    let mut raft_endpoints = BTreeMap::new();
    let mut ctrl_endpoints = BTreeMap::new();
    for id in 1..=3i32 {
        let rl = TcpListener::bind(&ipv6_bind).await.unwrap();
        let cl = TcpListener::bind(&ipv6_bind).await.unwrap();
        let r_ep = format_host_port("::1", rl.local_addr().unwrap().port());
        let c_ep = format_host_port("::1", cl.local_addr().unwrap().port());
        assert!(r_ep.starts_with("[::1]:"));
        assert!(c_ep.starts_with("[::1]:"));
        raft_endpoints.insert(id, r_ep);
        ctrl_endpoints.insert(id, c_ep);
        raft_listeners.push((id, rl));
        ctrl_listeners.push((id, cl));
    }

    let configured_cns: Vec<ConfigNodeLocation> = (1..=3i32)
        .map(|id| {
            let (host, c_port) = parse_host_port(&ctrl_endpoints[&id]).unwrap();
            let (_, r_port) = parse_host_port(&raft_endpoints[&id]).unwrap();
            assert_eq!(host, "::1");
            ConfigNodeLocation {
                node_id: id,
                internal_ip: host,
                internal_port: c_port,
                consensus_port: r_port,
            }
        })
        .collect();

    let mut shutdowns = BTreeMap::new();
    for ((id, rl), (_, cl)) in raft_listeners.into_iter().zip(ctrl_listeners.into_iter()) {
        let transport = Arc::new(TcpRaftTransport::new(Duration::from_millis(900)));
        for (&pid, rep) in &raft_endpoints {
            if pid != id {
                transport.register_peer_endpoint(pid, rep.clone());
            }
        }
        let sm = Arc::new(ConfigNodeStateMachine::default());
        let raft = Arc::new(
            RaftNode::open(
                id,
                gid,
                dir.path().join(format!("cn6_{id}")),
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
            ctrl_endpoints.clone(),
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
        shutdowns.insert(id, tx);
    }

    let seeds: Vec<String> = ctrl_endpoints.values().cloned().collect();
    let mut elected_leader = None;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview).await
        {
            if let Some(lid) = ov.leader_id {
                elected_leader = Some(lid);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        elected_leader.is_some(),
        "3-node IPv6 [::1] ConfigNode cluster must auto-elect Raft Leader"
    );

    // Register an IPv6 DataNode over `[::1]` Control RPC and allocate a DataPartition!
    let reg = ConfigControlClient::call_any(
        &seeds,
        &ConfigControlRequest::RegisterDataNode {
            location: DataNodeLocation {
                node_id: 101,
                client_rpc_ip: "::1".into(),
                client_rpc_port: 6667,
                internal_ip: "::1".into(),
                internal_port: 10730,
                mpp_port: 10740,
                data_consensus_port: 10760,
                schema_consensus_port: 10750,
            },
            cpu_cores: 4,
            max_memory_bytes: 2 * 1024 * 1024 * 1024,
        },
    )
    .await
    .unwrap();
    match reg {
        ConfigControlResponse::RegisteredDataNode { node_id, overview } => {
            assert_eq!(node_id, 101);
            assert_eq!(overview.data_nodes.len(), 1);
            assert_eq!(overview.data_nodes[0].location.internal_ip, "::1");
            assert_eq!(
                format_host_port(
                    &overview.data_nodes[0].location.internal_ip,
                    overview.data_nodes[0].location.data_consensus_port
                ),
                "[::1]:10760"
            );
        }
        other => panic!("unexpected IPv6 RegisterDataNode response: {other:?}"),
    }

    let part = ConfigControlClient::call_any(
        &seeds,
        &ConfigControlRequest::GetOrCreateDataPartition {
            database: "root.v6".into(),
            device_id: "root.v6.d1".into(),
            timestamp: 1000,
            replication_factor: 1,
        },
    )
    .await
    .unwrap();
    match part {
        ConfigControlResponse::Partition { region } => {
            assert_eq!(region.database, "root.v6");
            assert_eq!(region.data_node_ids, vec![101]);
        }
        other => panic!("unexpected IPv6 partition response: {other:?}"),
    }

    for (_, tx) in shutdowns {
        let _ = tx.send(true);
    }
}
