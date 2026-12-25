// Integration tests for M4.2:
// - ConfigNode port 10710 protocol multiplexing (JSON ConfigControlRequest + Framed Thrift IConfigNodeRPCService)
// - Non-leader Thrift TSStatus(400, redirectNode=TEndPoint) leader redirection
// - ClusterState snapshot persistence of `ai_nodes` and `models`
// - Active `getAIHeartbeat` liveness watchdog (Running -> Unknown on disconnect -> Running on recovery)

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{TcpListener as StdTcpListener, TcpStream as StdTcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::{parse_host_port, TSStatusCode};
use iotdb_confignode::{
    encode_command, spawn_confignode_background_tasks, AINodeLocation, ClusterCommand,
    ConfigControlClient, ConfigControlRequest, ConfigControlResponse, ConfigControlServer,
    ConfigNodeLocation, ConfigNodeStateMachine, DataNodeLocation, NodeManager, NodeStatus,
    PartitionManager, RegisteredModelInfo, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport};
use iotdb_thrift::ainode::{TaiHeartbeatReq, TaiHeartbeatResp};
use iotdb_thrift::common::{TNodeResource, TaiNodeConfiguration, TaiNodeLocation, TsStatus};
use iotdb_thrift::confignode::{
    TaiNodeConfigurationResp, TaiNodeRegisterReq, TaiNodeRegisterResp, TaiNodeRemoveReq,
    TaiNodeRestartReq, TaiNodeRestartResp,
};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::FastStr;
use tempfile::tempdir;
use tokio::net::TcpListener;

/// Helper: send one Framed Thrift Binary struct-arg RPC over an open TCP stream and decode reply.
fn thrift_call_struct<Req: Message, Resp: Message + Default>(
    stream: &mut StdTcpStream,
    method: &str,
    seq: i32,
    req: &Req,
) -> Resp {
    let mut payload = BytesMut::new();
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        oprot
            .write_message_begin(&TMessageIdentifier {
                name: FastStr::from(method.to_string()),
                message_type: TMessageType::Call,
                sequence_number: seq,
            })
            .unwrap();
        oprot
            .write_struct_begin(&TStructIdentifier { name: "args" })
            .unwrap();
        oprot.write_field_begin(TType::Struct, 1).unwrap();
        req.encode(&mut oprot).unwrap();
        oprot.write_field_end().unwrap();
        oprot.write_field_stop().unwrap();
        oprot.write_struct_end().unwrap();
        oprot.write_message_end().unwrap();
    }
    let mut frame = BytesMut::with_capacity(4 + payload.len());
    frame.put_i32(payload.len() as i32);
    frame.put_slice(&payload);
    stream.write_all(&frame).unwrap();
    stream.flush().unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let rlen = i32::from_be_bytes(len_buf) as usize;
    let mut rbody = vec![0u8; rlen];
    stream.read_exact(&mut rbody).unwrap();

    let mut raw = Bytes::from(rbody);
    let mut iprot = TBinaryProtocol::new(&mut raw, true);
    let msg = iprot.read_message_begin().unwrap();
    assert_eq!(msg.message_type, TMessageType::Reply);
    assert_eq!(msg.sequence_number, seq);
    iprot.read_struct_begin().unwrap();
    let mut resp = Resp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            resp = Resp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    resp
}

/// Helper: send Framed Thrift Binary `getAINodeConfiguration(i32)` over an open TCP stream.
fn thrift_call_get_ai_cfg(
    stream: &mut StdTcpStream,
    seq: i32,
    node_id: i32,
) -> TaiNodeConfigurationResp {
    let mut payload = BytesMut::new();
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        oprot
            .write_message_begin(&TMessageIdentifier {
                name: FastStr::from("getAINodeConfiguration"),
                message_type: TMessageType::Call,
                sequence_number: seq,
            })
            .unwrap();
        oprot
            .write_struct_begin(&TStructIdentifier { name: "args" })
            .unwrap();
        oprot.write_field_begin(TType::I32, 1).unwrap();
        oprot.write_i32(node_id).unwrap();
        oprot.write_field_end().unwrap();
        oprot.write_field_stop().unwrap();
        oprot.write_struct_end().unwrap();
        oprot.write_message_end().unwrap();
    }
    let mut frame = BytesMut::with_capacity(4 + payload.len());
    frame.put_i32(payload.len() as i32);
    frame.put_slice(&payload);
    stream.write_all(&frame).unwrap();
    stream.flush().unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).unwrap();
    let rlen = i32::from_be_bytes(len_buf) as usize;
    let mut rbody = vec![0u8; rlen];
    stream.read_exact(&mut rbody).unwrap();

    let mut raw = Bytes::from(rbody);
    let mut iprot = TBinaryProtocol::new(&mut raw, true);
    let msg = iprot.read_message_begin().unwrap();
    assert_eq!(msg.message_type, TMessageType::Reply);
    iprot.read_struct_begin().unwrap();
    let mut resp = TaiNodeConfigurationResp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            resp = TaiNodeConfigurationResp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    resp
}

/// Spawns a Mock Framed Thrift Binary `getAIHeartbeat` server that drops incoming connections
/// whenever `alive` is false, simulating a crashed/unreachable AINode without losing the port.
fn spawn_mock_ainode_heartbeat_server(
    alive: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
    hb_count: Arc<AtomicUsize>,
) -> (u16, std::thread::JoinHandle<()>) {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let handle = std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    if !alive.load(Ordering::Relaxed) {
                        drop(stream);
                        continue;
                    }
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                    let mut len_buf = [0u8; 4];
                    if stream.read_exact(&mut len_buf).is_err() {
                        continue;
                    }
                    let len = i32::from_be_bytes(len_buf) as usize;
                    if len == 0 || len > 1024 * 1024 {
                        continue;
                    }
                    let mut body = vec![0u8; len];
                    if stream.read_exact(&mut body).is_err() {
                        continue;
                    }
                    let mut raw = Bytes::from(body);
                    let mut iprot = TBinaryProtocol::new(&mut raw, true);
                    let Ok(msg) = iprot.read_message_begin() else {
                        continue;
                    };
                    if msg.name.as_str() != "getAIHeartbeat" {
                        continue;
                    }
                    let _ = iprot.read_struct_begin();
                    let mut ts = 0i64;
                    while let Ok(f) = iprot.read_field_begin() {
                        if f.field_type == TType::Stop {
                            break;
                        }
                        if matches!(f.id, Some(-1) | Some(1)) {
                            if let Ok(req) = TaiHeartbeatReq::decode(&mut iprot) {
                                ts = req.heartbeat_timestamp;
                            }
                        } else {
                            let _ = iprot.skip(f.field_type);
                        }
                        let _ = iprot.read_field_end();
                    }
                    let _ = iprot.read_struct_end();
                    let _ = iprot.read_message_end();
                    hb_count.fetch_add(1, Ordering::Relaxed);

                    let resp = TaiHeartbeatResp {
                        heartbeat_timestamp: ts,
                        status: FastStr::from("Running"),
                        status_reason: None,
                        ..Default::default()
                    };
                    let mut out = BytesMut::new();
                    {
                        let mut oprot = TBinaryProtocol::new(&mut out, true);
                        let _ = oprot.write_message_begin(&TMessageIdentifier {
                            name: FastStr::from("getAIHeartbeat"),
                            message_type: TMessageType::Reply,
                            sequence_number: msg.sequence_number,
                        });
                        let _ = oprot.write_struct_begin(&TStructIdentifier { name: "result" });
                        let _ = oprot.write_field_begin(TType::Struct, 0);
                        let _ = resp.encode(&mut oprot);
                        let _ = oprot.write_field_end();
                        let _ = oprot.write_field_stop();
                        let _ = oprot.write_struct_end();
                        let _ = oprot.write_message_end();
                    }
                    let mut frame = BytesMut::with_capacity(4 + out.len());
                    frame.put_i32(out.len() as i32);
                    frame.put_slice(&out);
                    let _ = stream.write_all(&frame);
                    let _ = stream.flush();
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(25));
                }
                Err(_) => break,
            }
        }
    });
    (port, handle)
}

#[test]
fn confignode_state_machine_persists_ainodes_and_models_across_snapshot() {
    let dir = tempdir().unwrap();
    let sm = ConfigNodeStateMachine::new("aiCluster");

    let reg_req = encode_command(&ClusterCommand::RegisterAINode {
        location: AINodeLocation {
            node_id: 0,
            internal_ip: "127.0.0.1".into(),
            internal_port: 10810,
        },
        cpu_cores: 8,
        max_memory_bytes: 16 * 1024 * 1024 * 1024,
    })
    .unwrap();
    let resp = sm.write(&reg_req).unwrap();
    let assigned_id = i32::from_be_bytes(resp.payload.unwrap().try_into().unwrap());
    assert!(assigned_id >= 1);

    let model_req = encode_command(&ClusterCommand::RegisterModel {
        model: RegisteredModelInfo {
            model_id: "my_custom_timer".into(),
            model_type: "USER_DEFINED".into(),
            category: "USER_DEFINED".into(),
            state: "ACTIVE".into(),
            uri: Some("file:///models/my_custom_timer".into()),
        },
    })
    .unwrap();
    sm.write(&model_req).unwrap();

    sm.take_snapshot(dir.path()).unwrap();
    assert!(dir.path().join("cluster_state.json").exists());

    let restored = ConfigNodeStateMachine::default();
    restored.load_snapshot(dir.path()).unwrap();
    assert_eq!(restored.list_ai_nodes().len(), 1);
    assert_eq!(restored.list_ai_nodes()[0].location.node_id, assigned_id);
    assert_eq!(restored.list_ai_nodes()[0].location.internal_port, 10810);
    assert_eq!(restored.list_models().len(), 1);
    assert_eq!(restored.list_models()[0].model_id, "my_custom_timer");
    assert_eq!(
        restored.list_models()[0].uri.as_deref(),
        Some("file:///models/my_custom_timer")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn confignode_10710_mux_json_and_thrift_with_redirect_and_watchdog() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    let mut raft_listeners = Vec::new();
    let mut ctrl_listeners = Vec::new();
    let mut raft_endpoints = BTreeMap::new();
    let mut ctrl_endpoints = BTreeMap::new();
    for id in 1..=3i32 {
        let rl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cl = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let r_ep = format!("127.0.0.1:{}", rl.local_addr().unwrap().port());
        let c_ep = format!("127.0.0.1:{}", cl.local_addr().unwrap().port());
        raft_endpoints.insert(id, r_ep);
        ctrl_endpoints.insert(id, c_ep);
        raft_listeners.push((id, rl));
        ctrl_listeners.push((id, cl));
    }

    let configured_cns: Vec<ConfigNodeLocation> = (1..=3i32)
        .map(|id| {
            let (host, c_port) = parse_host_port(&ctrl_endpoints[&id]).unwrap();
            let (_, r_port) = parse_host_port(&raft_endpoints[&id]).unwrap();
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
                dir.path().join(format!("cn_{id}")),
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
    let mut leader_id = None;
    for _ in 0..80 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview).await
        {
            if let Some(lid) = ov.leader_id {
                leader_id = Some(lid);
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    let leader_id = leader_id.expect("3-node ConfigNode cluster must elect a Leader");
    let follower_id = (1..=3i32).find(|&id| id != leader_id).unwrap();
    let leader_addr = ctrl_endpoints[&leader_id].clone();
    let follower_addr = ctrl_endpoints[&follower_id].clone();

    // Wait briefly so follower learns leader_id via AppendEntries.
    tokio::time::sleep(Duration::from_millis(400)).await;

    // 1. JSON control plane works on port 10710-equivalent.
    let dn_reg = ConfigControlClient::call_any(
        &seeds,
        &ConfigControlRequest::RegisterDataNode {
            location: DataNodeLocation {
                node_id: 101,
                client_rpc_ip: "127.0.0.1".into(),
                client_rpc_port: 6667,
                internal_ip: "127.0.0.1".into(),
                internal_port: 10730,
                mpp_port: 10740,
                data_consensus_port: 10760,
                schema_consensus_port: 10750,
            },
            cpu_cores: 4,
            max_memory_bytes: 4 * 1024 * 1024 * 1024,
        },
    )
    .await
    .unwrap();
    assert!(matches!(
        dn_reg,
        ConfigControlResponse::RegisteredDataNode { node_id: 101, .. }
    ));

    // 2. Start Mock AINode getAIHeartbeat server.
    let ai_alive = Arc::new(AtomicBool::new(true));
    let ai_stop = Arc::new(AtomicBool::new(false));
    let hb_count = Arc::new(AtomicUsize::new(0));
    let (ai_port, ai_handle) = spawn_mock_ainode_heartbeat_server(
        Arc::clone(&ai_alive),
        Arc::clone(&ai_stop),
        Arc::clone(&hb_count),
    );

    let reg_req = TaiNodeRegisterReq {
        cluster_name: FastStr::from("defaultCluster"),
        ai_node_configuration: TaiNodeConfiguration {
            location: TaiNodeLocation {
                ai_node_id: 0,
                internal_end_point: iotdb_thrift::common::TEndPoint {
                    ip: FastStr::from("127.0.0.1"),
                    port: ai_port as i32,
                },
            },
            resource: TNodeResource {
                cpu_core_num: 4,
                max_memory: 8 * 1024 * 1024 * 1024,
            },
        },
        version_info: Default::default(),
    };

    // 3. Framed Thrift `registerAINode` sent to FOLLOWER on the SAME control port returns
    //    TSStatus(400, redirectNode=TEndPoint(leader)).
    let follower_addr_clone = follower_addr.clone();
    let reg_req_clone = reg_req.clone();
    let follower_resp: TaiNodeRegisterResp = tokio::task::spawn_blocking(move || {
        let mut s = StdTcpStream::connect(&follower_addr_clone).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        thrift_call_struct(&mut s, "registerAINode", 1, &reg_req_clone)
    })
    .await
    .unwrap();
    assert_eq!(
        follower_resp.status.code,
        TSStatusCode::RedirectionRecommend.code()
    );
    let redir = follower_resp
        .status
        .redirect_node
        .expect("follower must populate redirectNode");
    let redirected_addr = format!("{}:{}", redir.ip, redir.port);
    assert_eq!(redirected_addr, leader_addr);

    // 4. Follow redirect to LEADER over one persistent Framed Thrift connection:
    //    call `registerAINode` then `getAINodeConfiguration` on the SAME socket!
    let leader_addr_clone = leader_addr.clone();
    let (assigned_ai_id, cfg_resp) = tokio::task::spawn_blocking(move || {
        let mut s = StdTcpStream::connect(&leader_addr_clone).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let r: TaiNodeRegisterResp = thrift_call_struct(&mut s, "registerAINode", 2, &reg_req);
        assert_eq!(r.status.code, TSStatusCode::SuccessStatus.code());
        let aid = r.ai_node_id.expect("leader must assign aiNodeId");
        assert!(!r.config_node_list.is_empty());

        let cfg = thrift_call_get_ai_cfg(&mut s, 3, aid);
        assert_eq!(cfg.status.code, TSStatusCode::SuccessStatus.code());
        (aid, cfg)
    })
    .await
    .unwrap();
    let cfg_map = cfg_resp.ai_node_configuration_map.unwrap();
    assert_eq!(
        cfg_map[&assigned_ai_id].location.internal_end_point.port,
        ai_port as i32
    );

    // 5. JSON `GetClusterOverview` on the SAME port immediately observes both DN + AINode.
    let ov = match ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview)
        .await
        .unwrap()
    {
        ConfigControlResponse::Overview(ov) => ov,
        other => panic!("unexpected overview: {other:?}"),
    };
    assert_eq!(ov.data_nodes.len(), 1);
    assert_eq!(ov.ai_nodes.len(), 1);
    assert_eq!(ov.ai_nodes[0].location.node_id, assigned_ai_id);
    assert_eq!(ov.ai_nodes[0].status, NodeStatus::Running);

    // JSON model metadata registration & drop on same port.
    assert!(matches!(
        ConfigControlClient::call_any(
            &seeds,
            &ConfigControlRequest::RegisterModel {
                model: RegisteredModelInfo {
                    model_id: "timer_custom".into(),
                    model_type: "USER_DEFINED".into(),
                    category: "USER_DEFINED".into(),
                    state: "ACTIVE".into(),
                    uri: Some("file:///tmp/m".into()),
                },
            },
        )
        .await
        .unwrap(),
        ConfigControlResponse::Ok
    ));
    let ov_m =
        match ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    assert_eq!(ov_m.models.len(), 1);
    assert_eq!(ov_m.models[0].model_id, "timer_custom");

    // 6. Wait for Leader's active `getAIHeartbeat` watchdog to probe Mock AINode while alive.
    for _ in 0..30 {
        if hb_count.load(Ordering::Relaxed) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        hb_count.load(Ordering::Relaxed) >= 1,
        "Leader watchdog must actively probe registered AINode with getAIHeartbeat"
    );

    // 7. Simulate AINode outage -> watchdog must flip status to Unknown after ~3s!
    ai_alive.store(false, Ordering::Relaxed);
    let mut marked_unknown = false;
    for _ in 0..60 {
        if let Ok(ConfigControlResponse::Overview(ov)) =
            ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview).await
        {
            if ov
                .ai_nodes
                .iter()
                .any(|a| a.location.node_id == assigned_ai_id && a.status == NodeStatus::Unknown)
            {
                marked_unknown = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(
        marked_unknown,
        "Unreachable AINode must be marked Unknown by ConfigNode Leader watchdog"
    );

    // 8. Bring AINode back online + also exercise Thrift `restartAINode` -> returns to Running!
    ai_alive.store(true, Ordering::Relaxed);
    let leader_addr_restart = leader_addr.clone();
    let restart_resp: TaiNodeRestartResp = tokio::task::spawn_blocking(move || {
        let mut s = StdTcpStream::connect(&leader_addr_restart).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let req = TaiNodeRestartReq {
            cluster_name: FastStr::from("defaultCluster"),
            ai_node_configuration: TaiNodeConfiguration {
                location: TaiNodeLocation {
                    ai_node_id: assigned_ai_id,
                    internal_end_point: iotdb_thrift::common::TEndPoint {
                        ip: FastStr::from("127.0.0.1"),
                        port: ai_port as i32,
                    },
                },
                resource: TNodeResource {
                    cpu_core_num: 4,
                    max_memory: 8 * 1024 * 1024 * 1024,
                },
            },
            ..Default::default()
        };
        thrift_call_struct(&mut s, "restartAINode", 4, &req)
    })
    .await
    .unwrap();
    assert_eq!(restart_resp.status.code, TSStatusCode::SuccessStatus.code());

    let ov_back =
        match ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    assert_eq!(ov_back.ai_nodes[0].status, NodeStatus::Running);

    // 9. Remove AINode via Thrift `removeAINode` on Leader -> ai_nodes becomes empty.
    let leader_addr_rm = leader_addr.clone();
    let rm_status: TsStatus = tokio::task::spawn_blocking(move || {
        let mut s = StdTcpStream::connect(&leader_addr_rm).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let req = TaiNodeRemoveReq {
            ai_node_location: Some(TaiNodeLocation {
                ai_node_id: assigned_ai_id,
                internal_end_point: iotdb_thrift::common::TEndPoint {
                    ip: FastStr::from("127.0.0.1"),
                    port: ai_port as i32,
                },
            }),
        };
        thrift_call_struct(&mut s, "removeAINode", 5, &req)
    })
    .await
    .unwrap();
    assert_eq!(rm_status.code, TSStatusCode::SuccessStatus.code());

    let ov_empty =
        match ConfigControlClient::call_any(&seeds, &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    assert!(ov_empty.ai_nodes.is_empty());

    // Shutdown cleanly.
    ai_stop.store(true, Ordering::Relaxed);
    let _ = ai_handle.join();
    for tx in shutdowns.values() {
        let _ = tx.send(true);
    }
}
