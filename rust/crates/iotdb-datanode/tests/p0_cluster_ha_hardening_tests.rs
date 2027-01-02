// Prompt 4 P0 Cluster & Distributed HA Hardening Acceptance Tests:
// 1. ConfigNode Leader switchover grace window (fresh Leader does not falsely mark Running DNs
//    Unknown before receiving their first heartbeat) + strict RF enforcement (no silent RF=1).
// 2. 3C3D cluster routing for MQTT broker ingestion, native Thrift `createTimeseries` &
//    `deleteData`, Tree SQL `DELETE` & RBAC `CREATE USER`, and `--write-consistency quorum` RPO=0.
// 3. Distributed Tree `SELECT` returns an explicit non-200 error (never silently drops shards)
//    when all replicas of a required DataRegion shard are unreachable.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    DataNodeLocation, NodeManager, NodeStatus, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, InMemoryRaftRouter, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport,
};
use iotdb_datanode::{
    spawn_datanode_cluster_loop, ClientRpcServer, ClusterPartitionCache, ClusterRuntime,
    DataNodeInternalRpcServer, DataRegionConsensusManager, MqttBrokerServer, RestServer,
    WriteConsistency,
};
use iotdb_thrift::client::{
    TsCreateTimeseriesReq, TsDeleteDataReq, TsOpenSessionReq, TsOpenSessionResp, TsProtocolVersion,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::AHashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};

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

fn encode_mqtt_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn encode_remaining_len(out: &mut Vec<u8>, mut len: usize) {
    loop {
        let mut byte = (len % 128) as u8;
        len /= 128;
        if len > 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if len == 0 {
            break;
        }
    }
}

fn build_mqtt_connect(client_id: &str, user: &str, pass: &str) -> Vec<u8> {
    let mut body = Vec::new();
    encode_mqtt_str(&mut body, "MQTT");
    body.push(4);
    body.push(0xC2);
    body.extend_from_slice(&60u16.to_be_bytes());
    encode_mqtt_str(&mut body, client_id);
    encode_mqtt_str(&mut body, user);
    encode_mqtt_str(&mut body, pass);
    let mut pkt = vec![0x10];
    encode_remaining_len(&mut pkt, body.len());
    pkt.extend_from_slice(&body);
    pkt
}

fn build_mqtt_publish_qos1(topic: &str, packet_id: u16, payload: &[u8]) -> Vec<u8> {
    let mut body = Vec::new();
    encode_mqtt_str(&mut body, topic);
    body.extend_from_slice(&packet_id.to_be_bytes());
    body.extend_from_slice(payload);
    let mut pkt = vec![0x32];
    encode_remaining_len(&mut pkt, body.len());
    pkt.extend_from_slice(&body);
    pkt
}

async fn send_thrift_frame(stream: &mut TcpStream, payload: &[u8]) -> Bytes {
    let mut framed = BytesMut::with_capacity(4 + payload.len());
    framed.put_u32(payload.len() as u32);
    framed.put_slice(payload);
    stream.write_all(&framed).await.unwrap();
    stream.flush().await.unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut resp = vec![0u8; len];
    stream.read_exact(&mut resp).await.unwrap();
    Bytes::from(resp)
}

fn encode_call_binary<T: Message>(method: &str, seq_id: i32, arg: &T) -> Bytes {
    let mut buf = BytesMut::new();
    let mut oprot = TBinaryProtocol::new(&mut buf, true);
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq_id,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    oprot.write_field_begin(TType::Struct, 1).unwrap();
    arg.encode(&mut oprot).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
    buf.freeze()
}

fn decode_reply_binary<T: Message + Default>(mut bytes: Bytes) -> T {
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let _msg = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut val = T::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            val = T::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    val
}

async fn rpc_call_binary<Req: Message, Resp: Message + Default>(
    stream: &mut TcpStream,
    method: &str,
    seq: i32,
    req: &Req,
) -> Resp {
    let reply = send_thrift_frame(stream, &encode_call_binary(method, seq, req)).await;
    decode_reply_binary(reply)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn confignode_leader_switchover_grace_window_and_strict_rf_rejection() {
    let dir = tempfile::tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(ConfigNodeStateMachine::default());
    let raft = Arc::new(
        RaftNode::open(
            1,
            gid,
            dir.path().join("cn1"),
            members,
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            Arc::clone(&router) as _,
        )
        .unwrap(),
    );
    router.register(Arc::clone(&raft));
    assert!(raft.campaign().unwrap());

    let nm = Arc::new(NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 500));
    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));

    // Register 1 DataNode.
    let dn_id = 101;
    nm.register_data_node(
        DataNodeLocation {
            node_id: dn_id,
            client_rpc_ip: "127.0.0.1".into(),
            internal_ip: "127.0.0.1".into(),
            client_rpc_port: 16667,
            internal_port: 10730,
            mpp_port: 10740,
            schema_consensus_port: 10750,
            data_consensus_port: 10760,
        },
        4,
        1024 * 1024 * 1024,
        10_000,
    )
    .unwrap();
    let get_dn_status = |id: i32| {
        sm.list_data_nodes()
            .into_iter()
            .find(|d| d.location.node_id == id)
            .unwrap()
            .status
    };

    // Simulate a newly elected Leader whose `heartbeats` map is fresh/empty by building a second
    // NodeManager over the same Raft + StateMachine and immediately calling `check_liveness`.
    let fresh_leader_nm = NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 500);
    let marked = fresh_leader_nm.check_liveness(10_000).unwrap();
    assert!(
        marked.is_empty(),
        "freshly promoted leader must grant grace window instead of marking Running DN Unknown"
    );
    assert_eq!(get_dn_status(dn_id), NodeStatus::Running);

    // If still no heartbeat arrives AFTER the grace window expires, DN is marked Unknown.
    let marked_after = fresh_leader_nm.check_liveness(11_000).unwrap();
    assert_eq!(marked_after, vec![dn_id]);
    assert_eq!(get_dn_status(dn_id), NodeStatus::Unknown);

    // Restore DN to Running via heartbeat, then test strict RF enforcement via ConfigControlServer.
    fresh_leader_nm.record_heartbeat(dn_id, 11_100).unwrap();
    assert_eq!(get_dn_status(dn_id), NodeStatus::Running);

    let ctrl_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctrl_addr = ctrl_l.local_addr().unwrap().to_string();
    let mut ctrl_addrs = BTreeMap::new();
    ctrl_addrs.insert(1, ctrl_addr.clone());
    let ctrl = Arc::new(ConfigControlServer::new(
        1,
        Arc::clone(&raft),
        Arc::clone(&sm),
        nm,
        pm,
        ctrl_addrs,
    ));
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h = tokio::spawn(Arc::clone(&ctrl).serve(ctrl_l, rx));

    // Request RF=3 partition when only 1 Running DN exists -> must NOT silently downgrade to RF=1!
    let resp = ConfigControlClient::call_any(
        &[ctrl_addr],
        &ConfigControlRequest::GetOrCreateDataPartition {
            database: "root.strict_rf".into(),
            device_id: "root.strict_rf.d1".into(),
            timestamp: 1000,
            replication_factor: 3,
        },
    )
    .await
    .unwrap();
    match resp {
        ConfigControlResponse::Error { code, message } => {
            assert_eq!(
                code,
                TSStatusCode::NoEnoughDataNode.code(),
                "expected NoEnoughDataNode, got code={code} msg={message}"
            );
        }
        other => panic!("RF=3 with only 1 DN must fail with NoEnoughDataNode, got {other:?}"),
    }

    let _ = tx.send(true);
    let _ = h.await;
}

struct FullDataNode {
    rest_addr: SocketAddr,
    rpc_addr: SocketAddr,
    mqtt_addr: SocketAddr,
    server: Arc<ClientRpcServer>,
    shutdown: tokio::sync::watch::Sender<bool>,
    handles: Vec<JoinHandle<()>>,
}

impl FullDataNode {
    async fn start(
        dn_id: i32,
        dn_dir: PathBuf,
        seed_list: Vec<String>,
        rf: usize,
        consistency: WriteConsistency,
    ) -> Self {
        let srv = Arc::new(ClientRpcServer::open(&dn_dir).unwrap());
        let cache = Arc::new(ClusterPartitionCache::new());

        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let rpc_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc_addr = rpc_l.local_addr().unwrap();
        let mqtt_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mqtt_addr = mqtt_l.local_addr().unwrap();
        let int_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let int_port = int_l.local_addr().unwrap().port();
        let iot_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let iot_port = iot_l.local_addr().unwrap().port();

        let runtime = Arc::new(
            ClusterRuntime::new(
                dn_id,
                seed_list,
                "127.0.0.1".to_string(),
                rpc_addr.port(),
                int_port,
                rf,
                dn_dir.clone(),
                Arc::clone(&cache),
            )
            .with_data_consensus_port(iot_port)
            .with_write_consistency(consistency),
        );
        let consensus = DataRegionConsensusManager::new(
            runtime.node_id(),
            dn_dir,
            Arc::clone(&srv),
            Arc::clone(&cache),
        );
        consensus.set_write_consistency(consistency);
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
        let h_rpc = tokio::spawn({
            let srv = Arc::clone(&srv);
            let rx = rx.clone();
            async move {
                let _ = srv.serve_with_tls(rpc_l, None, rx).await;
            }
        });
        let mqtt_srv = Arc::new(MqttBrokerServer::new(Arc::clone(&srv)));
        let h_mqtt = tokio::spawn({
            let rx = rx.clone();
            async move {
                let _ = mqtt_srv.serve(mqtt_l, rx).await;
            }
        });
        let h_loop = spawn_datanode_cluster_loop(runtime, rx);

        Self {
            rest_addr,
            rpc_addr,
            mqtt_addr,
            server: srv,
            shutdown: tx,
            handles: vec![h_int, h_iot, h_rest, h_rpc, h_mqtt, h_loop],
        }
    }

    async fn stop(self) {
        let _ = self.shutdown.send(true);
        for h in self.handles {
            let _ = tokio::time::timeout(Duration::from_secs(3), h).await;
        }
    }
}

async fn boot_3cn(
    dir: &std::path::Path,
) -> (Vec<String>, BTreeMap<i32, tokio::sync::watch::Sender<bool>>) {
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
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
    for ((id, rl), (_, cl)) in raft_listeners.into_iter().zip(ctrl_listeners) {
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
                dir.join(format!("cn{id}")),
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
    assert!(elected, "3CN cluster failed to elect a leader");
    (seed_list, cn_shutdowns)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_3c3d_mqtt_thrift_ddl_delete_rbac_and_quorum_rpo0() {
    let dir = tempfile::tempdir().unwrap();
    let (seed_list, cn_shutdowns) = boot_3cn(dir.path()).await;

    let dn1 = FullDataNode::start(
        101,
        dir.path().join("dn101"),
        seed_list.clone(),
        3,
        WriteConsistency::Quorum,
    )
    .await;
    let dn2 = FullDataNode::start(
        102,
        dir.path().join("dn102"),
        seed_list.clone(),
        3,
        WriteConsistency::Quorum,
    )
    .await;
    let dn3 = FullDataNode::start(
        103,
        dir.path().join("dn103"),
        seed_list.clone(),
        3,
        WriteConsistency::Quorum,
    )
    .await;

    // Wait for all 3 DNs to register.
    let mut ready = false;
    for _ in 0..50 {
        let res = rest_post(dn1.rest_addr, "/rest/v2/query", r#"{"sql":"SHOW CLUSTER"}"#).await;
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

    // 1. MQTT publish into DN101 -> queryable from DN103!
    {
        let mut s = TcpStream::connect(dn1.mqtt_addr).await.unwrap();
        s.write_all(&build_mqtt_connect("p4_mqtt", "root", "root"))
            .await
            .unwrap();
        let mut ack = [0u8; 4];
        s.read_exact(&mut ack).await.unwrap();
        assert_eq!(ack, [0x20, 0x02, 0x00, 0x00]);

        let payload = br#"{"device":"root.p4mqtt.d1","timestamp":1000,"measurements":["temp"],"values":[31.5]}"#;
        s.write_all(&build_mqtt_publish_qos1("root.p4mqtt.d1", 1, payload))
            .await
            .unwrap();
        let mut puback = [0u8; 4];
        s.read_exact(&mut puback).await.unwrap();
        assert_eq!(puback, [0x40, 0x02, 0x00, 0x01]);
    }
    let q_mqtt = rest_post(
        dn3.rest_addr,
        "/rest/v2/query",
        r#"{"sql":"SELECT temp FROM root.p4mqtt.d1"}"#,
    )
    .await;
    assert_eq!(
        q_mqtt["timestamps"],
        serde_json::json!([1000]),
        "MQTT write on DN101 must replicate and be queryable on DN103: {q_mqtt}"
    );

    // 2. Native Thrift `createTimeseries` on DN101 -> visible on DN103, and `deleteData` on DN102
    //    deletes points on DN103!
    let cdb = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"CREATE DATABASE root.p4t"}"#,
    )
    .await;
    assert_eq!(cdb["code"], 200, "CREATE DATABASE root.p4t failed: {cdb}");

    let mut t1 = TcpStream::connect(dn1.rpc_addr).await.unwrap();
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), "tree".into());
    let open1: TsOpenSessionResp = rpc_call_binary(
        &mut t1,
        "openSession",
        1,
        &TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: "root".into(),
            password: Some("root".into()),
            configuration: Some(cfg.clone()),
        },
    )
    .await;
    assert_eq!(open1.status.code, 200);
    let sid1 = open1.session_id.unwrap();

    let create_st: TsStatus = rpc_call_binary(
        &mut t1,
        "createTimeseries",
        2,
        &TsCreateTimeseriesReq {
            session_id: sid1,
            path: "root.p4t.d1.val".into(),
            data_type: TSDataType::Int32 as i32,
            encoding: TSEncoding::Plain as i32,
            compressor: CompressionType::Snappy as i32,
            props: None,
            tags: None,
            attributes: None,
            measurement_alias: None,
        },
    )
    .await;
    assert_eq!(
        create_st.code, 200,
        "createTimeseries failed: {create_st:?}"
    );

    // Wait briefly for schema consensus sync to DN103 and verify DN103 has the timeseries.
    let mut ts_visible = false;
    let check_path = iotdb_common::PartialPath::parse("root.p4t.d1.val").unwrap();
    for _ in 0..30 {
        if dn3
            .server
            .tree_schema
            .count_timeseries(&check_path, false, None)
            .unwrap_or(0)
            > 0
        {
            ts_visible = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        ts_visible,
        "native Thrift createTimeseries on DN101 must propagate to DN103"
    );

    // Insert 3 points via DN101, then delete [1000, 2000] via native Thrift `deleteData` on DN102!
    let ins = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"INSERT INTO root.p4t.d1(timestamp, val) VALUES (1000, 10), (2000, 20), (3000, 30)"}"#,
    )
    .await;
    assert_eq!(ins["code"], 200, "insert failed: {ins}");

    let mut t2 = TcpStream::connect(dn2.rpc_addr).await.unwrap();
    let open2: TsOpenSessionResp = rpc_call_binary(
        &mut t2,
        "openSession",
        1,
        &TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: "root".into(),
            password: Some("root".into()),
            configuration: Some(cfg),
        },
    )
    .await;
    let sid2 = open2.session_id.unwrap();
    let del_st: TsStatus = rpc_call_binary(
        &mut t2,
        "deleteData",
        2,
        &TsDeleteDataReq {
            session_id: sid2,
            paths: vec!["root.p4t.d1.val".into()],
            start_time: 1000,
            end_time: 2000,
        },
    )
    .await;
    assert_eq!(del_st.code, 200, "Thrift deleteData failed: {del_st:?}");

    let q_after_thrift_del = rest_post(
        dn3.rest_addr,
        "/rest/v2/query",
        r#"{"sql":"SELECT val FROM root.p4t.d1"}"#,
    )
    .await;
    assert_eq!(
        q_after_thrift_del["timestamps"],
        serde_json::json!([3000]),
        "Thrift deleteData on DN102 must delete 1000..=2000 across cluster: {q_after_thrift_del}"
    );

    // 3. Tree SQL `DELETE` on DN101 removes ts=3000 on DN103!
    let sql_del = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"DELETE FROM root.p4t.d1.val WHERE time <= 3000"}"#,
    )
    .await;
    assert_eq!(sql_del["code"], 200, "Tree SQL DELETE failed: {sql_del}");
    let q_after_sql_del = rest_post(
        dn3.rest_addr,
        "/rest/v2/query",
        r#"{"sql":"SELECT val FROM root.p4t.d1"}"#,
    )
    .await;
    assert_eq!(
        q_after_sql_del["timestamps"],
        serde_json::json!([]),
        "Tree SQL DELETE on DN101 must replicate to DN103: {q_after_sql_del}"
    );

    // 4. Tree RBAC `CREATE USER` on DN101 propagates to DN103!
    let create_user = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"CREATE USER alice 'Secret123!'"}"#,
    )
    .await;
    assert_eq!(
        create_user["code"], 200,
        "CREATE USER failed: {create_user}"
    );
    let mut alice_synced = false;
    for _ in 0..30 {
        if dn3.server.auth.authenticate("alice", "Secret123!").is_ok() {
            alice_synced = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        alice_synced,
        "CREATE USER on DN101 must replicate to DN103 auth catalog"
    );

    // 5. RPO=0 `--write-consistency quorum`: shut down DN102 & DN103 (only 1/3 replicas alive),
    //    so a write via DN101 MUST FAIL instead of silently committing locally!
    dn2.stop().await;
    dn3.stop().await;
    let quorum_fail = rest_post(
        dn1.rest_addr,
        "/rest/v2/nonQuery",
        r#"{"sql":"INSERT INTO root.p4t.d1(timestamp, val) VALUES (9000, 999)"}"#,
    )
    .await;
    assert_ne!(
        quorum_fail["code"], 200,
        "with WriteConsistency::Quorum and only 1/3 replicas alive, write MUST fail: {quorum_fail}"
    );

    dn1.stop().await;
    for (_, tx) in cn_shutdowns {
        let _ = tx.send(true);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_tree_query_returns_error_when_shard_replicas_unreachable() {
    let dir = tempfile::tempdir().unwrap();
    let (seed_list, cn_shutdowns) = boot_3cn(dir.path()).await;

    // 2 DNs with RF=1 so each DataRegion has a single replica on either DN101 or DN102.
    let dn1 = FullDataNode::start(
        101,
        dir.path().join("dn101"),
        seed_list.clone(),
        1,
        WriteConsistency::Local,
    )
    .await;
    let dn2 = FullDataNode::start(
        102,
        dir.path().join("dn102"),
        seed_list.clone(),
        1,
        WriteConsistency::Local,
    )
    .await;

    let mut ready = false;
    for _ in 0..50 {
        let res = rest_post(dn1.rest_addr, "/rest/v2/query", r#"{"sql":"SHOW CLUSTER"}"#).await;
        if let Some(types) = res
            .get("values")
            .and_then(|v| v.get(1))
            .and_then(|v| v.as_array())
        {
            if types.len() == 5 {
                ready = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    assert!(ready, "3C2D cluster did not reach 5 Running nodes");

    // Write across multiple databases until at least one DB's RF=1 DataRegion is placed on DN102.
    let mut remote_db: Option<String> = None;
    for idx in 0..8 {
        let db = format!("root.sharderr{idx}");
        let w = rest_post(
            dn1.rest_addr,
            "/rest/v2/nonQuery",
            &format!(
                r#"{{"sql":"INSERT INTO {db}.d1(timestamp, s1) VALUES (1000, {})"}}"#,
                idx + 1
            ),
        )
        .await;
        assert_eq!(w["code"], 200, "write to {db} failed: {w}");
        let ov =
            ConfigControlClient::call_any(&seed_list, &ConfigControlRequest::GetClusterOverview)
                .await
                .unwrap();
        if let ConfigControlResponse::Overview(ov) = ov {
            if ov
                .regions
                .iter()
                .any(|r| r.database == db && r.data_node_ids == vec![102])
            {
                remote_db = Some(db);
                break;
            }
        }
    }
    let remote_db = remote_db.expect("expected at least one RF=1 DataRegion placed on DN102");

    // Confirm query succeeds while DN102 is up.
    let ok_q = rest_post(
        dn1.rest_addr,
        "/rest/v2/query",
        &format!(r#"{{"sql":"SELECT s1 FROM {remote_db}.d1"}}"#),
    )
    .await;
    assert_eq!(ok_q["timestamps"], serde_json::json!([1000]), "{ok_q}");

    // Now stop DN102 so the sole replica of `remote_db` is unreachable!
    dn2.stop().await;

    // Querying from DN101 MUST return an explicit non-200 error (never silent empty 200).
    let err_q = rest_post(
        dn1.rest_addr,
        "/rest/v2/query",
        &format!(r#"{{"sql":"SELECT s1 FROM {remote_db}.d1"}}"#),
    )
    .await;
    assert_ne!(
        err_q["code"], 200,
        "query targeting unreachable shard must return explicit error, not silent empty 200: {err_q}"
    );

    dn1.stop().await;
    for (_, tx) in cn_shutdowns {
        let _ = tx.send(true);
    }
}
