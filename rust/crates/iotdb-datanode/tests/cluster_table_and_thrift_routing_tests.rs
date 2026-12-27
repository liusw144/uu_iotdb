// End-to-end 3C3D verification for M1.1:
// 1. Table REST (`/rest/table/v1/nonQuery` + `/rest/table/v1/query`) DDL broadcast,
//    partitioned DML replication, cross-node SELECT/AVG/SHOW DEVICES routing.
// 2. Thrift Binary & Compact RPC (both Table & Tree dialects):
//    `executeStatementV2`, `insertTablet` (Tree & Table `write_to_table=true`),
//    `insertRecord`, `insertStringRecord`, and `SHOW CLUSTER`.
// 3. DataNode failure failover: shutting down DN102 leaves Table REST & Thrift writes/queries
//    serving full data from surviving replicas with zero data loss.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_confignode::{
    spawn_confignode_background_tasks, ConfigControlClient, ConfigControlRequest,
    ConfigControlResponse, ConfigControlServer, ConfigNodeLocation, ConfigNodeStateMachine,
    NodeManager, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftServer, TcpRaftTransport};
use iotdb_datanode::{
    encode_record_values_buffer, encode_tablet_column, spawn_datanode_cluster_loop,
    ClientRpcServer, ClusterPartitionCache, ClusterRuntime, CompactInputProtocol,
    DataNodeInternalRpcServer, RestServer, TsBlock,
};
use iotdb_thrift::client::{
    TsExecuteStatementReq, TsExecuteStatementResp, TsInsertRecordReq, TsInsertStringRecordReq,
    TsInsertTabletReq, TsOpenSessionReq, TsOpenSessionResp, TsProtocolVersion,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::AHashMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;

async fn rest_post(addr: std::net::SocketAddr, path: &str, body: &str) -> serde_json::Value {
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

async fn send_frame(stream: &mut TcpStream, payload: &[u8]) -> Bytes {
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

fn encode_call_compact<T: Message>(method: &str, seq_id: i32, arg: &T) -> Bytes {
    let mut buf = BytesMut::new();
    let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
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

fn decode_reply_compact<T: Message + Default>(mut bytes: Bytes) -> T {
    let mut iprot = CompactInputProtocol::new(&mut bytes);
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
    let reply = send_frame(stream, &encode_call_binary(method, seq, req)).await;
    decode_reply_binary(reply)
}

async fn rpc_call_compact<Req: Message, Resp: Message + Default>(
    stream: &mut TcpStream,
    method: &str,
    seq: i32,
    req: &Req,
) -> Resp {
    let reply = send_frame(stream, &encode_call_compact(method, seq, req)).await;
    decode_reply_compact(reply)
}

fn open_session_req(dialect: &str, db: Option<&str>) -> TsOpenSessionReq {
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), dialect.to_string().into());
    if let Some(d) = db {
        cfg.insert("db".into(), d.to_string().into());
    }
    TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "UTC".into(),
        username: "root".into(),
        password: Some("root".into()),
        configuration: Some(cfg),
    }
}

fn decode_tsblocks(resp: &TsExecuteStatementResp) -> Vec<TsBlock> {
    resp.query_result
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|b| TsBlock::deserialize_from_bytes(b.as_ref()).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_3c3d_table_rest_and_thrift_binary_compact_routing_with_failover() {
    let dir = tempfile::tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();

    // 1. Boot 3 ConfigNodes.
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
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(elected, "ConfigNode cluster failed to elect a Leader");

    // 2. Boot 3 DataNodes with REST + Thrift RPC + Internal RPC + ClusterRuntime (rf=2).
    let mut dn_rest_addrs = BTreeMap::new();
    let mut dn_rpc_addrs = BTreeMap::new();
    let mut dn_shutdowns = BTreeMap::new();
    for idx in 1..=3i32 {
        let dn_id = 100 + idx;
        let dn_dir = dir.path().join(format!("dn{idx}"));
        let srv = Arc::new(ClientRpcServer::open(&dn_dir).unwrap());
        let cache = Arc::new(ClusterPartitionCache::new());

        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let rpc_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc_addr = rpc_l.local_addr().unwrap();
        let int_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let int_port = int_l.local_addr().unwrap().port();

        let runtime = Arc::new(ClusterRuntime::new(
            dn_id,
            seed_list.clone(),
            "127.0.0.1".to_string(),
            rpc_addr.port(),
            int_port,
            2, // rf=2 across 3 DataNodes
            dn_dir,
            Arc::clone(&cache),
        ));
        *srv.cluster.write() = Some(Arc::clone(&runtime));

        let (tx, rx) = tokio::sync::watch::channel(false);
        let internal_srv = Arc::new(DataNodeInternalRpcServer::new(Arc::clone(&srv), cache));
        tokio::spawn(internal_srv.serve(int_l, rx.clone()));
        tokio::spawn(Arc::clone(&srv).serve(rpc_l, rx.clone()));
        tokio::spawn(Arc::new(RestServer::new(Arc::clone(&srv))).serve(rest_l, rx.clone()));
        spawn_datanode_cluster_loop(runtime, rx.clone());

        dn_rest_addrs.insert(dn_id, rest_addr);
        dn_rpc_addrs.insert(dn_id, rpc_addr);
        dn_shutdowns.insert(dn_id, tx);
    }

    // Wait until all 6 nodes (3CN + 3DN) are Running.
    let mut ready = false;
    for _ in 0..50 {
        let res = rest_post(
            dn_rest_addrs[&101],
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
    assert!(ready, "3C3D cluster did not reach 6 Running nodes in time");

    // 3. Table REST DDL on DN101, Table REST INSERT on DN102, Table REST SELECT/SHOW DEVICES on DN103.
    let r = rest_post(
        dn_rest_addrs[&101],
        "/rest/table/v1/nonQuery",
        r#"{"sql":"CREATE DATABASE factory"}"#,
    )
    .await;
    assert_eq!(r["code"], 200, "CREATE DATABASE failed: {r}");

    let r = rest_post(
        dn_rest_addrs[&101],
        "/rest/table/v1/nonQuery",
        r#"{"database":"factory","sql":"CREATE TABLE sensors (time TIMESTAMP TIME, device STRING TAG, temp DOUBLE FIELD)"}"#,
    )
    .await;
    assert_eq!(r["code"], 200, "CREATE TABLE failed: {r}");

    let r = rest_post(
        dn_rest_addrs[&102],
        "/rest/table/v1/nonQuery",
        r#"{"database":"factory","sql":"INSERT INTO sensors (time, device, temp) VALUES (1000, 'd1', 21.5)"}"#,
    )
    .await;
    assert_eq!(r["code"], 200, "INSERT 1 via DN102 failed: {r}");

    let r = rest_post(
        dn_rest_addrs[&102],
        "/rest/table/v1/nonQuery",
        r#"{"sql":"INSERT INTO factory.sensors (time, device, temp) VALUES (2000, 'd2', 22.5)"}"#,
    )
    .await;
    assert_eq!(r["code"], 200, "INSERT 2 via DN102 failed: {r}");

    let q = rest_post(
        dn_rest_addrs[&103],
        "/rest/table/v1/query",
        r#"{"database":"factory","sql":"SELECT device, temp FROM sensors ORDER BY time"}"#,
    )
    .await;
    assert_eq!(
        q["dataset"],
        serde_json::json!([["d1", 21.5], ["d2", 22.5]]),
        "DN103 Table REST SELECT mismatch: {q}"
    );

    let devs = rest_post(
        dn_rest_addrs[&103],
        "/rest/table/v1/query",
        r#"{"database":"factory","sql":"SHOW DEVICES FROM sensors"}"#,
    )
    .await;
    assert_eq!(
        devs["dataset"].as_array().map(|a| a.len()),
        Some(2),
        "DN103 SHOW DEVICES mismatch: {devs}"
    );

    // 4. Thrift Binary Table `insertTablet(write_to_table=true)` on DN101 -> Thrift Compact Table `USE` + `SELECT COUNT(*)` on DN103.
    let mut bin_table_stream = TcpStream::connect(dn_rpc_addrs[&101]).await.unwrap();
    let open_t1: TsOpenSessionResp = rpc_call_binary(
        &mut bin_table_stream,
        "openSession",
        1,
        &open_session_req("table", Some("factory")),
    )
    .await;
    assert_eq!(open_t1.status.code, 200);
    let sid_t1 = open_t1.session_id.unwrap();

    let mut ts_bytes = BytesMut::new();
    ts_bytes.put_i64(3000);
    ts_bytes.put_i64(4000);
    let mut val_bytes = BytesMut::new();
    for s in ["d3", "d4"] {
        val_bytes.put_i32(s.len() as i32);
        val_bytes.put_slice(s.as_bytes());
    }
    val_bytes.put_f64(25.0);
    val_bytes.put_f64(27.0);
    let tbl_tablet = TsInsertTabletReq {
        session_id: sid_t1,
        prefix_path: "sensors".into(),
        measurements: vec!["device".into(), "temp".into()],
        values: val_bytes.freeze(),
        timestamps: ts_bytes.freeze(),
        types: vec![TSDataType::String as i32, TSDataType::Double as i32],
        size: 2,
        is_aligned: None,
        write_to_table: Some(true),
        column_categories: Some(vec![0, 1]), // TAG, FIELD
        ..Default::default()
    };
    let st: TsStatus = rpc_call_binary(&mut bin_table_stream, "insertTablet", 2, &tbl_tablet).await;
    assert_eq!(st.code, 200, "Table insertTablet on DN101 failed: {st:?}");

    let mut cmp_table_stream = TcpStream::connect(dn_rpc_addrs[&103]).await.unwrap();
    let open_t3: TsOpenSessionResp = rpc_call_compact(
        &mut cmp_table_stream,
        "openSession",
        1,
        &open_session_req("table", None),
    )
    .await;
    assert_eq!(open_t3.status.code, 200);
    let sid_t3 = open_t3.session_id.unwrap();

    let use_resp: TsExecuteStatementResp = rpc_call_compact(
        &mut cmp_table_stream,
        "executeStatementV2",
        2,
        &TsExecuteStatementReq {
            session_id: sid_t3,
            statement: "USE factory".into(),
            statement_id: 1,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        use_resp.status.code, 200,
        "USE factory failed: {use_resp:?}"
    );

    let cnt_resp: TsExecuteStatementResp = rpc_call_compact(
        &mut cmp_table_stream,
        "executeStatementV2",
        3,
        &TsExecuteStatementReq {
            session_id: sid_t3,
            statement: "SELECT COUNT(*) FROM sensors".into(),
            statement_id: 2,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        cnt_resp.status.code, 200,
        "Table COUNT(*) failed: {cnt_resp:?}"
    );
    let blks = decode_tsblocks(&cnt_resp);
    assert_eq!(blks.len(), 1);
    assert_eq!(blks[0].columns[0].values[0], Some(TsValue::Int64(4)));

    // 5. Thrift Binary Tree writes (`CREATE DATABASE`, `insertRecord`, `insertTablet`, `insertStringRecord`) on DN101 -> Thrift Compact Tree `SELECT` on DN103.
    let mut bin_tree_stream = TcpStream::connect(dn_rpc_addrs[&101]).await.unwrap();
    let open_r1: TsOpenSessionResp = rpc_call_binary(
        &mut bin_tree_stream,
        "openSession",
        1,
        &open_session_req("tree", None),
    )
    .await;
    assert_eq!(open_r1.status.code, 200);
    let sid_r1 = open_r1.session_id.unwrap();

    let cdb_r: TsExecuteStatementResp = rpc_call_binary(
        &mut bin_tree_stream,
        "executeStatementV2",
        2,
        &TsExecuteStatementReq {
            session_id: sid_r1,
            statement: "CREATE DATABASE root.trpc".into(),
            statement_id: 1,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(cdb_r.status.code, 200);

    let rec_buf = encode_record_values_buffer(&[Some(TsValue::Double(36.5))]);
    let st: TsStatus = rpc_call_binary(
        &mut bin_tree_stream,
        "insertRecord",
        3,
        &TsInsertRecordReq {
            session_id: sid_r1,
            prefix_path: "root.trpc.dev1".into(),
            measurements: vec!["temp".into()],
            values: Bytes::from(rec_buf),
            timestamp: 100,
            is_aligned: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(st.code, 200, "Tree insertRecord failed: {st:?}");

    let mut tree_ts = BytesMut::new();
    tree_ts.put_i64(200);
    tree_ts.put_i64(300);
    let col_bytes = encode_tablet_column(
        TSDataType::Double,
        &[Some(TsValue::Double(37.0)), Some(TsValue::Double(37.5))],
    );
    let st: TsStatus = rpc_call_binary(
        &mut bin_tree_stream,
        "insertTablet",
        4,
        &TsInsertTabletReq {
            session_id: sid_r1,
            prefix_path: "root.trpc.dev1".into(),
            measurements: vec!["temp".into()],
            values: Bytes::from(col_bytes),
            timestamps: tree_ts.freeze(),
            types: vec![TSDataType::Double as i32],
            size: 2,
            is_aligned: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(st.code, 200, "Tree insertTablet failed: {st:?}");

    let st: TsStatus = rpc_call_binary(
        &mut bin_tree_stream,
        "insertStringRecord",
        5,
        &TsInsertStringRecordReq {
            session_id: sid_r1,
            prefix_path: "root.trpc.dev2".into(),
            measurements: vec!["temp".into()],
            values: vec!["38.0".into()],
            timestamp: 400,
            is_aligned: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(st.code, 200, "Tree insertStringRecord failed: {st:?}");

    let mut cmp_tree_stream = TcpStream::connect(dn_rpc_addrs[&103]).await.unwrap();
    let open_r3: TsOpenSessionResp = rpc_call_compact(
        &mut cmp_tree_stream,
        "openSession",
        1,
        &open_session_req("tree", None),
    )
    .await;
    assert_eq!(open_r3.status.code, 200);
    let sid_r3 = open_r3.session_id.unwrap();

    let sel1: TsExecuteStatementResp = rpc_call_compact(
        &mut cmp_tree_stream,
        "executeStatementV2",
        2,
        &TsExecuteStatementReq {
            session_id: sid_r3,
            statement: "SELECT temp FROM root.trpc.dev1".into(),
            statement_id: 1,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(sel1.status.code, 200, "Tree SELECT dev1 failed: {sel1:?}");
    let blks1 = decode_tsblocks(&sel1);
    assert_eq!(blks1[0].times, vec![100, 200, 300]);

    let sel2: TsExecuteStatementResp = rpc_call_compact(
        &mut cmp_tree_stream,
        "executeStatementV2",
        3,
        &TsExecuteStatementReq {
            session_id: sid_r3,
            statement: "SELECT temp FROM root.trpc.dev2".into(),
            statement_id: 2,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(sel2.status.code, 200, "Tree SELECT dev2 failed: {sel2:?}");
    let blks2 = decode_tsblocks(&sel2);
    assert_eq!(blks2[0].times, vec![400]);

    // 6. Kill DN102 -> surviving cluster must keep serving Table & Tree writes and queries with 0 data loss!
    let _ = dn_shutdowns[&102].send(true);
    tokio::time::sleep(Duration::from_millis(200)).await;

    let ins5: TsExecuteStatementResp = rpc_call_binary(
        &mut bin_table_stream,
        "executeStatementV2",
        3,
        &TsExecuteStatementReq {
            session_id: sid_t1,
            statement: "INSERT INTO sensors (time, device, temp) VALUES (5000, 'd5', 30.0)".into(),
            statement_id: 1,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        ins5.status.code, 200,
        "Table INSERT after DN102 shutdown failed: {ins5:?}"
    );

    let rec5 = encode_record_values_buffer(&[Some(TsValue::Double(39.0))]);
    let st5: TsStatus = rpc_call_compact(
        &mut cmp_tree_stream,
        "insertRecord",
        4,
        &TsInsertRecordReq {
            session_id: sid_r3,
            prefix_path: "root.trpc.dev1".into(),
            measurements: vec!["temp".into()],
            values: Bytes::from(rec5),
            timestamp: 500,
            is_aligned: Some(false),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        st5.code, 200,
        "Tree insertRecord after DN102 shutdown failed: {st5:?}"
    );

    let q_after = rest_post(
        dn_rest_addrs[&103],
        "/rest/table/v1/query",
        r#"{"database":"factory","sql":"SELECT COUNT(*) FROM sensors"}"#,
    )
    .await;
    assert_eq!(
        q_after["dataset"],
        serde_json::json!([[5]]),
        "Table COUNT(*) on DN103 after DN102 shutdown mismatch: {q_after}"
    );

    // Verify `IOTDB_QUERY_EXT` (Table FORECAST() TVF) and SQL:2016 named-arg TVF (`TUMBLE`)
    // route transparently to owning replicas from EVERY surviving DataNode (101 and 103),
    // even when the receiving coordinator does not hold a local replica of `factory.sensors`.
    for dn_id in [101i32, 103i32] {
        let fc_resp = rest_post(
            dn_rest_addrs[&dn_id],
            "/rest/table/v1/query",
            r#"{"database":"factory","sql":"SELECT * FROM FORECAST(TARGETS => (SELECT time, temp FROM sensors ORDER BY time), MODEL_ID => 'holtwinters', OUTPUT_LENGTH => 2, OUTPUT_INTERVAL => 1s, PRESERVE_INPUT => true) WHERE is_input = false"}"#,
        )
        .await;
        assert_eq!(
            fc_resp["dataset"].as_array().map(|a| a.len()),
            Some(2),
            "Table FORECAST() TVF routed from DN{dn_id} failed: {fc_resp}"
        );

        let tumble_resp = rest_post(
            dn_rest_addrs[&dn_id],
            "/rest/table/v1/query",
            r#"{"database":"factory","sql":"SELECT COUNT(*) FROM TUMBLE(DATA => sensors, TIMECOL => 'time', SIZE => 10s)"}"#,
        )
        .await;
        assert_eq!(
            tumble_resp["dataset"],
            serde_json::json!([[5]]),
            "Table TUMBLE() TVF routed from DN{dn_id} failed: {tumble_resp}"
        );
    }

    let sel_after: TsExecuteStatementResp = rpc_call_binary(
        &mut bin_tree_stream,
        "executeStatementV2",
        6,
        &TsExecuteStatementReq {
            session_id: sid_r1,
            statement: "SELECT temp FROM root.trpc.dev1".into(),
            statement_id: 2,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(sel_after.status.code, 200);
    let blks_after = decode_tsblocks(&sel_after);
    assert_eq!(blks_after[0].times, vec![100, 200, 300, 500]);

    for (_, tx) in dn_shutdowns {
        let _ = tx.send(true);
    }
    for (_, tx) in cn_shutdowns {
        let _ = tx.send(true);
    }
}
