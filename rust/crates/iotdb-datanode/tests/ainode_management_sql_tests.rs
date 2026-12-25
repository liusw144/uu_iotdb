// Integration tests for M4.3:
// Tree & Table AINode management SQL (all 9 statements + SHOW CLUSTER integration + RBAC +
// Thrift Binary RPC + REST /rest/v2/query, /rest/v2/nonQuery, /rest/table/v1/query, /rest/table/v1/nonQuery +
// live ConfigNode + DataNode + Mock AINode cluster routing).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::net::{TcpListener as StdTcpListener, TcpStream as StdTcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_confignode::{
    ConfigControlClient, ConfigControlRequest, ConfigControlResponse, ConfigControlServer,
    ConfigNodeLocation, ConfigNodeStateMachine, NodeManager, PartitionManager,
    DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{ConsensusGroupId, RaftNode, StateMachine, TcpRaftTransport};
use iotdb_datanode::{
    ClientRpcServer, ClusterPartitionCache, ClusterRuntime, RestServer, SystemPrivilege, TsBlock,
};
use iotdb_sql::{parse_ainode_statement, parse_sql, AINodeStatement, Statement};
use iotdb_thrift::ainode::{
    TDeleteModelReq, TLoadModelReq, TRegisterModelReq, TRegisterModelResp, TShowAiDevicesResp,
    TShowLoadedModelsReq, TShowLoadedModelsResp, TShowModelsReq, TShowModelsResp, TUnloadModelReq,
    TaiHeartbeatReq, TaiHeartbeatResp,
};
use iotdb_thrift::client::{
    TsExecuteStatementReq, TsExecuteStatementResp, TsOpenSessionReq, TsOpenSessionResp,
};
use iotdb_thrift::common::{
    TEndPoint, TNodeResource, TaiNodeConfiguration, TaiNodeLocation, TsStatus,
};
use iotdb_thrift::confignode::{TaiNodeRegisterReq, TaiNodeRegisterResp};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::{AHashMap, FastStr};
use parking_lot::Mutex;
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::reader::TsValue;

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

async fn rest_post(
    addr: std::net::SocketAddr,
    path: &str,
    user: &str,
    pass: &str,
    body_json: &str,
) -> Value {
    let creds = b64_encode(format!("{user}:{pass}").as_bytes());
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {creds}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_json}",
        body_json.len()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8_lossy(&buf);
    let (_, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw}"));
    serde_json::from_str(body).unwrap_or_else(|e| panic!("invalid JSON `{body}`: {e}"))
}

fn thrift_rpc_call<Req: Message, Resp: Message + Default>(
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

fn decode_rows(resp: &TsExecuteStatementResp) -> Vec<Vec<String>> {
    let mut rows = Vec::new();
    if let Some(ref blocks) = resp.query_result {
        for raw in blocks {
            let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
            for r in 0..blk.position_count() {
                let mut row = Vec::with_capacity(blk.columns.len());
                for c in &blk.columns {
                    let s = match &c.values[r] {
                        None => "NULL".to_string(),
                        Some(TsValue::Int32(v)) => v.to_string(),
                        Some(TsValue::Int64(v)) => v.to_string(),
                        Some(TsValue::Text(b)) | Some(TsValue::String(b)) => {
                            String::from_utf8_lossy(b.values()).to_string()
                        }
                        Some(other) => format!("{other:?}"),
                    };
                    row.push(s);
                }
                rows.push(row);
            }
        }
    }
    rows
}

#[derive(Default)]
struct MockAINodeState {
    stop_calls: AtomicUsize,
}

fn spawn_stateful_mock_ainode(
    stop_flag: Arc<AtomicBool>,
) -> (u16, Arc<MockAINodeState>, std::thread::JoinHandle<()>) {
    let state = Arc::new(MockAINodeState::default());
    let models = Arc::new(Mutex::new({
        let mut m = BTreeMap::new();
        m.insert(
            "arima".to_string(),
            (
                "ARIMA".to_string(),
                "BUILTIN".to_string(),
                "ACTIVE".to_string(),
            ),
        );
        m.insert(
            "timer_xl".to_string(),
            (
                "TIMER_XL".to_string(),
                "BUILTIN".to_string(),
                "ACTIVE".to_string(),
            ),
        );
        m
    }));
    let loaded: Arc<Mutex<BTreeMap<String, BTreeMap<String, i32>>>> =
        Arc::new(Mutex::new(BTreeMap::new()));
    let state_out = Arc::clone(&state);

    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let handle = std::thread::spawn(move || {
        while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let models = Arc::clone(&models);
                    let loaded = Arc::clone(&loaded);
                    let state = Arc::clone(&state);
                    std::thread::spawn(move || {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
                        let mut len_buf = [0u8; 4];
                        if stream.read_exact(&mut len_buf).is_err() {
                            return;
                        }
                        let len = i32::from_be_bytes(len_buf) as usize;
                        if len == 0 || len > 4 * 1024 * 1024 {
                            return;
                        }
                        let mut body = vec![0u8; len];
                        if stream.read_exact(&mut body).is_err() {
                            return;
                        }
                        let mut raw = Bytes::from(body);
                        let mut iprot = TBinaryProtocol::new(&mut raw, true);
                        let Ok(msg) = iprot.read_message_begin() else {
                            return;
                        };
                        let method = msg.name.to_string();
                        let seq = msg.sequence_number;

                        let ok_st = || TsStatus {
                            code: TSStatusCode::SuccessStatus.code(),
                            ..Default::default()
                        };

                        let mut out = BytesMut::new();
                        let mut oprot = TBinaryProtocol::new(&mut out, true);
                        let _ = oprot.write_message_begin(&TMessageIdentifier {
                            name: FastStr::from(method.clone()),
                            message_type: TMessageType::Reply,
                            sequence_number: seq,
                        });
                        let _ = oprot.write_struct_begin(&TStructIdentifier { name: "result" });
                        let _ = oprot.write_field_begin(TType::Struct, 0);

                        match method.as_str() {
                            "stopAINode" => {
                                skip_struct(&mut iprot);
                                state.stop_calls.fetch_add(1, Ordering::Relaxed);
                                let _ = ok_st().encode(&mut oprot);
                            }
                            "getAIHeartbeat" => {
                                let req: TaiHeartbeatReq = read_arg(&mut iprot);
                                let resp = TaiHeartbeatResp {
                                    heartbeat_timestamp: req.heartbeat_timestamp,
                                    status: FastStr::from("Running"),
                                    ..Default::default()
                                };
                                let _ = resp.encode(&mut oprot);
                            }
                            "showAIDevices" => {
                                skip_struct(&mut iprot);
                                let mut map = AHashMap::default();
                                map.insert(FastStr::from("cpu"), FastStr::from("cpu"));
                                map.insert(FastStr::from("0"), FastStr::from("NVIDIA-Mock-GPU"));
                                let resp = TShowAiDevicesResp {
                                    status: ok_st(),
                                    device_id_map: map,
                                };
                                let _ = resp.encode(&mut oprot);
                            }
                            "registerModel" => {
                                let req: TRegisterModelReq = read_arg(&mut iprot);
                                models.lock().insert(
                                    req.model_id.to_string(),
                                    (
                                        "USER_DEFINED".into(),
                                        "USER_DEFINED".into(),
                                        "ACTIVE".into(),
                                    ),
                                );
                                let resp = TRegisterModelResp {
                                    status: ok_st(),
                                    ..Default::default()
                                };
                                let _ = resp.encode(&mut oprot);
                            }
                            "deleteModel" => {
                                let req: TDeleteModelReq = read_arg(&mut iprot);
                                let mid = req.model_id.to_string();
                                let mut g = models.lock();
                                let st = if g.remove(&mid).is_some() {
                                    ok_st()
                                } else {
                                    TsStatus {
                                        code: TSStatusCode::ModelNotExistError.code(),
                                        message: Some(FastStr::from("not found")),
                                        ..Default::default()
                                    }
                                };
                                let _ = st.encode(&mut oprot);
                            }
                            "showModels" => {
                                let req: TShowModelsReq = read_arg(&mut iprot);
                                let g = models.lock();
                                let mut ids = Vec::new();
                                let mut mtypes = AHashMap::default();
                                let mut cats = AHashMap::default();
                                let mut states = AHashMap::default();
                                for (k, (mt, cat, st)) in g.iter() {
                                    if let Some(ref f) = req.model_id {
                                        if !k.eq_ignore_ascii_case(f.as_str()) {
                                            continue;
                                        }
                                    }
                                    let fk = FastStr::from(k.clone());
                                    ids.push(fk.clone());
                                    mtypes.insert(fk.clone(), FastStr::from(mt.clone()));
                                    cats.insert(fk.clone(), FastStr::from(cat.clone()));
                                    states.insert(fk, FastStr::from(st.clone()));
                                }
                                let resp = TShowModelsResp {
                                    status: ok_st(),
                                    model_id_list: Some(ids),
                                    model_type_map: Some(mtypes),
                                    category_map: Some(cats),
                                    state_map: Some(states),
                                };
                                let _ = resp.encode(&mut oprot);
                            }
                            "loadModel" => {
                                let req: TLoadModelReq = read_arg(&mut iprot);
                                let mut g = loaded.lock();
                                for dev in req.device_id_list {
                                    *g.entry(dev.to_string())
                                        .or_default()
                                        .entry(req.existing_model_id.to_string())
                                        .or_insert(0) += 1;
                                }
                                let _ = ok_st().encode(&mut oprot);
                            }
                            "unloadModel" => {
                                let req: TUnloadModelReq = read_arg(&mut iprot);
                                let mut g = loaded.lock();
                                for dev in req.device_id_list {
                                    if let Some(m) = g.get_mut(dev.as_str()) {
                                        m.remove(req.model_id.as_str());
                                    }
                                }
                                g.retain(|_, m| !m.is_empty());
                                let _ = ok_st().encode(&mut oprot);
                            }
                            "showLoadedModels" => {
                                let req: TShowLoadedModelsReq = read_arg(&mut iprot);
                                let g = loaded.lock();
                                let mut map = AHashMap::default();
                                for (dev, m) in g.iter() {
                                    if !req.device_id_list.is_empty()
                                        && !req
                                            .device_id_list
                                            .iter()
                                            .any(|d| d.as_str().eq_ignore_ascii_case(dev))
                                    {
                                        continue;
                                    }
                                    let mut inner = AHashMap::default();
                                    for (mid, &cnt) in m {
                                        inner.insert(FastStr::from(mid.clone()), cnt);
                                    }
                                    map.insert(FastStr::from(dev.clone()), inner);
                                }
                                let resp = TShowLoadedModelsResp {
                                    status: ok_st(),
                                    device_loaded_models_map: map,
                                };
                                let _ = resp.encode(&mut oprot);
                            }
                            _ => {
                                skip_struct(&mut iprot);
                                let _ = ok_st().encode(&mut oprot);
                            }
                        }

                        let _ = oprot.write_field_end();
                        let _ = oprot.write_field_stop();
                        let _ = oprot.write_struct_end();
                        let _ = oprot.write_message_end();
                        let mut frame = BytesMut::with_capacity(4 + out.len());
                        frame.put_i32(out.len() as i32);
                        frame.put_slice(&out);
                        let _ = stream.write_all(&frame);
                        let _ = stream.flush();
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(20));
                }
                Err(_) => break,
            }
        }
    });
    (port, state_out, handle)
}

fn read_arg<I: TInputProtocol, T: Message + Default>(iprot: &mut I) -> T {
    let _ = iprot.read_struct_begin();
    let mut v = T::default();
    while let Ok(f) = iprot.read_field_begin() {
        if f.field_type == TType::Stop {
            break;
        }
        if matches!(f.id, Some(-1) | Some(1)) {
            v = T::decode(iprot).unwrap_or_default();
        } else {
            let _ = iprot.skip(f.field_type);
        }
        let _ = iprot.read_field_end();
    }
    let _ = iprot.read_struct_end();
    let _ = iprot.read_message_end();
    v
}

fn skip_struct<I: TInputProtocol>(iprot: &mut I) {
    let _ = iprot.read_struct_begin();
    while let Ok(f) = iprot.read_field_begin() {
        if f.field_type == TType::Stop {
            break;
        }
        let _ = iprot.skip(f.field_type);
        let _ = iprot.read_field_end();
    }
    let _ = iprot.read_struct_end();
    let _ = iprot.read_message_end();
}

#[test]
fn ainode_sql_parser_covers_all_9_statements_and_variants() {
    assert_eq!(
        parse_ainode_statement("SHOW AINODES;").unwrap(),
        Some(AINodeStatement::ShowAINodes)
    );
    assert_eq!(
        parse_ainode_statement("REMOVE AINODE").unwrap(),
        Some(AINodeStatement::RemoveAINode { node_id: None })
    );
    assert_eq!(
        parse_ainode_statement("REMOVE AINODE 7").unwrap(),
        Some(AINodeStatement::RemoveAINode { node_id: Some(7) })
    );
    assert_eq!(
        parse_ainode_statement("SHOW AI_DEVICES").unwrap(),
        Some(AINodeStatement::ShowAIDevices)
    );
    assert_eq!(
        parse_ainode_statement("CREATE MODEL my_m1 USING URI 'file:///tmp/m1'").unwrap(),
        Some(AINodeStatement::CreateModel {
            model_id: "my_m1".into(),
            uri: "file:///tmp/m1".into(),
        })
    );
    assert_eq!(
        parse_ainode_statement("DROP MODEL my_m1").unwrap(),
        Some(AINodeStatement::DropModel {
            model_id: "my_m1".into(),
        })
    );
    assert_eq!(
        parse_ainode_statement("SHOW MODELS").unwrap(),
        Some(AINodeStatement::ShowModels {
            model_id: None,
            details: false,
        })
    );
    assert_eq!(
        parse_ainode_statement("SHOW MODELS DETAILS arima").unwrap(),
        Some(AINodeStatement::ShowModels {
            model_id: Some("arima".into()),
            details: true,
        })
    );
    assert_eq!(
        parse_ainode_statement("LOAD MODEL my_m1 TO DEVICES 'cpu', '0'").unwrap(),
        Some(AINodeStatement::LoadModel {
            model_id: "my_m1".into(),
            device_ids: vec!["cpu".into(), "0".into()],
        })
    );
    assert_eq!(
        parse_ainode_statement("LOAD MODEL my_m1 TO DEVICES 'cpu,0'").unwrap(),
        Some(AINodeStatement::LoadModel {
            model_id: "my_m1".into(),
            device_ids: vec!["cpu".into(), "0".into()],
        })
    );
    assert_eq!(
        parse_ainode_statement("UNLOAD MODEL my_m1 FROM DEVICES 'cpu', '0'").unwrap(),
        Some(AINodeStatement::UnloadModel {
            model_id: "my_m1".into(),
            device_ids: vec!["cpu".into(), "0".into()],
        })
    );
    assert_eq!(
        parse_ainode_statement("SHOW LOADED MODELS").unwrap(),
        Some(AINodeStatement::ShowLoadedModels {
            device_ids: Vec::new(),
        })
    );
    assert_eq!(
        parse_ainode_statement("SHOW LOADED MODELS 'cpu', '0'").unwrap(),
        Some(AINodeStatement::ShowLoadedModels {
            device_ids: vec!["cpu".into(), "0".into()],
        })
    );

    // Table parser `parse_sql` also yields structured `Statement::AINode`.
    assert!(matches!(
        parse_sql("SHOW MODELS timer_xl").unwrap(),
        Statement::AINode(AINodeStatement::ShowModels {
            model_id: Some(ref m),
            ..
        }) if m == "timer_xl"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ainode_9_statements_standalone_fallback_thrift_and_rest_tree_table_with_rbac() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    server.auth.create_user("bob", "bob123").unwrap();
    server.auth.create_user("auditor", "aud123").unwrap();
    server
        .auth
        .grant_user_system_privilege("auditor", SystemPrivilege::Audit)
        .unwrap();

    // Start live REST server.
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let rest = Arc::new(RestServer::new(Arc::clone(&server)));
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn({
        let rest = Arc::clone(&rest);
        let rx = rx.clone();
        async move {
            let _ = rest.serve(rest_listener, rx).await;
        }
    });

    // 1. RBAC enforcement: `bob` (no privileges) denied; `auditor` allowed SHOW, denied CREATE/LOAD/DROP.
    let bob_show = rest_post(
        rest_addr,
        "/rest/v2/query",
        "bob",
        "bob123",
        r#"{"sql":"SHOW MODELS"}"#,
    )
    .await;
    assert_eq!(bob_show["code"], TSStatusCode::NoPermission.code());

    let bob_table_create = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "bob",
        "bob123",
        r#"{"sql":"CREATE MODEL evil USING URI 'file:///evil'"}"#,
    )
    .await;
    assert_eq!(bob_table_create["code"], TSStatusCode::NoPermission.code());

    let aud_show = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "auditor",
        "aud123",
        r#"{"sql":"SHOW AI_DEVICES"}"#,
    )
    .await;
    assert_eq!(aud_show["dataset"][0][0], "cpu");

    let aud_create = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "auditor",
        "aud123",
        r#"{"sql":"CREATE MODEL denied_m USING URI 'file:///m'"}"#,
    )
    .await;
    assert_eq!(aud_create["code"], TSStatusCode::NoPermission.code());

    // 2. Full standalone lifecycle across REST Tree + REST Table + Thrift sync.
    let show_ai = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW AINODES"}"#,
    )
    .await;
    assert_eq!(
        show_ai["column_names"],
        serde_json::json!(["NodeID", "Status", "InternalAddress", "InternalPort"])
    );
    assert_eq!(show_ai["dataset"], serde_json::json!([]));

    let create_r = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"CREATE MODEL custom_m1 USING URI 'file:///models/custom_m1'"}"#,
    )
    .await;
    assert_eq!(create_r["code"], TSStatusCode::SuccessStatus.code());

    let show_m = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW MODELS custom_m1"}"#,
    )
    .await;
    assert_eq!(
        show_m["dataset"],
        serde_json::json!([["custom_m1", "USER_DEFINED", "USER_DEFINED", "ACTIVE"]])
    );

    let show_all_m = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"SHOW MODELS"}"#,
    )
    .await;
    let model_ids = show_all_m["values"][0].as_array().unwrap();
    assert!(model_ids.iter().any(|v| v == "arima"));
    assert!(model_ids.iter().any(|v| v == "timer_xl"));
    assert!(model_ids.iter().any(|v| v == "custom_m1"));

    let load_r = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "root",
        "root",
        r#"{"sql":"LOAD MODEL custom_m1 TO DEVICES 'cpu', 'gpu0'"}"#,
    )
    .await;
    assert_eq!(load_r["code"], TSStatusCode::SuccessStatus.code());

    let loaded_tree = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"SHOW LOADED MODELS 'cpu'"}"#,
    )
    .await;
    assert_eq!(
        loaded_tree["expressions"],
        serde_json::json!(["DeviceId", "ModelId", "Count(instances)"])
    );
    assert_eq!(loaded_tree["values"][0], serde_json::json!(["cpu"]));
    assert_eq!(loaded_tree["values"][1], serde_json::json!(["custom_m1"]));
    assert_eq!(loaded_tree["values"][2], serde_json::json!([1]));

    // Exercise Thrift synchronous session too (both Table and Tree dialects).
    let open = server.open_session_req(TsOpenSessionReq {
        client_protocol: iotdb_thrift::client::TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: FastStr::from("UTC"),
        username: FastStr::from("root"),
        password: Some(FastStr::from("root")),
        configuration: None,
    });
    let sid = open.session_id.unwrap();
    let unload_resp = server.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: FastStr::from("UNLOAD MODEL custom_m1 FROM DEVICES 'gpu0'"),
        statement_id: 1,
        ..Default::default()
    });
    assert_eq!(unload_resp.status.code, TSStatusCode::SuccessStatus.code());

    let loaded_after = server.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: FastStr::from("SHOW LOADED MODELS"),
        statement_id: 2,
        ..Default::default()
    });
    assert_eq!(
        decode_rows(&loaded_after),
        vec![vec!["cpu", "custom_m1", "1"]]
    );

    // Dropping a built-in model must fail cleanly; dropping custom_m1 succeeds.
    let drop_builtin = server.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: FastStr::from("DROP MODEL arima"),
        statement_id: 3,
        ..Default::default()
    });
    assert_eq!(
        drop_builtin.status.code,
        TSStatusCode::DropModelError.code()
    );

    let drop_custom = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "root",
        "root",
        r#"{"sql":"DROP MODEL custom_m1"}"#,
    )
    .await;
    assert_eq!(drop_custom["code"], TSStatusCode::SuccessStatus.code());

    // REMOVE AINODE when none registered returns RemoveAiNodeError.
    let rm_none = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"REMOVE AINODE 1"}"#,
    )
    .await;
    assert_eq!(rm_none["code"], TSStatusCode::RemoveAiNodeError.code());

    let _ = tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ainode_9_statements_cluster_routing_with_mock_ainode_and_show_cluster() {
    let dir = tempdir().unwrap();

    // 1. Start single-node ConfigNode Leader with port-10710 JSON+Thrift multiplexing.
    let cn_ctrl_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cn_port = cn_ctrl_listener.local_addr().unwrap().port();
    let cn_addr = format!("127.0.0.1:{cn_port}");
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let sm = Arc::new(ConfigNodeStateMachine::new("aiSqlCluster"));
    let transport = Arc::new(TcpRaftTransport::new(Duration::from_millis(800)));
    let raft = Arc::new(
        RaftNode::open(
            1,
            ConsensusGroupId::config_region(0),
            dir.path().join("cn1"),
            members,
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            transport,
        )
        .unwrap(),
    );
    assert!(raft.campaign().unwrap());
    let nm = Arc::new(NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 30_000));
    nm.register_config_node(
        ConfigNodeLocation {
            node_id: 1,
            internal_ip: "127.0.0.1".into(),
            internal_port: cn_port,
            consensus_port: cn_port + 1,
        },
        1000,
    )
    .unwrap();
    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));
    let mut ctrl_peers = BTreeMap::new();
    ctrl_peers.insert(1, cn_addr.clone());
    let cn_srv = Arc::new(ConfigControlServer::new(
        1,
        Arc::clone(&raft),
        Arc::clone(&sm),
        nm,
        pm,
        ctrl_peers,
    ));
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::clone(&cn_srv).serve(cn_ctrl_listener, rx.clone()));

    // 2. Start stateful Mock AINode & register it via Framed Thrift on ConfigNode's control port.
    let ai_stop = Arc::new(AtomicBool::new(false));
    let (ai_port, ai_state, ai_handle) = spawn_stateful_mock_ainode(Arc::clone(&ai_stop));
    let cn_addr_reg = cn_addr.clone();
    let assigned_ai_id = tokio::task::spawn_blocking(move || {
        let mut s = StdTcpStream::connect(&cn_addr_reg).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let req = TaiNodeRegisterReq {
            cluster_name: FastStr::from("aiSqlCluster"),
            ai_node_configuration: TaiNodeConfiguration {
                location: TaiNodeLocation {
                    ai_node_id: 0,
                    internal_end_point: TEndPoint {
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
        let resp: TaiNodeRegisterResp = thrift_rpc_call(&mut s, "registerAINode", 1, &req);
        assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
        resp.ai_node_id.unwrap()
    })
    .await
    .unwrap();

    // 3. Start DataNode attached to ConfigNode (Thrift Binary TCP + REST).
    let dn_srv = Arc::new(ClientRpcServer::open(dir.path().join("dn1")).unwrap());
    let dn_thrift_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dn_thrift_addr = dn_thrift_listener.local_addr().unwrap();
    let dn_rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dn_rest_addr = dn_rest_listener.local_addr().unwrap();

    let part_cache = Arc::new(ClusterPartitionCache::new());
    let runtime = Arc::new(ClusterRuntime::new(
        10,
        vec![cn_addr.clone()],
        "127.0.0.1".into(),
        dn_thrift_addr.port(),
        0,
        1,
        dir.path().join("dn1"),
        part_cache,
    ));
    runtime.register_once().await.unwrap();
    let _ = runtime.refresh_overview().await;
    *dn_srv.cluster.write() = Some(Arc::clone(&runtime));

    tokio::spawn({
        let s = Arc::clone(&dn_srv);
        let rx = rx.clone();
        async move {
            let _ = s.serve(dn_thrift_listener, rx).await;
        }
    });
    tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&dn_srv)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(dn_rest_listener, rx).await;
        }
    });

    // 4. Verify `SHOW CLUSTER` includes ConfigNode, DataNode, AND AINode via REST Tree & Table!
    let sc_tree = rest_post(
        dn_rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"SHOW CLUSTER"}"#,
    )
    .await;
    let node_types = sc_tree["values"][1].as_array().unwrap();
    assert!(node_types.iter().any(|v| v == "ConfigNode"), "{sc_tree}");
    assert!(node_types.iter().any(|v| v == "DataNode"), "{sc_tree}");
    assert!(node_types.iter().any(|v| v == "AINode"), "{sc_tree}");

    // 5. Verify `SHOW AINODES` & `SHOW AI_DEVICES` via REST Table & Tree.
    let sa_table = rest_post(
        dn_rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW AINODES"}"#,
    )
    .await;
    assert_eq!(
        sa_table["dataset"],
        serde_json::json!([[assigned_ai_id, "Running", "127.0.0.1", ai_port]])
    );

    let dev_tree = rest_post(
        dn_rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"SHOW AI_DEVICES"}"#,
    )
    .await;
    assert_eq!(dev_tree["values"][0], serde_json::json!(["0", "cpu"]));
    assert_eq!(
        dev_tree["values"][1],
        serde_json::json!(["NVIDIA-Mock-GPU", "cpu"])
    );

    // 6. Execute CREATE / SHOW / LOAD / SHOW LOADED / UNLOAD / DROP / REMOVE over live Thrift TCP!
    let (models_rows, loaded_rows_before, loaded_rows_after, models_after_drop, ainodes_after_rm) =
        tokio::task::spawn_blocking(move || {
            let mut s = StdTcpStream::connect(dn_thrift_addr).unwrap();
            s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
            let mut cfg = AHashMap::default();
            cfg.insert(FastStr::from("sql_dialect"), FastStr::from("table"));
            let open: TsOpenSessionResp = thrift_rpc_call(
                &mut s,
                "openSession",
                1,
                &TsOpenSessionReq {
                    client_protocol:
                        iotdb_thrift::client::TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
                    zone_id: FastStr::from("UTC"),
                    username: FastStr::from("root"),
                    password: Some(FastStr::from("root")),
                    configuration: Some(cfg),
                },
            );
            let sid = open.session_id.unwrap();

            let mut exec = |seq: i32, sql: &str| -> TsExecuteStatementResp {
                thrift_rpc_call(
                    &mut s,
                    "executeStatementV2",
                    seq,
                    &TsExecuteStatementReq {
                        session_id: sid,
                        statement: FastStr::from(sql.to_string()),
                        statement_id: seq as i64,
                        ..Default::default()
                    },
                )
            };

            let r1 = exec(
                2,
                "CREATE MODEL my_timer USING URI 'file:///weights/my_timer'",
            );
            assert_eq!(r1.status.code, TSStatusCode::SuccessStatus.code());

            let r2 = exec(3, "SHOW MODELS my_timer");
            assert_eq!(r2.status.code, TSStatusCode::SuccessStatus.code());
            let models_rows = decode_rows(&r2);

            let r3 = exec(4, "LOAD MODEL my_timer TO DEVICES 'cpu', '0'");
            assert_eq!(r3.status.code, TSStatusCode::SuccessStatus.code());

            let r4 = exec(5, "SHOW LOADED MODELS");
            assert_eq!(r4.status.code, TSStatusCode::SuccessStatus.code());
            let loaded_before = decode_rows(&r4);

            let r5 = exec(6, "UNLOAD MODEL my_timer FROM DEVICES '0'");
            assert_eq!(r5.status.code, TSStatusCode::SuccessStatus.code());

            let r6 = exec(7, "SHOW LOADED MODELS 'cpu'");
            assert_eq!(r6.status.code, TSStatusCode::SuccessStatus.code());
            let loaded_after = decode_rows(&r6);

            let r7 = exec(8, "DROP MODEL my_timer");
            assert_eq!(r7.status.code, TSStatusCode::SuccessStatus.code());

            let r8 = exec(9, "SHOW MODELS my_timer");
            assert_eq!(r8.status.code, TSStatusCode::SuccessStatus.code());
            let models_after_drop = decode_rows(&r8);

            let r9 = exec(10, &format!("REMOVE AINODE {assigned_ai_id}"));
            assert_eq!(r9.status.code, TSStatusCode::SuccessStatus.code());

            let r10 = exec(11, "SHOW AINODES");
            assert_eq!(r10.status.code, TSStatusCode::SuccessStatus.code());
            let ainodes_after_rm = decode_rows(&r10);

            (
                models_rows,
                loaded_before,
                loaded_after,
                models_after_drop,
                ainodes_after_rm,
            )
        })
        .await
        .unwrap();

    assert_eq!(
        models_rows,
        vec![vec!["my_timer", "USER_DEFINED", "USER_DEFINED", "ACTIVE"]]
    );
    assert_eq!(
        loaded_rows_before,
        vec![vec!["0", "my_timer", "1"], vec!["cpu", "my_timer", "1"],]
    );
    assert_eq!(loaded_rows_after, vec![vec!["cpu", "my_timer", "1"]]);
    assert!(models_after_drop.is_empty());
    assert!(ainodes_after_rm.is_empty());
    assert_eq!(ai_state.stop_calls.load(Ordering::Relaxed), 1);

    // Confirm ConfigNode Leader overview also cleared both ai_nodes and dropped models!
    let ov =
        match ConfigControlClient::call_any(&[cn_addr], &ConfigControlRequest::GetClusterOverview)
            .await
            .unwrap()
        {
            ConfigControlResponse::Overview(ov) => ov,
            other => panic!("unexpected overview: {other:?}"),
        };
    assert!(ov.ai_nodes.is_empty());
    assert!(ov.models.is_empty());

    // Confirm SHOW CLUSTER no longer lists AINode.
    let sc_after = rest_post(
        dn_rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW CLUSTER"}"#,
    )
    .await;
    let ds = sc_after["dataset"].as_array().unwrap();
    assert!(!ds.iter().any(|row| row[1] == "AINode"), "{sc_after}");

    ai_stop.store(true, Ordering::Relaxed);
    let _ = ai_handle.join();
    let _ = tx.send(true);
}
