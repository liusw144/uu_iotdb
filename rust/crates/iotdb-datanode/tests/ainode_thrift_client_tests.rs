// End-to-end verification for M4.1:
// 1. `ThriftAINodeClient` covering all 12 `IAINodeRPCService` RPCs over Framed Thrift Binary & Compact
// 2. Byte-exact `TsBlock` interop against upstream Python `iotdb/ainode/core/util/serde.py`
// 3. Input validation (INT32/INT64/FLOAT/DOUBLE only, NULL reject/forward-fill, 2880 truncation)
// 4. Timeout retry, closed-port `CanNotConnectAiNode (1011)`, and upstream `inference_manager.py`
//    empty-reply disconnect mapped to `AiNodeInternalError (1599)`
// 5. Upgraded pure-Rust `BuiltinForecastBackend` (OLS linear, Holt double-exp, seasonal naive)
//    & `ForecastTimeCalculator` (`ForecastTimeUtils.java` parity)

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    pack_ainode_input_tsblock, unpack_ainode_forecast_tsblocks, AINodeClientConfig,
    AINodeWireProtocol, CompactInputProtocol, NullPolicy, ThriftAINodeClient, TsBlock, TsColumn,
    MAX_AINODE_INPUT_POINTS,
};
use iotdb_plugin_host::{
    AINodeManager, BuiltinForecastBackend, ForecastTimeCalculator, InferenceRequest,
};
use iotdb_thrift::ainode::{
    TConfigs, TDeleteModelReq, TForecastReq, TForecastResp, TInferenceReq, TInferenceResp,
    TLoadModelReq, TRegisterModelReq, TRegisterModelResp, TShowAiDevicesResp, TShowLoadedModelsReq,
    TShowLoadedModelsResp, TShowModelsReq, TShowModelsResp, TTuningReq, TUnloadModelReq,
    TaiHeartbeatReq, TaiHeartbeatResp,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::{AHashMap, FastStr};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

fn ok_status() -> TsStatus {
    TsStatus {
        code: TSStatusCode::SuccessStatus.code(),
        ..Default::default()
    }
}

/// Independently constructs the exact binary `TsBlock` emitted by upstream Python
/// `iotdb/ainode/core/util/serde.py::convert_tensor_to_tsblock` for 1 DOUBLE column.
fn build_python_serde_double_tsblock(values: &[f64]) -> Vec<u8> {
    let pos_cnt = values.len() as i32;
    let mut out = Vec::new();
    // 1. value_column_size = 1 (4B BE)
    out.extend_from_slice(&1i32.to_be_bytes());
    // 2. data_type byte = DOUBLE (0x04)
    out.push(0x04);
    // 3. position_count (4B BE)
    out.extend_from_slice(&pos_cnt.to_be_bytes());
    // 4. column encodings: time = 0x02 (Int64Array), value = 0x02 (Int64Array/float64)
    out.push(0x02);
    out.push(0x02);
    // 5. time column: mayHaveNull = false (0x00) + pos_cnt * 0i64 BE
    out.push(0x00);
    for _ in 0..values.len() {
        out.extend_from_slice(&0i64.to_be_bytes());
    }
    // 6. value column: mayHaveNull = false (0x00) + pos_cnt * f64 BE
    out.push(0x00);
    for &v in values {
        out.extend_from_slice(&v.to_be_bytes());
    }
    out
}

enum MockFaultMode {
    Normal,
    /// Stall on the first request to trigger read timeout, then succeed on retry.
    TimeoutFirstThenOk(Arc<AtomicUsize>),
    /// Immediately close socket (simulating Python `inference_manager.py:244-246` returning `b""`).
    DisconnectOnCall,
}

fn spawn_mock_ainode_server(
    protocol: AINodeWireProtocol,
    fault: MockFaultMode,
) -> (SocketAddr, Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_bg = Arc::clone(&stop);
    let fault = Arc::new(fault);

    let handle = std::thread::spawn(move || {
        while !stop_bg.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let fault_cl = Arc::clone(&fault);
                    std::thread::spawn(move || {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                        let _ = handle_mock_connection(&mut stream, protocol, &fault_cl);
                    });
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Err(_) => break,
            }
        }
    });
    (addr, stop, handle)
}

fn handle_mock_connection(
    stream: &mut TcpStream,
    protocol: AINodeWireProtocol,
    fault: &MockFaultMode,
) -> std::io::Result<()> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    let frame_len = i32::from_be_bytes(len_buf) as usize;
    let mut body = vec![0u8; frame_len];
    stream.read_exact(&mut body)?;

    match fault {
        MockFaultMode::DisconnectOnCall => {
            // Drop socket without writing reply (simulating upstream `b""` disconnect).
            return Ok(());
        }
        MockFaultMode::TimeoutFirstThenOk(counter) => {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                std::thread::sleep(Duration::from_millis(450));
                return Ok(());
            }
        }
        MockFaultMode::Normal => {}
    }

    let mut req_bytes = Bytes::from(body);
    let reply_bytes = match protocol {
        AINodeWireProtocol::Binary => {
            let mut iprot = TBinaryProtocol::new(&mut req_bytes, true);
            dispatch_mock_rpc(&mut iprot, protocol)
        }
        AINodeWireProtocol::Compact => {
            let mut iprot = CompactInputProtocol::new(&mut req_bytes);
            dispatch_mock_rpc(&mut iprot, protocol)
        }
    };

    let mut frame = BytesMut::with_capacity(4 + reply_bytes.len());
    frame.put_i32(reply_bytes.len() as i32);
    frame.put_slice(&reply_bytes);
    stream.write_all(&frame)?;
    stream.flush()
}

fn read_arg_struct<I: TInputProtocol, Req: Message + Default>(iprot: &mut I) -> Req {
    iprot.read_struct_begin().unwrap();
    let mut req = Req::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(-1) {
            req = Req::decode(iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    req
}

fn skip_empty_args<I: TInputProtocol>(iprot: &mut I) {
    iprot.read_struct_begin().unwrap();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        iprot.skip(f.field_type).unwrap();
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
}

fn encode_mock_reply<Resp: Message>(
    protocol: AINodeWireProtocol,
    method: &str,
    seq: i32,
    resp: &Resp,
) -> Bytes {
    let mut buf = BytesMut::new();
    match protocol {
        AINodeWireProtocol::Binary => {
            let mut oprot = TBinaryProtocol::new(&mut buf, true);
            oprot
                .write_message_begin(&TMessageIdentifier {
                    name: FastStr::from(method.to_string()),
                    message_type: TMessageType::Reply,
                    sequence_number: seq,
                })
                .unwrap();
            oprot
                .write_struct_begin(&TStructIdentifier { name: "result" })
                .unwrap();
            oprot.write_field_begin(TType::Struct, 0).unwrap();
            resp.encode(&mut oprot).unwrap();
            oprot.write_field_end().unwrap();
            oprot.write_field_stop().unwrap();
            oprot.write_struct_end().unwrap();
            oprot.write_message_end().unwrap();
        }
        AINodeWireProtocol::Compact => {
            let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
            oprot
                .write_message_begin(&TMessageIdentifier {
                    name: FastStr::from(method.to_string()),
                    message_type: TMessageType::Reply,
                    sequence_number: seq,
                })
                .unwrap();
            oprot
                .write_struct_begin(&TStructIdentifier { name: "result" })
                .unwrap();
            oprot.write_field_begin(TType::Struct, 0).unwrap();
            resp.encode(&mut oprot).unwrap();
            oprot.write_field_end().unwrap();
            oprot.write_field_stop().unwrap();
            oprot.write_struct_end().unwrap();
            oprot.write_message_end().unwrap();
        }
    }
    buf.freeze()
}

fn dispatch_mock_rpc<I: TInputProtocol>(iprot: &mut I, protocol: AINodeWireProtocol) -> Bytes {
    let msg = iprot.read_message_begin().unwrap();
    let method = msg.name.to_string();
    let seq = msg.sequence_number;

    let out = match method.as_str() {
        "stopAINode" => {
            skip_empty_args(iprot);
            encode_mock_reply(protocol, &method, seq, &ok_status())
        }
        "getAIHeartbeat" => {
            let req: TaiHeartbeatReq = read_arg_struct(iprot);
            let resp = TaiHeartbeatResp {
                heartbeat_timestamp: req.heartbeat_timestamp,
                status: FastStr::from("Running"),
                status_reason: None,
                load_sample: None,
                activate_status: Some(FastStr::from("ACTIVATED")),
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "showAIDevices" => {
            skip_empty_args(iprot);
            let mut devs = AHashMap::default();
            devs.insert(FastStr::from("cpu"), FastStr::from("cpu"));
            devs.insert(FastStr::from("0"), FastStr::from("cuda:0"));
            let resp = TShowAiDevicesResp {
                status: ok_status(),
                device_id_map: devs,
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "showModels" => {
            let _req: TShowModelsReq = read_arg_struct(iprot);
            let mut mtypes = AHashMap::default();
            mtypes.insert(FastStr::from("timer_xl"), FastStr::from("TIMER_XL"));
            let mut cats = AHashMap::default();
            cats.insert(FastStr::from("timer_xl"), FastStr::from("BUILTIN"));
            let mut states = AHashMap::default();
            states.insert(FastStr::from("timer_xl"), FastStr::from("ACTIVE"));
            let resp = TShowModelsResp {
                status: ok_status(),
                model_id_list: Some(vec![FastStr::from("timer_xl")]),
                model_type_map: Some(mtypes),
                category_map: Some(cats),
                state_map: Some(states),
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "showLoadedModels" => {
            let _req: TShowLoadedModelsReq = read_arg_struct(iprot);
            let mut per_dev = AHashMap::default();
            let mut m = AHashMap::default();
            m.insert(FastStr::from("timer_xl"), 1);
            per_dev.insert(FastStr::from("cpu"), m);
            let resp = TShowLoadedModelsResp {
                status: ok_status(),
                device_loaded_models_map: per_dev,
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "deleteModel" => {
            let _req: TDeleteModelReq = read_arg_struct(iprot);
            encode_mock_reply(protocol, &method, seq, &ok_status())
        }
        "registerModel" => {
            let _req: TRegisterModelReq = read_arg_struct(iprot);
            let resp = TRegisterModelResp {
                status: ok_status(),
                configs: Some(TConfigs {
                    input_shape: vec![96, 1],
                    output_shape: vec![24, 1],
                    input_type: vec![4],
                    output_type: vec![4],
                }),
                attributes: Some(FastStr::from("{\"author\":\"test\"}")),
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "loadModel" => {
            let _req: TLoadModelReq = read_arg_struct(iprot);
            encode_mock_reply(protocol, &method, seq, &ok_status())
        }
        "unloadModel" => {
            let _req: TUnloadModelReq = read_arg_struct(iprot);
            encode_mock_reply(protocol, &method, seq, &ok_status())
        }
        "inference" => {
            let req: TInferenceReq = read_arg_struct(iprot);
            let in_blk = TsBlock::deserialize_from_bytes(req.dataset.as_ref()).unwrap();
            assert!(!in_blk.columns.is_empty());
            let py_out = build_python_serde_double_tsblock(&[101.5, 102.5, 103.5]);
            let resp = TInferenceResp {
                status: ok_status(),
                inference_result: Some(vec![Bytes::from(py_out)]),
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "forecast" => {
            let req: TForecastReq = read_arg_struct(iprot);
            let in_blk = TsBlock::deserialize_from_bytes(req.input_data.as_ref()).unwrap();
            let in_col = &in_blk.columns[0];
            let last = match in_col.values.last().unwrap() {
                Some(TsValue::Double(d)) => *d,
                Some(TsValue::Float(f)) => *f as f64,
                Some(TsValue::Int64(i)) => *i as f64,
                Some(TsValue::Int32(i)) => *i as f64,
                other => panic!("unexpected input value: {other:?}"),
            };
            let preds: Vec<f64> = (1..=req.output_length)
                .map(|k| last + (k as f64) * 2.0)
                .collect();
            let py_out = build_python_serde_double_tsblock(&preds);
            let resp = TForecastResp {
                status: ok_status(),
                forecast_result: Some(vec![Bytes::from(py_out)]),
            };
            encode_mock_reply(protocol, &method, seq, &resp)
        }
        "createTuningTask" => {
            let _req: TTuningReq = read_arg_struct(iprot);
            encode_mock_reply(protocol, &method, seq, &ok_status())
        }
        other => panic!("unexpected mock AINode RPC method: {other}"),
    };
    iprot.read_message_end().unwrap();
    out
}

#[test]
fn ainode_thrift_client_all_12_rpcs_binary_and_compact() {
    for protocol in [AINodeWireProtocol::Binary, AINodeWireProtocol::Compact] {
        let (addr, stop, handle) = spawn_mock_ainode_server(protocol, MockFaultMode::Normal);
        let client = ThriftAINodeClient::new(
            AINodeClientConfig::new(addr.to_string()).with_protocol(protocol),
        );

        let hb = client
            .get_ai_heartbeat(&TaiHeartbeatReq {
                heartbeat_timestamp: 123456,
                need_sampling_load: true,
                activated: Some(true),
            })
            .unwrap();
        assert_eq!(hb.heartbeat_timestamp, 123456);
        assert_eq!(hb.status.as_str(), "Running");

        let devs = client.show_ai_devices().unwrap();
        assert_eq!(devs.status.code, TSStatusCode::SuccessStatus.code());
        assert_eq!(devs.device_id_map.len(), 2);

        let models = client
            .show_models(&TShowModelsReq { model_id: None })
            .unwrap();
        assert_eq!(models.model_id_list.unwrap(), vec!["timer_xl"]);

        let loaded = client
            .show_loaded_models(&TShowLoadedModelsReq {
                device_id_list: vec![FastStr::from("cpu")],
            })
            .unwrap();
        assert_eq!(loaded.status.code, TSStatusCode::SuccessStatus.code());

        let reg = client
            .register_model(&TRegisterModelReq {
                model_id: FastStr::from("my_m"),
                uri: FastStr::from("file:///tmp/m"),
            })
            .unwrap();
        assert_eq!(reg.status.code, TSStatusCode::SuccessStatus.code());

        assert_eq!(
            client
                .load_model(&TLoadModelReq {
                    existing_model_id: FastStr::from("timer_xl"),
                    device_id_list: vec![FastStr::from("cpu")],
                })
                .unwrap()
                .code,
            TSStatusCode::SuccessStatus.code()
        );
        assert_eq!(
            client
                .unload_model(&TUnloadModelReq {
                    model_id: FastStr::from("timer_xl"),
                    device_id_list: vec![FastStr::from("cpu")],
                })
                .unwrap()
                .code,
            TSStatusCode::SuccessStatus.code()
        );

        let times = vec![1000i64, 2000, 3000];
        let col = TsColumn::new(
            TSDataType::Double,
            vec![
                Some(TsValue::Double(10.0)),
                Some(TsValue::Double(12.0)),
                Some(TsValue::Double(14.0)),
            ],
        );
        let (tsb_bytes, eff_times) =
            pack_ainode_input_tsblock(&times, &[col], NullPolicy::Reject).unwrap();

        let inf = client
            .inference(&TInferenceReq {
                model_id: FastStr::from("timer_xl"),
                dataset: Bytes::from(tsb_bytes.clone()),
                inference_attributes: None,
            })
            .unwrap();
        let inf_blks =
            unpack_ainode_forecast_tsblocks(&inf.inference_result.unwrap(), &eff_times, None, None)
                .unwrap();
        assert_eq!(inf_blks[0].times, vec![4000, 5000, 6000]);

        let fc = client
            .forecast(&TForecastReq {
                model_id: FastStr::from("timer_xl"),
                input_data: Bytes::from(tsb_bytes),
                output_length: 4,
                history_covs: None,
                future_covs: None,
                auto_adapt: None,
                options: None,
            })
            .unwrap();
        let fc_blks =
            unpack_ainode_forecast_tsblocks(&fc.forecast_result.unwrap(), &eff_times, None, None)
                .unwrap();
        assert_eq!(fc_blks[0].times, vec![4000, 5000, 6000, 7000]);
        assert_eq!(
            fc_blks[0].columns[0].values,
            vec![
                Some(TsValue::Double(16.0)),
                Some(TsValue::Double(18.0)),
                Some(TsValue::Double(20.0)),
                Some(TsValue::Double(22.0)),
            ]
        );

        assert_eq!(
            client
                .create_tuning_task(&TTuningReq {
                    db_type: FastStr::from("tree"),
                    model_id: FastStr::from("tuned_1"),
                    existing_model_id: FastStr::from("timer_xl"),
                    target_data_schema: None,
                    parameters: None,
                })
                .unwrap()
                .code,
            TSStatusCode::SuccessStatus.code()
        );
        assert_eq!(
            client
                .delete_model(&TDeleteModelReq {
                    model_id: FastStr::from("my_m"),
                })
                .unwrap()
                .code,
            TSStatusCode::SuccessStatus.code()
        );
        assert_eq!(
            client.stop_ainode().unwrap().code,
            TSStatusCode::SuccessStatus.code()
        );

        // Also test `AINodeManager` delegating directly to `ThriftAINodeClient` as `AINodeBackend`.
        let mgr = AINodeManager::new(Arc::new(client));
        let res = mgr
            .call_inference(&InferenceRequest {
                model_id: "timer_xl".into(),
                input_series: vec![(1000, 5.0), (2000, 7.0), (3000, 9.0)],
                output_length: 2,
                options: BTreeMap::new(),
            })
            .unwrap();
        assert_eq!(res.predictions, vec![(4000, 11.0), (5000, 13.0)]);

        stop.store(true, Ordering::Relaxed);
        let _ = handle.join();
    }
}

#[test]
fn ainode_tsblock_serde_py_byte_exact_and_input_validation() {
    // 1. Byte-exact match with Python `serde.py::convert_tensor_to_tsblock`.
    let vals = [1.25_f64, -3.5, 42.0];
    let py_bytes = build_python_serde_double_tsblock(&vals);
    let rust_blk = TsBlock::new(
        vec![0, 0, 0],
        vec![TsColumn::new(
            TSDataType::Double,
            vals.iter().map(|&v| Some(TsValue::Double(v))).collect(),
        )],
    )
    .unwrap();
    let rust_bytes = rust_blk.serialize_to_bytes().unwrap();
    assert_eq!(
        rust_bytes, py_bytes,
        "Rust TsBlock serialization must be byte-exact with Python serde.py"
    );

    // 2. Reject non-numeric columns (TEXT).
    let bad_col = TsColumn::new(
        TSDataType::Text,
        vec![Some(TsValue::Text(Binary::from_str_utf8("abc")))],
    );
    let err = pack_ainode_input_tsblock(&[1000], &[bad_col], NullPolicy::Reject).unwrap_err();
    assert_eq!(err.status_code(), TSStatusCode::IllegalParameter);

    // 3. NULL handling: Reject vs ForwardFill (including leading NULL back-fill).
    let null_col = TsColumn::new(
        TSDataType::Double,
        vec![
            None,
            Some(TsValue::Double(10.0)),
            None,
            Some(TsValue::Double(20.0)),
        ],
    );
    let rej = pack_ainode_input_tsblock(
        &[10, 20, 30, 40],
        std::slice::from_ref(&null_col),
        NullPolicy::Reject,
    )
    .unwrap_err();
    assert_eq!(rej.status_code(), TSStatusCode::IllegalParameter);

    let (filled_bytes, eff_times) =
        pack_ainode_input_tsblock(&[10, 20, 30, 40], &[null_col], NullPolicy::ForwardFill).unwrap();
    assert_eq!(eff_times, vec![10, 20, 30, 40]);
    let decoded = TsBlock::deserialize_from_bytes(&filled_bytes).unwrap();
    assert_eq!(
        decoded.columns[0].values,
        vec![
            Some(TsValue::Double(10.0)),
            Some(TsValue::Double(10.0)),
            Some(TsValue::Double(10.0)),
            Some(TsValue::Double(20.0)),
        ]
    );

    // 4. Truncation to latest MAX_AINODE_INPUT_POINTS (2880).
    let n = 3500usize;
    let long_times: Vec<i64> = (0..n as i64).map(|i| i * 1000).collect();
    let long_vals: Vec<Option<TsValue>> = (0..n).map(|i| Some(TsValue::Float(i as f32))).collect();
    let (trunc_bytes, trunc_times) = pack_ainode_input_tsblock(
        &long_times,
        &[TsColumn::new(TSDataType::Float, long_vals)],
        NullPolicy::Reject,
    )
    .unwrap();
    assert_eq!(trunc_times.len(), MAX_AINODE_INPUT_POINTS);
    assert_eq!(trunc_times[0], (n - MAX_AINODE_INPUT_POINTS) as i64 * 1000);
    let trunc_blk = TsBlock::deserialize_from_bytes(&trunc_bytes).unwrap();
    assert_eq!(trunc_blk.position_count(), MAX_AINODE_INPUT_POINTS);
}

#[test]
fn ainode_client_timeout_retry_and_upstream_disconnect_tolerance() {
    // 1. Timeout on first attempt -> automatic retry succeeds on second attempt.
    let counter = Arc::new(AtomicUsize::new(0));
    let (addr, stop, handle) = spawn_mock_ainode_server(
        AINodeWireProtocol::Binary,
        MockFaultMode::TimeoutFirstThenOk(Arc::clone(&counter)),
    );
    let client = ThriftAINodeClient::new(
        AINodeClientConfig::new(addr.to_string())
            .with_timeouts(
                Duration::from_millis(500),
                Duration::from_millis(150),
                Duration::from_millis(500),
            )
            .with_max_retries(1),
    );
    let hb = client
        .get_ai_heartbeat(&TaiHeartbeatReq {
            heartbeat_timestamp: 99,
            need_sampling_load: false,
            activated: None,
        })
        .unwrap();
    assert_eq!(hb.heartbeat_timestamp, 99);
    assert_eq!(counter.load(Ordering::SeqCst), 2);
    stop.store(true, Ordering::Relaxed);
    let _ = handle.join();

    // 2. Upstream `inference_manager.py:244-246` disconnect -> mapped cleanly to AiNodeInternalError (1599).
    let (addr2, stop2, handle2) =
        spawn_mock_ainode_server(AINodeWireProtocol::Binary, MockFaultMode::DisconnectOnCall);
    let client2 = ThriftAINodeClient::from_endpoint(addr2.to_string());
    let err = client2
        .forecast(&TForecastReq {
            model_id: FastStr::from("timer_xl"),
            input_data: Bytes::from(build_python_serde_double_tsblock(&[1.0, 2.0])),
            output_length: 2,
            history_covs: None,
            future_covs: None,
            auto_adapt: None,
            options: None,
        })
        .unwrap_err();
    assert_eq!(err.status_code(), TSStatusCode::AiNodeInternalError);
    stop2.store(true, Ordering::Relaxed);
    let _ = handle2.join();

    // 3. Unreachable port -> CanNotConnectAiNode (1011).
    let unused_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let closed_addr = unused_listener.local_addr().unwrap();
    drop(unused_listener);
    let client3 = ThriftAINodeClient::new(
        AINodeClientConfig::new(closed_addr.to_string())
            .with_timeouts(
                Duration::from_millis(200),
                Duration::from_millis(200),
                Duration::from_millis(200),
            )
            .with_max_retries(0),
    );
    let conn_err = client3.show_ai_devices().unwrap_err();
    assert_eq!(conn_err.status_code(), TSStatusCode::CanNotConnectAiNode);
}

#[test]
fn builtin_forecast_backend_ols_holt_seasonal_and_time_calculator() {
    // 1. OLS linear extrapolation on y = 3*i + 10.
    let linear_in: Vec<f64> = (0..10).map(|i| 10.0 + 3.0 * i as f64).collect();
    let ols = BuiltinForecastBackend::forecast_ols_linear(&linear_in, 3);
    assert!((ols[0] - 40.0).abs() < 1e-9);
    assert!((ols[1] - 43.0).abs() < 1e-9);
    assert!((ols[2] - 46.0).abs() < 1e-9);

    // 2. Holt double exponential smoothing on exact linear trend tracks slope cleanly.
    let holt = BuiltinForecastBackend::forecast_holt_double_exp(&linear_in, 3, 0.5, 0.3);
    assert!((holt[0] - 40.0).abs() < 1e-6);
    assert!((holt[2] - 46.0).abs() < 1e-6);

    // 3. Seasonal Naive with season_length = 4.
    let seasonal_in = vec![10.0, 20.0, 30.0, 40.0, 10.0, 20.0, 30.0, 40.0];
    let snaive = BuiltinForecastBackend::forecast_seasonal_naive(&seasonal_in, 5, 4);
    assert_eq!(snaive, vec![10.0, 20.0, 30.0, 40.0, 10.0]);

    // 4. End-to-end via AINodeManager default BuiltinForecastBackend.
    let mgr = AINodeManager::default();
    let mut opts = BTreeMap::new();
    opts.insert("season_length".into(), "4".into());
    let series: Vec<(i64, f64)> = seasonal_in
        .iter()
        .enumerate()
        .map(|(i, &v)| ((i as i64 + 1) * 1000, v))
        .collect();
    let res = mgr
        .call_inference(&InferenceRequest {
            model_id: "seasonal_naive".into(),
            input_series: series,
            output_length: 4,
            options: opts,
        })
        .unwrap();
    assert_eq!(
        res.predictions,
        vec![(9000, 10.0), (10000, 20.0), (11000, 30.0), (12000, 40.0)]
    );

    // 5. ForecastTimeCalculator matches ForecastTimeUtils.java edge cases.
    let ts = ForecastTimeCalculator::generate_forecast_timestamps(
        &[100, 200, 300],
        3,
        Some(1000),
        Some(50),
    )
    .unwrap();
    assert_eq!(ts, vec![1000, 1050, 1100]);
    assert!(
        ForecastTimeCalculator::calculate_forecast_interval(100, 100, 1, None).is_err(),
        "single-row input without positive output_interval must error"
    );
}
