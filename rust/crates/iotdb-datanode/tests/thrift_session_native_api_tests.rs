// End-to-end verification for M1.3:
// Native Thrift `IClientRPCService` DDL, delete, raw/last/fast-last/aggregation query,
// testInsert*, fetchAllConnectionsInfo, and getBackupConfiguration RPCs over BOTH
// Binary and Compact wire protocols.

use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{encode_record_values_buffer, ClientRpcServer, CompactInputProtocol, TsBlock};
use iotdb_thrift::client::{
    TsAggregationQueryReq, TsBackupConfigurationResp, TsConnectionInfoResp,
    TsCreateAlignedTimeseriesReq, TsCreateMultiTimeseriesReq, TsCreateTimeseriesReq,
    TsDeleteDataReq, TsExecuteStatementResp, TsFastLastDataQueryForOneDeviceReq,
    TsFastLastDataQueryForOnePrefixPathReq, TsInsertRecordReq, TsInsertTabletReq,
    TsLastDataQueryReq, TsOpenSessionReq, TsOpenSessionResp, TsProtocolVersion, TsRawDataQueryReq,
};
use iotdb_thrift::common::{TAggregationType, TsStatus};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TListIdentifier, TMessageIdentifier, TMessageType, TOutputProtocol,
    TStructIdentifier, TType,
};
use iotdb_thrift::pilota::AHashMap;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::reader::TsValue;

#[derive(Clone, Copy)]
enum Proto {
    Binary,
    Compact,
}

async fn exchange_frame(stream: &mut TcpStream, payload: &[u8]) -> Bytes {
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

fn encode_struct_call<T: Message>(proto: Proto, method: &str, seq: i32, arg: Option<&T>) -> Bytes {
    let mut buf = BytesMut::new();
    match proto {
        Proto::Binary => {
            let mut oprot = TBinaryProtocol::new(&mut buf, true);
            write_struct_call(&mut oprot, method, seq, arg);
        }
        Proto::Compact => {
            let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
            write_struct_call(&mut oprot, method, seq, arg);
        }
    }
    buf.freeze()
}

fn write_struct_call<O: TOutputProtocol, T: Message>(
    oprot: &mut O,
    method: &str,
    seq: i32,
    arg: Option<&T>,
) {
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    if let Some(a) = arg {
        oprot.write_field_begin(TType::Struct, 1).unwrap();
        a.encode(oprot).unwrap();
        oprot.write_field_end().unwrap();
    }
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
}

fn encode_i64_str_call(proto: Proto, method: &str, seq: i32, sid: i64, s: &str) -> Bytes {
    let mut buf = BytesMut::new();
    match proto {
        Proto::Binary => {
            let mut oprot = TBinaryProtocol::new(&mut buf, true);
            write_i64_str_call(&mut oprot, method, seq, sid, s);
        }
        Proto::Compact => {
            let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
            write_i64_str_call(&mut oprot, method, seq, sid, s);
        }
    }
    buf.freeze()
}

fn write_i64_str_call<O: TOutputProtocol>(
    oprot: &mut O,
    method: &str,
    seq: i32,
    sid: i64,
    s: &str,
) {
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    oprot.write_field_begin(TType::I64, 1).unwrap();
    oprot.write_i64(sid).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_begin(TType::Binary, 2).unwrap();
    oprot.write_string(s).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
}

fn encode_i64_str_list_call(
    proto: Proto,
    method: &str,
    seq: i32,
    sid: i64,
    items: &[&str],
) -> Bytes {
    let mut buf = BytesMut::new();
    match proto {
        Proto::Binary => {
            let mut oprot = TBinaryProtocol::new(&mut buf, true);
            write_i64_str_list_call(&mut oprot, method, seq, sid, items);
        }
        Proto::Compact => {
            let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
            write_i64_str_list_call(&mut oprot, method, seq, sid, items);
        }
    }
    buf.freeze()
}

fn write_i64_str_list_call<O: TOutputProtocol>(
    oprot: &mut O,
    method: &str,
    seq: i32,
    sid: i64,
    items: &[&str],
) {
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: method.to_string().into(),
            message_type: TMessageType::Call,
            sequence_number: seq,
        })
        .unwrap();
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .unwrap();
    oprot.write_field_begin(TType::I64, 1).unwrap();
    oprot.write_i64(sid).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_begin(TType::List, 2).unwrap();
    oprot
        .write_list_begin(TListIdentifier {
            element_type: TType::Binary,
            size: items.len(),
        })
        .unwrap();
    for item in items {
        oprot.write_string(item).unwrap();
    }
    oprot.write_list_end().unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
}

fn decode_reply<T: Message + Default>(proto: Proto, mut bytes: Bytes) -> T {
    match proto {
        Proto::Binary => {
            let mut iprot = TBinaryProtocol::new(&mut bytes, true);
            read_struct_reply(&mut iprot)
        }
        Proto::Compact => {
            let mut iprot = CompactInputProtocol::new(&mut bytes);
            read_struct_reply(&mut iprot)
        }
    }
}

fn read_struct_reply<I: TInputProtocol, T: Message + Default>(iprot: &mut I) -> T {
    let _ = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut val = T::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            val = T::decode(iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    val
}

async fn call_struct<Req: Message, Resp: Message + Default>(
    stream: &mut TcpStream,
    proto: Proto,
    method: &str,
    seq: i32,
    req: Option<&Req>,
) -> Resp {
    let reply = exchange_frame(stream, &encode_struct_call(proto, method, seq, req)).await;
    decode_reply(proto, reply)
}

fn decode_blocks(resp: &TsExecuteStatementResp) -> Vec<TsBlock> {
    resp.query_result
        .as_deref()
        .unwrap_or(&[])
        .iter()
        .map(|b| TsBlock::deserialize_from_bytes(b.as_ref()).unwrap())
        .collect()
}

async fn run_native_api_suite(addr: std::net::SocketAddr, proto: Proto, db_suffix: &str) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let mut seq = 1i32;
    let mut next_seq = || {
        let s = seq;
        seq += 1;
        s
    };

    // 1. openSession (tree dialect)
    let open_resp: TsOpenSessionResp = call_struct(
        &mut stream,
        proto,
        "openSession",
        next_seq(),
        Some(&TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: "root".into(),
            password: Some("root".into()),
            configuration: None,
        }),
    )
    .await;
    assert_eq!(open_resp.status.code, 200);
    let sid = open_resp.session_id.unwrap();

    let db = format!("root.native_{db_suffix}");
    let drop_db = format!("root.drop_{db_suffix}");

    // 2. setStorageGroup
    let st: TsStatus = decode_reply(
        proto,
        exchange_frame(
            &mut stream,
            &encode_i64_str_call(proto, "setStorageGroup", next_seq(), sid, &db),
        )
        .await,
    );
    assert_eq!(st.code, 200, "setStorageGroup failed: {st:?}");
    let st: TsStatus = decode_reply(
        proto,
        exchange_frame(
            &mut stream,
            &encode_i64_str_call(proto, "setStorageGroup", next_seq(), sid, &drop_db),
        )
        .await,
    );
    assert_eq!(st.code, 200);

    // 3. createTimeseries (with tags, attributes, alias)
    let mut tags = AHashMap::default();
    tags.insert("unit".into(), "celsius".into());
    let mut attrs = AHashMap::default();
    attrs.insert("loc".into(), "room1".into());
    let st: TsStatus = call_struct(
        &mut stream,
        proto,
        "createTimeseries",
        next_seq(),
        Some(&TsCreateTimeseriesReq {
            session_id: sid,
            path: format!("{db}.d1.s1").into(),
            data_type: TSDataType::Double as i32,
            encoding: TSEncoding::Gorilla as i32,
            compressor: CompressionType::Snappy as i32,
            props: None,
            tags: Some(tags),
            attributes: Some(attrs),
            measurement_alias: Some("temp".into()),
        }),
    )
    .await;
    assert_eq!(st.code, 200, "createTimeseries failed: {st:?}");

    // 4. createMultiTimeseries (one new, one duplicate -> MultipleError with per-item sub_status)
    let st: TsStatus = call_struct(
        &mut stream,
        proto,
        "createMultiTimeseries",
        next_seq(),
        Some(&TsCreateMultiTimeseriesReq {
            session_id: sid,
            paths: vec![format!("{db}.d1.s2").into(), format!("{db}.d1.s1").into()],
            data_types: vec![TSDataType::Double as i32, TSDataType::Double as i32],
            encodings: vec![TSEncoding::Gorilla as i32, TSEncoding::Gorilla as i32],
            compressors: vec![
                CompressionType::Snappy as i32,
                CompressionType::Snappy as i32,
            ],
            props_list: None,
            tags_list: None,
            attributes_list: None,
            measurement_alias_list: None,
        }),
    )
    .await;
    assert_eq!(st.code, TSStatusCode::MultipleError.code());
    let subs = st.sub_status.unwrap();
    assert_eq!(subs[0].code, 200);
    assert_ne!(subs[1].code, 200);

    // 5. createAlignedTimeseries
    let st: TsStatus = call_struct(
        &mut stream,
        proto,
        "createAlignedTimeseries",
        next_seq(),
        Some(&TsCreateAlignedTimeseriesReq {
            session_id: sid,
            prefix_path: format!("{db}.d2").into(),
            measurements: vec!["a1".into(), "a2".into()],
            data_types: vec![TSDataType::Double as i32, TSDataType::Int64 as i32],
            encodings: vec![TSEncoding::Gorilla as i32, TSEncoding::Ts2Diff as i32],
            compressors: vec![
                CompressionType::Snappy as i32,
                CompressionType::Snappy as i32,
            ],
            measurement_alias: None,
            tags_list: None,
            attributes_list: None,
        }),
    )
    .await;
    assert_eq!(st.code, 200, "createAlignedTimeseries failed: {st:?}");

    // 6. Insert data via insertRecord
    for (ts, v1, v2) in [
        (100i64, 10.0, 100.0),
        (200, 20.0, 200.0),
        (300, 30.0, 300.0),
    ] {
        let buf =
            encode_record_values_buffer(&[Some(TsValue::Double(v1)), Some(TsValue::Double(v2))]);
        let st: TsStatus = call_struct(
            &mut stream,
            proto,
            "insertRecord",
            next_seq(),
            Some(&TsInsertRecordReq {
                session_id: sid,
                prefix_path: format!("{db}.d1").into(),
                measurements: vec!["s1".into(), "s2".into()],
                values: Bytes::from(buf),
                timestamp: ts,
                is_aligned: Some(false),
                ..Default::default()
            }),
        )
        .await;
        assert_eq!(st.code, 200);
    }

    // 7. executeRawDataQuery & executeRawDataQueryV2 (half-open [100, 300) => timestamps 100, 200)
    for method in ["executeRawDataQuery", "executeRawDataQueryV2"] {
        let resp: TsExecuteStatementResp = call_struct(
            &mut stream,
            proto,
            method,
            next_seq(),
            Some(&TsRawDataQueryReq {
                session_id: sid,
                paths: vec![format!("{db}.d1.s1").into(), format!("{db}.d1.s2").into()],
                fetch_size: None,
                start_time: 100,
                end_time: 300,
                statement_id: 1,
                enable_redirect_query: None,
                jdbc_query: None,
                timeout: None,
                legal_path_nodes: None,
            }),
        )
        .await;
        assert_eq!(resp.status.code, 200, "{method} failed: {:?}", resp.status);
        let blks = decode_blocks(&resp);
        assert_eq!(blks[0].times, vec![100, 200]);
    }

    // 8. executeLastDataQuery & executeLastDataQueryV2
    for method in ["executeLastDataQuery", "executeLastDataQueryV2"] {
        let resp: TsExecuteStatementResp = call_struct(
            &mut stream,
            proto,
            method,
            next_seq(),
            Some(&TsLastDataQueryReq {
                session_id: sid,
                paths: vec![format!("{db}.d1.s1").into()],
                fetch_size: None,
                time: 200,
                statement_id: 2,
                enable_redirect_query: None,
                jdbc_query: None,
                timeout: None,
                legal_path_nodes: None,
            }),
        )
        .await;
        assert_eq!(resp.status.code, 200, "{method} failed: {:?}", resp.status);
        let blks = decode_blocks(&resp);
        assert_eq!(blks[0].times, vec![300]);
    }

    // 9. executeFastLastDataQueryForOnePrefixPath
    let fast_prefix: TsExecuteStatementResp = call_struct(
        &mut stream,
        proto,
        "executeFastLastDataQueryForOnePrefixPath",
        next_seq(),
        Some(&TsFastLastDataQueryForOnePrefixPathReq {
            session_id: sid,
            prefixes: vec![
                "root".into(),
                format!("native_{db_suffix}").into(),
                "d1".into(),
            ],
            fetch_size: None,
            statement_id: 3,
            enable_redirect_query: None,
            jdbc_query: None,
            timeout: None,
        }),
    )
    .await;
    assert_eq!(fast_prefix.status.code, 200);
    assert_eq!(decode_blocks(&fast_prefix)[0].position_count(), 2);

    // 10. executeFastLastDataQueryForOneDeviceV2
    let fast_dev: TsExecuteStatementResp = call_struct(
        &mut stream,
        proto,
        "executeFastLastDataQueryForOneDeviceV2",
        next_seq(),
        Some(&TsFastLastDataQueryForOneDeviceReq {
            session_id: sid,
            db: db.clone().into(),
            device_id: format!("{db}.d1").into(),
            sensors: vec!["s1".into(), "s2".into()],
            fetch_size: None,
            statement_id: 4,
            enable_redirect_query: None,
            jdbc_query: None,
            timeout: None,
            legal_path_nodes: None,
        }),
    )
    .await;
    assert_eq!(fast_dev.status.code, 200);
    assert_eq!(decode_blocks(&fast_dev)[0].position_count(), 2);

    // 11. executeAggregationQuery & executeAggregationQueryV2 (plain + GROUP BY interval)
    for method in ["executeAggregationQuery", "executeAggregationQueryV2"] {
        let agg: TsExecuteStatementResp = call_struct(
            &mut stream,
            proto,
            method,
            next_seq(),
            Some(&TsAggregationQueryReq {
                session_id: sid,
                statement_id: 5,
                paths: vec![format!("{db}.d1.s1").into(), format!("{db}.d1.s1").into()],
                aggregations: vec![TAggregationType::COUNT, TAggregationType::AVG],
                start_time: Some(100),
                end_time: Some(400),
                interval: None,
                sliding_step: None,
                fetch_size: None,
                timeout: None,
                legal_path_nodes: None,
            }),
        )
        .await;
        assert_eq!(agg.status.code, 200, "{method} failed: {:?}", agg.status);
        let blks = decode_blocks(&agg);
        assert_eq!(blks[0].columns[0].values[0], Some(TsValue::Int64(3)));
        assert_eq!(blks[0].columns[1].values[0], Some(TsValue::Double(20.0)));
    }

    let agg_win: TsExecuteStatementResp = call_struct(
        &mut stream,
        proto,
        "executeAggregationQueryV2",
        next_seq(),
        Some(&TsAggregationQueryReq {
            session_id: sid,
            statement_id: 6,
            paths: vec![format!("{db}.d1.s1").into()],
            aggregations: vec![TAggregationType::SUM],
            start_time: Some(100),
            end_time: Some(400),
            interval: Some(150),
            sliding_step: None,
            fetch_size: None,
            timeout: None,
            legal_path_nodes: None,
        }),
    )
    .await;
    assert_eq!(
        agg_win.status.code, 200,
        "window agg failed: {:?}",
        agg_win.status
    );
    assert_eq!(decode_blocks(&agg_win)[0].position_count(), 2);

    // 12. deleteData (delete ts >= 200) -> raw query & last query reflect only ts=100!
    let st: TsStatus = call_struct(
        &mut stream,
        proto,
        "deleteData",
        next_seq(),
        Some(&TsDeleteDataReq {
            session_id: sid,
            paths: vec![format!("{db}.d1.s1").into()],
            start_time: 200,
            end_time: 500,
        }),
    )
    .await;
    assert_eq!(st.code, 200, "deleteData failed: {st:?}");

    let raw_after: TsExecuteStatementResp = call_struct(
        &mut stream,
        proto,
        "executeRawDataQueryV2",
        next_seq(),
        Some(&TsRawDataQueryReq {
            session_id: sid,
            paths: vec![format!("{db}.d1.s1").into()],
            fetch_size: None,
            start_time: 0,
            end_time: 1000,
            statement_id: 7,
            enable_redirect_query: None,
            jdbc_query: None,
            timeout: None,
            legal_path_nodes: None,
        }),
    )
    .await;
    assert_eq!(raw_after.status.code, 200);
    assert_eq!(decode_blocks(&raw_after)[0].times, vec![100]);

    // 13. deleteTimeseries & deleteStorageGroups
    let s2_path = format!("{db}.d1.s2");
    let st: TsStatus = decode_reply(
        proto,
        exchange_frame(
            &mut stream,
            &encode_i64_str_list_call(proto, "deleteTimeseries", next_seq(), sid, &[&s2_path]),
        )
        .await,
    );
    assert_eq!(st.code, 200, "deleteTimeseries failed: {st:?}");

    let st: TsStatus = decode_reply(
        proto,
        exchange_frame(
            &mut stream,
            &encode_i64_str_list_call(proto, "deleteStorageGroups", next_seq(), sid, &[&drop_db]),
        )
        .await,
    );
    assert_eq!(st.code, 200, "deleteStorageGroups failed: {st:?}");

    // 14. testInsertTablet & testInsertRecord (fast no-op benchmark RPCs)
    let st: TsStatus = call_struct(
        &mut stream,
        proto,
        "testInsertTablet",
        next_seq(),
        Some(&TsInsertTabletReq::default()),
    )
    .await;
    assert_eq!(st.code, 200);
    let st: TsStatus = call_struct(
        &mut stream,
        proto,
        "testInsertRecord",
        next_seq(),
        Some(&TsInsertRecordReq::default()),
    )
    .await;
    assert_eq!(st.code, 200);

    // 15. fetchAllConnectionsInfo & getBackupConfiguration
    let conns: TsConnectionInfoResp = call_struct::<TsStatus, TsConnectionInfoResp>(
        &mut stream,
        proto,
        "fetchAllConnectionsInfo",
        next_seq(),
        None,
    )
    .await;
    assert!(
        conns
            .connection_info_list
            .iter()
            .any(|c| c.user_name.as_str() == "root"),
        "expected root in fetchAllConnectionsInfo: {conns:?}"
    );

    let backup: TsBackupConfigurationResp = call_struct::<TsStatus, TsBackupConfigurationResp>(
        &mut stream,
        proto,
        "getBackupConfiguration",
        next_seq(),
        None,
    )
    .await;
    assert_eq!(backup.status.code, 200);
    assert_eq!(backup.enable_operation_sync, Some(false));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thrift_native_session_api_binary_and_compact() {
    let dir = TempDir::new().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::clone(&srv).serve(listener, rx));

    run_native_api_suite(addr, Proto::Binary, "bin").await;
    run_native_api_suite(addr, Proto::Compact, "cmp").await;

    let _ = tx.send(true);
}
