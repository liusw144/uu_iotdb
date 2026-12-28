// Integration tests for M4.4:
// - Table `FORECAST(...)` TVF (TARGETS subquery + PARTITION BY + PRESERVE_INPUT `is_input` +
//   OUTPUT_INTERVAL duration + outer DataFusion WHERE/GROUP BY composition)
// - Tree `CALL INFERENCE(<model>, "<select>", window=tail(N), generateTime=true, outputLength=N)`
// - Tree `SELECT forecast(s1, 'MODEL_ID'='...', 'OUTPUT_LENGTH'='...', 'PRESERVE_INPUT'='...')`
// - Live remote Framed Thrift `IAINodeRPCService::forecast` routing + Prometheus metrics + RBAC

use std::io::{Read, Write};
use std::net::TcpListener as StdTcpListener;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, RestServer, TsBlock, TsColumn};
use iotdb_thrift::ainode::{TForecastReq, TForecastResp};
use iotdb_thrift::client::{TsExecuteStatementReq, TsExecuteStatementResp, TsOpenSessionReq};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::{AHashMap, FastStr};
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::enums::TSDataType;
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

fn open_session(server: &ClientRpcServer, user: &str, pass: &str, dialect: &str) -> i64 {
    let mut cfg = AHashMap::default();
    cfg.insert(
        FastStr::from("sql_dialect"),
        FastStr::from(dialect.to_string()),
    );
    let resp = server.open_session_req(TsOpenSessionReq {
        client_protocol: iotdb_thrift::client::TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: FastStr::from("UTC"),
        username: FastStr::from(user.to_string()),
        password: Some(FastStr::from(pass.to_string())),
        configuration: Some(cfg),
    });
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    resp.session_id.unwrap()
}

fn exec_sql(server: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    server.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: FastStr::from(sql.to_string()),
        statement_id: 1,
        ..Default::default()
    })
}

fn decode_time_and_doubles(resp: &TsExecuteStatementResp) -> (Vec<i64>, Vec<f64>) {
    let mut times = Vec::new();
    let mut vals = Vec::new();
    for raw in resp.query_result.as_deref().unwrap_or(&[]) {
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
        times.extend_from_slice(&blk.times);
        if let Some(col) = blk.columns.first() {
            for v in &col.values {
                let f = match v {
                    Some(TsValue::Double(x)) => *x,
                    Some(TsValue::Float(x)) => f64::from(*x),
                    Some(TsValue::Int32(x)) => f64::from(*x),
                    Some(TsValue::Int64(x)) => *x as f64,
                    other => panic!("unexpected value: {other:?}"),
                };
                vals.push(f);
            }
        }
    }
    (times, vals)
}

fn spawn_mock_forecast_ainode(
    stop: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    base_val: f64,
) -> (u16, std::thread::JoinHandle<()>) {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    listener.set_nonblocking(true).unwrap();

    let handle = std::thread::spawn(move || {
        while !stop.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let calls = Arc::clone(&calls);
                    std::thread::spawn(move || {
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
                        let mut len_buf = [0u8; 4];
                        if stream.read_exact(&mut len_buf).is_err() {
                            return;
                        }
                        let len = i32::from_be_bytes(len_buf) as usize;
                        let mut body = vec![0u8; len];
                        if stream.read_exact(&mut body).is_err() {
                            return;
                        }
                        let mut raw = Bytes::from(body);
                        let mut iprot = TBinaryProtocol::new(&mut raw, true);
                        let msg = iprot.read_message_begin().unwrap();
                        assert_eq!(msg.name.as_str(), "forecast");
                        iprot.read_struct_begin().unwrap();
                        let mut req = TForecastReq::default();
                        loop {
                            let f = iprot.read_field_begin().unwrap();
                            if f.field_type == TType::Stop {
                                break;
                            }
                            if matches!(f.id, Some(-1) | Some(1)) {
                                req = TForecastReq::decode(&mut iprot).unwrap();
                            } else {
                                iprot.skip(f.field_type).unwrap();
                            }
                            iprot.read_field_end().unwrap();
                        }
                        iprot.read_struct_end().unwrap();
                        iprot.read_message_end().unwrap();

                        // Verify incoming `input_data` decodes cleanly as a valid TsBlock.
                        let in_blk =
                            TsBlock::deserialize_from_bytes(req.input_data.as_ref()).unwrap();
                        assert!(in_blk.position_count() > 0);
                        calls.fetch_add(1, Ordering::Relaxed);

                        let out_len = req.output_length.max(1) as usize;
                        let n_cols = in_blk.columns.len().max(1);
                        let out_cols: Vec<TsColumn> = (0..n_cols)
                            .map(|_| {
                                TsColumn::new(
                                    TSDataType::Double,
                                    (0..out_len)
                                        .map(|i| Some(TsValue::Double(base_val + i as f64)))
                                        .collect(),
                                )
                            })
                            .collect();
                        let out_blk = TsBlock::new(vec![0; out_len], out_cols).unwrap();
                        let resp = TForecastResp {
                            status: TsStatus {
                                code: TSStatusCode::SuccessStatus.code(),
                                ..Default::default()
                            },
                            forecast_result: Some(vec![Bytes::from(
                                out_blk.serialize_to_bytes().unwrap(),
                            )]),
                        };

                        let mut out = BytesMut::new();
                        {
                            let mut oprot = TBinaryProtocol::new(&mut out, true);
                            oprot
                                .write_message_begin(&TMessageIdentifier {
                                    name: FastStr::from("forecast"),
                                    message_type: TMessageType::Reply,
                                    sequence_number: msg.sequence_number,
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
    (port, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn table_forecast_tvf_standalone_pure_rust_with_partition_and_preserve_input() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(rest_listener, rx).await;
        }
    });

    let sid = open_session(&server, "root", "root", "table");
    assert_eq!(
        exec_sql(&server, sid, "CREATE DATABASE ai_db").status.code,
        200
    );
    assert_eq!(exec_sql(&server, sid, "USE ai_db").status.code, 200);
    assert_eq!(
        exec_sql(
            &server,
            sid,
            "CREATE TABLE metrics (device STRING TAG, temp DOUBLE FIELD)"
        )
        .status
        .code,
        200
    );
    for i in 1..=5i64 {
        let t = i * 1000;
        let v1 = (i * 10) as f64;
        let v2 = 100.0 + (i - 1) as f64 * 5.0;
        assert_eq!(
            exec_sql(
                &server,
                sid,
                &format!("INSERT INTO metrics(time, device, temp) VALUES ({t}, 'd1', {v1})")
            )
            .status
            .code,
            200
        );
        assert_eq!(
            exec_sql(
                &server,
                sid,
                &format!("INSERT INTO metrics(time, device, temp) VALUES ({t}, 'd2', {v2})")
            )
            .status
            .code,
            200
        );
    }

    // 1. Subquery TARGETS without PRESERVE_INPUT via REST `/rest/table/v1/query`.
    let r1 = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"database":"ai_db","sql":"SELECT * FROM FORECAST(TARGETS => (SELECT time, temp FROM metrics WHERE device = 'd1' ORDER BY time), MODEL_ID => 'linear_forecaster', OUTPUT_LENGTH => 4, TIMECOL => 'time', PRESERVE_INPUT => false)"}"#,
    )
    .await;
    assert_eq!(
        r1["column_names"],
        serde_json::json!(["time", "temp"]),
        "{r1}"
    );
    let ds1 = r1["dataset"].as_array().unwrap();
    assert_eq!(ds1.len(), 4, "{r1}");
    assert_eq!(ds1[0][0], 6000);
    assert!((ds1[0][1].as_f64().unwrap() - 60.0).abs() < 1e-6);
    assert_eq!(ds1[3][0], 9000);
    assert!((ds1[3][1].as_f64().unwrap() - 90.0).abs() < 1e-6);

    // 2. Multi-device PARTITION BY + PRESERVE_INPUT => true (`is_input` column) + OUTPUT_INTERVAL => 1s.
    let r2 = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"database":"ai_db","sql":"SELECT * FROM FORECAST(TARGETS => TABLE(metrics PARTITION BY device ORDER BY time), MODEL_ID => 'linear_forecaster', OUTPUT_LENGTH => 3, PRESERVE_INPUT => true, OUTPUT_INTERVAL => 1s) ORDER BY device, time"}"#,
    )
    .await;
    assert_eq!(
        r2["column_names"],
        serde_json::json!(["device", "time", "temp", "is_input"]),
        "{r2}"
    );
    let ds2 = r2["dataset"].as_array().unwrap();
    assert_eq!(ds2.len(), 16, "{r2}"); // 2 devices * (5 input + 3 predicted)
                                       // First 5 rows for d1 have is_input=true; next 3 rows have is_input=false with 60,70,80.
    assert_eq!(ds2[0][0], "d1");
    assert_eq!(ds2[0][3], true);
    assert_eq!(ds2[5][0], "d1");
    assert_eq!(ds2[5][1], 6000);
    assert!((ds2[5][2].as_f64().unwrap() - 60.0).abs() < 1e-6);
    assert_eq!(ds2[5][3], false);
    // d2 predicted row at 6000 = 125.0.
    assert_eq!(ds2[13][0], "d2");
    assert_eq!(ds2[13][1], 6000);
    assert!((ds2[13][2].as_f64().unwrap() - 125.0).abs() < 1e-6);
    assert_eq!(ds2[13][3], false);

    // 3. Outer DataFusion aggregation over FORECAST TVF.
    let r3 = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"database":"ai_db","sql":"SELECT device, COUNT(*) AS cnt FROM FORECAST(TARGETS => TABLE(metrics PARTITION BY device ORDER BY time), MODEL_ID => 'linear_forecaster', OUTPUT_LENGTH => 3, PRESERVE_INPUT => true) WHERE is_input = false GROUP BY device ORDER BY device"}"#,
    )
    .await;
    assert_eq!(
        r3["dataset"],
        serde_json::json!([["d1", 3], ["d2", 3]]),
        "{r3}"
    );
    assert!(server.ainode_inference_total.load(Ordering::Relaxed) >= 5);

    let _ = tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tree_call_inference_and_select_forecast_standalone_and_rbac() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    server.auth.create_user("mallory", "badpass").unwrap();

    let rest_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(rest_listener, rx).await;
        }
    });

    let sid = open_session(&server, "root", "root", "tree");
    assert_eq!(
        exec_sql(&server, sid, "CREATE DATABASE root.ai")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(
            &server,
            sid,
            "CREATE TIMESERIES root.ai.d1.s1 WITH DATATYPE=DOUBLE, ENCODING=GORILLA"
        )
        .status
        .code,
        200
    );
    for i in 1..=10i64 {
        let t = i * 1000;
        let v = (i * 10) as f64;
        assert_eq!(
            exec_sql(
                &server,
                sid,
                &format!("INSERT INTO root.ai.d1(timestamp, s1) VALUES ({t}, {v})")
            )
            .status
            .code,
            200
        );
    }

    // 1. Tree `CALL INFERENCE` via REST `/rest/v2/query`.
    let ci = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"CALL INFERENCE(linear_forecaster, \"SELECT s1 FROM root.ai.d1\", window=tail(5), generateTime=true, outputLength=4)"}"#,
    )
    .await;
    assert_eq!(
        ci["timestamps"],
        serde_json::json!([11000, 12000, 13000, 14000]),
        "{ci}"
    );
    let pred_vals = ci["values"][0].as_array().unwrap();
    assert_eq!(pred_vals.len(), 4);
    assert!((pred_vals[0].as_f64().unwrap() - 110.0).abs() < 1e-6);
    assert!((pred_vals[3].as_f64().unwrap() - 140.0).abs() < 1e-6);

    // 2. Tree `SELECT forecast(...)` with PRESERVE_INPUT='true' via Thrift Tree session.
    let tf = exec_sql(
        &server,
        sid,
        "SELECT forecast(s1, 'MODEL_ID'='linear_forecaster', 'OUTPUT_LENGTH'='3', 'PRESERVE_INPUT'='true') FROM root.ai.d1",
    );
    assert_eq!(tf.status.code, 200);
    let (times, vals) = decode_time_and_doubles(&tf);
    assert_eq!(times.len(), 13);
    assert_eq!(times[0], 1000);
    assert_eq!(times[10], 11000);
    assert!((vals[10] - 110.0).abs() < 1e-6);
    assert_eq!(times[12], 13000);
    assert!((vals[12] - 130.0).abs() < 1e-6);

    // 3. RBAC enforcement: `mallory` without READ_DATA on root.ai.d1.s1 gets NoPermission (803).
    let denied_ci = rest_post(
        rest_addr,
        "/rest/v2/query",
        "mallory",
        "badpass",
        r#"{"sql":"CALL INFERENCE(linear_forecaster, \"SELECT s1 FROM root.ai.d1\", outputLength=2)"}"#,
    )
    .await;
    assert_eq!(denied_ci["code"], TSStatusCode::NoPermission.code());

    let denied_fc = rest_post(
        rest_addr,
        "/rest/v2/query",
        "mallory",
        "badpass",
        r#"{"sql":"SELECT forecast(s1, 'MODEL_ID'='linear_forecaster', 'OUTPUT_LENGTH'='2') FROM root.ai.d1"}"#,
    )
    .await;
    assert_eq!(denied_fc["code"], TSStatusCode::NoPermission.code());

    let _ = tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn table_and_tree_forecast_route_to_live_remote_thrift_ainode() {
    let dir = tempdir().unwrap();
    let ai_stop = Arc::new(AtomicBool::new(false));
    let ai_calls = Arc::new(AtomicUsize::new(0));
    let (ai_port, ai_handle) =
        spawn_mock_forecast_ainode(Arc::clone(&ai_stop), Arc::clone(&ai_calls), 900.0);

    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    server.set_ainode_endpoint(Some(format!("127.0.0.1:{ai_port}")));

    // Seed both Table and Tree data.
    let t_sid = open_session(&server, "root", "root", "table");
    assert_eq!(
        exec_sql(&server, t_sid, "CREATE DATABASE rdb").status.code,
        200
    );
    assert_eq!(exec_sql(&server, t_sid, "USE rdb").status.code, 200);
    assert_eq!(
        exec_sql(
            &server,
            t_sid,
            "CREATE TABLE t (device STRING TAG, val DOUBLE FIELD)"
        )
        .status
        .code,
        200
    );
    for i in 1..=4i64 {
        assert_eq!(
            exec_sql(
                &server,
                t_sid,
                &format!(
                    "INSERT INTO t(time, device, val) VALUES ({}, 'd1', {})",
                    i * 1000,
                    i as f64
                )
            )
            .status
            .code,
            200
        );
    }

    let tr_sid = open_session(&server, "root", "root", "tree");
    assert_eq!(
        exec_sql(&server, tr_sid, "CREATE DATABASE root.r")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(
            &server,
            tr_sid,
            "CREATE TIMESERIES root.r.d1.s1 WITH DATATYPE=DOUBLE, ENCODING=GORILLA"
        )
        .status
        .code,
        200
    );
    for i in 1..=4i64 {
        assert_eq!(
            exec_sql(
                &server,
                tr_sid,
                &format!(
                    "INSERT INTO root.r.d1(timestamp, s1) VALUES ({}, {})",
                    i * 1000,
                    i as f64
                )
            )
            .status
            .code,
            200
        );
    }

    // 1. Table `FORECAST(...)` TVF -> routes to live remote Thrift AINode.
    let r_table = exec_sql(
        &server,
        t_sid,
        "SELECT * FROM FORECAST(TARGETS => (SELECT time, val FROM t ORDER BY time), MODEL_ID => 'timer_xl', OUTPUT_LENGTH => 3)",
    );
    assert_eq!(r_table.status.code, 200, "{:?}", r_table.status.message);
    let blk = TsBlock::deserialize_from_bytes(r_table.query_result.unwrap()[0].as_ref()).unwrap();
    assert_eq!(blk.position_count(), 3);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Timestamp(5000)));
    assert_eq!(blk.columns[1].values[0], Some(TsValue::Double(900.0)));
    assert_eq!(blk.columns[1].values[2], Some(TsValue::Double(902.0)));

    // 2. Tree `SELECT forecast(...)` -> routes to live remote Thrift AINode.
    let r_tree_fc = exec_sql(
        &server,
        tr_sid,
        "SELECT forecast(s1, 'MODEL_ID'='timer_xl', 'OUTPUT_LENGTH'='3') FROM root.r.d1",
    );
    assert_eq!(r_tree_fc.status.code, 200);
    let (t2, v2) = decode_time_and_doubles(&r_tree_fc);
    assert_eq!(t2, vec![5000, 6000, 7000]);
    assert_eq!(v2, vec![900.0, 901.0, 902.0]);

    // 3. Tree `CALL INFERENCE` -> routes to live remote Thrift AINode.
    let r_tree_ci = exec_sql(
        &server,
        tr_sid,
        "CALL INFERENCE(timer_xl, \"SELECT s1 FROM root.r.d1\", generateTime=true, outputLength=3)",
    );
    assert_eq!(r_tree_ci.status.code, 200);
    let (t3, v3) = decode_time_and_doubles(&r_tree_ci);
    assert_eq!(t3, vec![5000, 6000, 7000]);
    assert_eq!(v3, vec![900.0, 901.0, 902.0]);

    assert_eq!(ai_calls.load(Ordering::Relaxed), 3);

    ai_stop.store(true, Ordering::Relaxed);
    let _ = ai_handle.join();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tree_forecast_and_call_inference_reverse_limit_pushdown_on_large_history() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let sid = open_session(&server, "root", "root", "tree");

    assert_eq!(
        exec_sql(&server, sid, "CREATE DATABASE root.hist")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(
            &server,
            sid,
            "CREATE TIMESERIES root.hist.d1.s1 WITH DATATYPE=DOUBLE, ENCODING=PLAIN"
        )
        .status
        .code,
        200
    );

    // Insert 6,000 points across multiple flushes (exceeding MAX_AINODE_INPUT_POINTS = 2880)
    // and verify reverse LIMIT pushdown returns exact tail-anchored forecasts in ascending order.
    let mut batch = Vec::with_capacity(500);
    for i in 1..=6_000i64 {
        batch.push(format!("({}, {})", i * 1000, i as f64));
        if batch.len() == 500 {
            let sql = format!(
                "INSERT INTO root.hist.d1(timestamp, s1) VALUES {}",
                batch.join(",")
            );
            assert_eq!(exec_sql(&server, sid, &sql).status.code, 200);
            batch.clear();
            if i % 2_000 == 0 {
                server.storage.flush_all().unwrap();
            }
        }
    }

    // 1. Tree `SELECT forecast(...)` -> tail-anchored at t=6,000,000 -> predicts 6,001,000..6,003,000.
    let r_fc = exec_sql(
        &server,
        sid,
        "SELECT forecast(s1, 'MODEL_ID'='holtwinters', 'OUTPUT_LENGTH'='3') FROM root.hist.d1",
    );
    assert_eq!(r_fc.status.code, 200, "{:?}", r_fc.status.message);
    let (fc_t, fc_v) = decode_time_and_doubles(&r_fc);
    assert_eq!(fc_t, vec![6_001_000, 6_002_000, 6_003_000]);
    assert!(
        (fc_v[0] - 6001.0).abs() < 1.0 && (fc_v[2] - 6003.0).abs() < 1.0,
        "unexpected forecast values: {fc_v:?}"
    );

    // 2. Tree `CALL INFERENCE(..., window=tail(12))` -> pushes down `ORDER BY time DESC LIMIT 12`.
    let r_ci = exec_sql(
        &server,
        sid,
        "CALL INFERENCE(holtwinters, \"SELECT s1 FROM root.hist.d1\", window=tail(12), generateTime=true, outputLength=3)",
    );
    assert_eq!(r_ci.status.code, 200, "{:?}", r_ci.status.message);
    let (ci_t, ci_v) = decode_time_and_doubles(&r_ci);
    assert_eq!(ci_t, vec![6_001_000, 6_002_000, 6_003_000]);
    assert!(
        (ci_v[0] - 6001.0).abs() < 1.0 && (ci_v[2] - 6003.0).abs() < 1.0,
        "unexpected CALL INFERENCE values: {ci_v:?}"
    );

    // 3. Tree `CALL INFERENCE(..., window=head(10))` -> pushes down `LIMIT 10` (anchored at t=10,000).
    let r_head = exec_sql(
        &server,
        sid,
        "CALL INFERENCE(holtwinters, \"SELECT s1 FROM root.hist.d1\", window=head(10), generateTime=true, outputLength=2)",
    );
    assert_eq!(r_head.status.code, 200, "{:?}", r_head.status.message);
    let (hd_t, _) = decode_time_and_doubles(&r_head);
    assert_eq!(hd_t, vec![11_000, 12_000]);
}
