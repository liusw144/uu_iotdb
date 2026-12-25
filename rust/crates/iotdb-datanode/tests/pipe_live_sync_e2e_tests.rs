// Integration tests for M5.1:
// - Pipe SQL lifecycle (`CREATE/START/STOP/DROP/SHOW PIPES`, `SHOW CREATE PIPE`), RBAC, and
//   IoTDB 2.0.12 non-blocking `DROP PIPE` against unreachable sink
// - Fast `**` wildcard matching
// - Two live TCP DataNodes syncing historical pinned TsFiles + realtime incremental writes
// - Receiver disk-full (`ReadOnly`) exponential backoff + zero-loss automatic resume
// - Legacy `sendPipeData` Thrift Binary receiver interop

use std::io::{Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, RestServer};
use iotdb_plugin_host::{fast_wildcard_match_pattern, PipePayload};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::FastStr;
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipe_sql_lifecycle_rbac_nonblocking_drop_and_fast_wildcard() {
    // 1. Verify 2.0.12 fast `**` wildcard matching.
    assert!(fast_wildcard_match_pattern("root.**", "root.a.b.c"));
    assert!(fast_wildcard_match_pattern("root.sync.**", "root.sync"));
    assert!(fast_wildcard_match_pattern(
        "root.sync.**",
        "root.sync.d1.s1"
    ));
    assert!(!fast_wildcard_match_pattern(
        "root.sync.**",
        "root.sync2.d1"
    ));
    assert!(!fast_wildcard_match_pattern(
        "root.sync.**",
        "root.other.d1"
    ));

    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    server.auth.create_user("guest", "guest123").unwrap();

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

    // 2. RBAC: unprivileged `guest` denied CREATE PIPE and SHOW PIPES.
    let denied = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "guest",
        "guest123",
        r#"{"sql":"CREATE PIPE p_bad WITH SINK ('node-urls'='127.0.0.1:1')"}"#,
    )
    .await;
    assert_eq!(denied["code"], TSStatusCode::NoPermission.code());

    let denied_show = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "guest",
        "guest123",
        r#"{"sql":"SHOW PIPES"}"#,
    )
    .await;
    assert_eq!(denied_show["code"], TSStatusCode::NoPermission.code());

    // 3. Create Pipe against an unreachable dead port, verify SHOW PIPES & SHOW CREATE PIPE,
    //    STOP/START, and verify non-blocking DROP PIPE returns immediately (< 500ms).
    let dead_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let create_sql = format!(
        "CREATE PIPE p_dead WITH SOURCE ('pattern'='root.demo.**') WITH SINK ('node-urls'='127.0.0.1:{dead_port}', 'initial-backoff-ms'='100')"
    );
    let r = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "root",
        "root",
        &serde_json::json!({ "sql": create_sql }).to_string(),
    )
    .await;
    assert_eq!(r["code"], 200, "{r}");

    let show_create = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW CREATE PIPE p_dead"}"#,
    )
    .await;
    assert_eq!(show_create["dataset"][0][0], "p_dead", "{show_create}");
    assert!(
        show_create["dataset"][0][1]
            .as_str()
            .unwrap()
            .contains("CREATE PIPE p_dead"),
        "{show_create}"
    );

    let stop_r = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"STOP PIPE p_dead"}"#,
    )
    .await;
    assert_eq!(stop_r["code"], 200);

    let show_stopped = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW PIPES p_dead"}"#,
    )
    .await;
    assert_eq!(show_stopped["dataset"][0][2], "STOPPED", "{show_stopped}");

    let start_r = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        r#"{"sql":"START PIPE p_dead"}"#,
    )
    .await;
    assert_eq!(start_r["code"], 200);

    let t0 = Instant::now();
    let drop_r = rest_post(
        rest_addr,
        "/rest/table/v1/nonQuery",
        "root",
        "root",
        r#"{"sql":"DROP PIPE p_dead"}"#,
    )
    .await;
    assert_eq!(drop_r["code"], 200);
    assert!(
        t0.elapsed() < Duration::from_millis(500),
        "DROP PIPE must be non-blocking even against dead sink"
    );

    let show_after = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        r#"{"sql":"SHOW PIPES"}"#,
    )
    .await;
    assert_eq!(show_after["dataset"], serde_json::json!([]));

    let _ = tx.send(true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pipe_two_datanodes_live_historical_tsfile_and_realtime_sync_with_disconnect_resume() {
    let dir = tempdir().unwrap();
    let src_srv = Arc::new(ClientRpcServer::open(dir.path().join("src_dn")).unwrap());
    let dst_srv = Arc::new(ClientRpcServer::open(dir.path().join("dst_dn")).unwrap());

    let src_thrift_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let src_rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let src_rest_addr = src_rest_l.local_addr().unwrap();

    let dst_thrift_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_thrift_port = dst_thrift_l.local_addr().unwrap().port();
    let dst_rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dst_rest_addr = dst_rest_l.local_addr().unwrap();

    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn({
        let s = Arc::clone(&src_srv);
        let rx = rx.clone();
        async move {
            let _ = s.serve(src_thrift_l, rx).await;
        }
    });
    tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&src_srv)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(src_rest_l, rx).await;
        }
    });
    tokio::spawn({
        let s = Arc::clone(&dst_srv);
        let rx = rx.clone();
        async move {
            let _ = s.serve(dst_thrift_l, rx).await;
        }
    });
    tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&dst_srv)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(dst_rest_l, rx).await;
        }
    });

    // 1. Seed HISTORICAL data on src_dn (`root.sync.d1.s1` + filtered-out `root.other.d2.s1`) and FLUSH to closed TsFiles!
    for sql in [
        "CREATE DATABASE root.sync",
        "CREATE TIMESERIES root.sync.d1.s1 WITH DATATYPE=DOUBLE, ENCODING=GORILLA",
        "CREATE DATABASE root.other",
        "CREATE TIMESERIES root.other.d2.s1 WITH DATATYPE=DOUBLE, ENCODING=GORILLA",
    ] {
        let r = rest_post(
            src_rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({ "sql": sql }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "{r}");
    }
    for i in 1..=20i64 {
        let t = i * 1000;
        let v = (i * 10) as f64;
        let r = rest_post(
            src_rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({
                "sql": format!("INSERT INTO root.sync.d1(timestamp, s1) VALUES ({t}, {v})")
            })
            .to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "{r}");
    }
    for i in 1..=5i64 {
        let r = rest_post(
            src_rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({
                "sql": format!("INSERT INTO root.other.d2(timestamp, s1) VALUES ({}, {})", i * 1000, i as f64)
            })
            .to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "{r}");
    }
    src_srv.storage.flush_all().unwrap();

    // 2. Create live Pipe from src_dn -> dst_dn filtering `root.sync.**`.
    let create_pipe_sql = format!(
        "CREATE PIPE p_live WITH SOURCE ('pattern'='root.sync.**', 'history.enable'='true', 'realtime.enable'='true') WITH SINK ('node-urls'='127.0.0.1:{dst_thrift_port}', 'username'='root', 'password'='root', 'initial-backoff-ms'='100', 'max-backoff-ms'='400')"
    );
    let cp = rest_post(
        src_rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        &serde_json::json!({ "sql": create_pipe_sql }).to_string(),
    )
    .await;
    assert_eq!(cp["code"], 200, "{cp}");

    // Wait for historical pinned TsFile to stream & load into dst_dn.
    let mut hist_ok = false;
    for _ in 0..50 {
        let q = rest_post(
            dst_rest_addr,
            "/rest/v2/query",
            "root",
            "root",
            r#"{"sql":"SELECT s1 FROM root.sync.d1"}"#,
        )
        .await;
        if q.get("timestamps")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            == Some(20)
        {
            assert_eq!(q["timestamps"][0], 1000);
            assert_eq!(q["timestamps"][19], 20000);
            assert_eq!(q["values"][0][19], 200.0);
            hist_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        hist_ok,
        "historical TsFile failed to sync from src_dn to dst_dn"
    );

    // Verify `root.other` was filtered out by `root.sync.**`.
    let q_other = rest_post(
        dst_rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        r#"{"sql":"SELECT s1 FROM root.other.d2"}"#,
    )
    .await;
    assert!(
        q_other
            .get("timestamps")
            .and_then(|v| v.as_array())
            .map(|a| a.is_empty())
            .unwrap_or(true),
        "root.other must not be synced: {q_other}"
    );

    // 3. Realtime incremental writes (no flush!) -> streamed via `pipeTransfer(TabletRaw)`.
    for i in 21..=30i64 {
        let t = i * 1000;
        let v = (i * 10) as f64;
        let r = rest_post(
            src_rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({
                "sql": format!("INSERT INTO root.sync.d1(timestamp, s1) VALUES ({t}, {v})")
            })
            .to_string(),
        )
        .await;
        assert_eq!(r["code"], 200);
    }

    let mut rt_ok = false;
    for _ in 0..50 {
        let q = rest_post(
            dst_rest_addr,
            "/rest/v2/query",
            "root",
            "root",
            r#"{"sql":"SELECT s1 FROM root.sync.d1"}"#,
        )
        .await;
        if q.get("timestamps")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            == Some(30)
        {
            assert_eq!(q["timestamps"][29], 30000);
            assert_eq!(q["values"][0][29], 300.0);
            rt_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        rt_ok,
        "realtime writes failed to sync from src_dn to dst_dn"
    );

    // 4. Simulate receiver disk-full (`ReadOnly`) -> backoff engages without losing buffered events,
    //    then recover receiver and confirm all 5 buffered points arrive with 0 loss!
    dst_srv.storage.set_read_only(true);
    for i in 31..=35i64 {
        let t = i * 1000;
        let v = (i * 10) as f64;
        let r = rest_post(
            src_rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({
                "sql": format!("INSERT INTO root.sync.d1(timestamp, s1) VALUES ({t}, {v})")
            })
            .to_string(),
        )
        .await;
        assert_eq!(r["code"], 200);
    }

    let mut saw_backoff = false;
    for _ in 0..30 {
        if let Some(bo) = src_srv.pipe_runtime.backoff_state("p_live") {
            if bo.consecutive_failures >= 1 {
                saw_backoff = true;
                break;
            }
        }
        tokio::time::sleep(Duration::from_millis(80)).await;
    }
    assert!(
        saw_backoff,
        "Pipe must record backoff failures when receiver is ReadOnly"
    );

    // Recover receiver -> backoff clears and all 35 points converge!
    dst_srv.storage.set_read_only(false);
    let mut resume_ok = false;
    for _ in 0..60 {
        let q = rest_post(
            dst_rest_addr,
            "/rest/v2/query",
            "root",
            "root",
            r#"{"sql":"SELECT s1 FROM root.sync.d1"}"#,
        )
        .await;
        if q.get("timestamps")
            .and_then(|v| v.as_array())
            .map(|a| a.len())
            == Some(35)
        {
            assert_eq!(q["timestamps"][34], 35000);
            assert_eq!(q["values"][0][34], 350.0);
            resume_ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        resume_ok,
        "Pipe failed to auto-resume after receiver recovered"
    );

    // 5. Verify legacy `sendPipeData` RPC on dst_dn Thrift port returns 200 OK on HandshakeV2 frame.
    let status_code = tokio::task::spawn_blocking(move || {
        let mut s = StdTcpStream::connect(("127.0.0.1", dst_thrift_port)).unwrap();
        s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let frame_bytes = PipePayload::HandshakeV2 {
            timestamp_precision: "ms".into(),
            cluster_id: "test".into(),
            username: "root".into(),
            password: "root".into(),
        }
        .to_frame()
        .encode();
        let mut payload = BytesMut::new();
        {
            let mut oprot = TBinaryProtocol::new(&mut payload, true);
            oprot
                .write_message_begin(&TMessageIdentifier {
                    name: FastStr::from("sendPipeData"),
                    message_type: TMessageType::Call,
                    sequence_number: 1,
                })
                .unwrap();
            oprot
                .write_struct_begin(&TStructIdentifier {
                    name: "sendPipeData_args",
                })
                .unwrap();
            oprot.write_field_begin(TType::Binary, 1).unwrap();
            oprot.write_bytes(Bytes::from(frame_bytes)).unwrap();
            oprot.write_field_end().unwrap();
            oprot.write_field_stop().unwrap();
            oprot.write_struct_end().unwrap();
            oprot.write_message_end().unwrap();
        }
        let mut wire = BytesMut::with_capacity(4 + payload.len());
        wire.put_i32(payload.len() as i32);
        wire.put_slice(&payload);
        s.write_all(&wire).unwrap();
        s.flush().unwrap();

        let mut len_buf = [0u8; 4];
        s.read_exact(&mut len_buf).unwrap();
        let rlen = i32::from_be_bytes(len_buf) as usize;
        let mut rbody = vec![0u8; rlen];
        s.read_exact(&mut rbody).unwrap();
        let mut raw = Bytes::from(rbody);
        let mut iprot = TBinaryProtocol::new(&mut raw, true);
        let _ = iprot.read_message_begin().unwrap();
        iprot.read_struct_begin().unwrap();
        let mut st = TsStatus::default();
        loop {
            let f = iprot.read_field_begin().unwrap();
            if f.field_type == TType::Stop {
                break;
            }
            if f.id == Some(0) {
                st = TsStatus::decode(&mut iprot).unwrap();
            } else {
                iprot.skip(f.field_type).unwrap();
            }
            iprot.read_field_end().unwrap();
        }
        st.code
    })
    .await
    .unwrap();
    assert_eq!(status_code, TSStatusCode::SuccessStatus.code());

    let _ = tx.send(true);
}
