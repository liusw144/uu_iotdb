// Pre-release v0.6.0 security, crypto, protocol, RBAC, and runtime hardening regression suite.
// Covers P0-1 .. P0-5 and P1-1 .. P1-7 fixes verified before tagging v0.6.0.

use std::io::{Read, Write};
use std::net::TcpStream as StdTcpStream;
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    escape_ldap_dn_value, ClientRpcServer, LdapAuthConfig, LdapAuthProvider,
    PipeSubscribeRequestType, RestServer, SubscribePollBody,
};
use iotdb_storage::{
    StorageTier, TierDirConfig, TieredStoragePolicy, TsFileManager, TsFileResource,
};
use iotdb_thrift::client::{
    TPipeSubscribeReq, TPipeSubscribeResp, TPipeTransferReq, TPipeTransferResp,
};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::FastStr;
use iotdb_tools::{load_tsfile_remote, BatchConnConfig};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::device_id::DeviceID;
use tsfile::encrypt::EncryptConfig;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::writer::{ChunkWriter, TsFileIOWriter};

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

fn send_raw_pipe_transfer(s: &mut StdTcpStream, req: &TPipeTransferReq) -> TPipeTransferResp {
    let mut payload = BytesMut::with_capacity(256);
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        oprot
            .write_message_begin(&TMessageIdentifier::new(
                FastStr::from_static_str("pipeTransfer"),
                TMessageType::Call,
                1,
            ))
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
    let mut framed = BytesMut::with_capacity(4 + payload.len());
    framed.put_u32(payload.len() as u32);
    framed.put_slice(&payload);
    s.write_all(&framed).unwrap();
    s.flush().unwrap();

    let mut len_b = [0u8; 4];
    s.read_exact(&mut len_b).unwrap();
    let n = u32::from_be_bytes(len_b) as usize;
    let mut resp_b = vec![0u8; n];
    s.read_exact(&mut resp_b).unwrap();
    let mut bytes = Bytes::from(resp_b);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let _ = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut out = TPipeTransferResp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            out = TPipeTransferResp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    out
}

fn send_raw_pipe_subscribe(s: &mut StdTcpStream, req: &TPipeSubscribeReq) -> TPipeSubscribeResp {
    let mut payload = BytesMut::with_capacity(256);
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        oprot
            .write_message_begin(&TMessageIdentifier::new(
                FastStr::from_static_str("pipeSubscribe"),
                TMessageType::Call,
                1,
            ))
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
    let mut framed = BytesMut::with_capacity(4 + payload.len());
    framed.put_u32(payload.len() as u32);
    framed.put_slice(&payload);
    s.write_all(&framed).unwrap();
    s.flush().unwrap();

    let mut len_b = [0u8; 4];
    s.read_exact(&mut len_b).unwrap();
    let n = u32::from_be_bytes(len_b) as usize;
    let mut resp_b = vec![0u8; n];
    s.read_exact(&mut resp_b).unwrap();
    let mut bytes = Bytes::from(resp_b);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let _ = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut out = TPipeSubscribeResp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            out = TPipeSubscribeResp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    out
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn utf8_multibyte_chinese_in_tumble_tvf_and_asof_join_no_panic_no_mojibake() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h_rest = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    for sql in [
        "CREATE DATABASE utf8_db",
        "CREATE TABLE utf8_db.readings (time TIMESTAMP TIME, station TAG, note STRING FIELD, temp DOUBLE FIELD)",
        "CREATE TABLE utf8_db.limits (time TIMESTAMP TIME, station TAG, label STRING FIELD, hi DOUBLE FIELD)",
        "INSERT INTO utf8_db.readings(time, station, note, temp) VALUES (1000, '北京站', '中文载荷—正常', 25.5), (1500, '北京站', '中文载荷—偏高', 27.5)",
        "INSERT INTO utf8_db.limits(time, station, label, hi) VALUES (900, '北京站', '阈值—上限', 30.0)",
    ] {
        let r = rest_post(
            rest_addr,
            "/rest/table/v1/nonQuery",
            "root",
            "root",
            &json!({ "sql": sql, "database": "utf8_db" }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "sql={sql} resp={r}");
    }

    // 1. Multi-byte UTF-8 comment + Chinese literal before `FROM TUMBLE(...)` (regression for P0-1).
    let tvf_sql = "/* 华北监测窗口统计 — UTF8 */ SELECT window_start, COUNT(*) AS cnt FROM TUMBLE(DATA => readings, TIMECOL => 'time', SIZE => 1s) WHERE station = '北京站' GROUP BY window_start";
    let tvf_r = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        &json!({ "sql": tvf_sql, "database": "utf8_db" }).to_string(),
    )
    .await;
    assert_eq!(
        tvf_r["dataset"].as_array().map(|a| a.len()),
        Some(1),
        "tvf_r={tvf_r}"
    );

    // 2. Multi-byte UTF-8 Chinese string literals inside `ASOF(TOLERANCE ...)` query (regression for P0-1 mojibake).
    let asof_sql = "SELECT r.station, r.note, l.label, r.temp FROM readings r ASOF(TOLERANCE 1000ms) JOIN limits l ON r.station = l.station AND r.time >= l.time WHERE r.note = '中文载荷—正常'";
    let asof_r = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "root",
        "root",
        &json!({ "sql": asof_sql, "database": "utf8_db" }).to_string(),
    )
    .await;
    let rows = asof_r["dataset"]
        .as_array()
        .unwrap_or_else(|| panic!("asof_r={asof_r}"));
    assert_eq!(rows.len(), 1, "asof_r={asof_r}");
    assert_eq!(rows[0][0], "北京站");
    assert_eq!(rows[0][1], "中文载荷—正常");
    assert_eq!(rows[0][2], "阈值—上限");

    let _ = tx.send(true);
    let _ = h_rest.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unauthenticated_pipe_transfer_and_pipe_subscribe_rejected_and_show_pipes_masks_password() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rpc_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rpc_addr = rpc_l.local_addr().unwrap();
    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);

    let h_rpc = tokio::spawn({
        let s = Arc::clone(&server);
        let rx = rx.clone();
        async move {
            let _ = s.serve(rpc_l, rx).await;
        }
    });
    let h_rest = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        let rx = rx.clone();
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    // 1. Unauthenticated pipeTransfer data frame (`type = 10` TabletRaw) must return NotLogin (800).
    let (pt_code, ps_code) = tokio::task::spawn_blocking(move || {
        let mut s1 = StdTcpStream::connect(rpc_addr).unwrap();
        s1.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let pt_resp = send_raw_pipe_transfer(
            &mut s1,
            &TPipeTransferReq {
                version: 1,
                r#type: 10, // TabletRaw without prior HandshakeV2
                body: Bytes::from_static(b"{}"),
            },
        );

        let mut s2 = StdTcpStream::connect(rpc_addr).unwrap();
        s2.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let poll_body = serde_json::to_vec(&SubscribePollBody {
            consumer_id: "c1".into(),
            consumer_group_id: "g1".into(),
            topic_names: vec!["t1".into()],
            max_messages: 10,
        })
        .unwrap();
        let ps_resp = send_raw_pipe_subscribe(
            &mut s2,
            &TPipeSubscribeReq {
                version: 1,
                r#type: PipeSubscribeRequestType::Poll as i16,
                body: Some(Bytes::from(poll_body)),
            },
        );
        (pt_resp.status.code, ps_resp.status.code)
    })
    .await
    .unwrap();

    assert_eq!(pt_code, TSStatusCode::NotLogin.code());
    assert_eq!(ps_code, TSStatusCode::NotLogin.code());

    // 2. Password masking in `SHOW PIPES` and `SHOW CREATE PIPE`.
    let create_pipe = "CREATE PIPE sec_pipe WITH SOURCE ('source'='iotdb-source', 'pattern'='root.sec.**') WITH SINK ('sink'='iotdb-thrift-sink', 'node-urls'='127.0.0.1:65530', 'user'='root', 'password'='TopSecretPassword!42')";
    let cr = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        &json!({ "sql": create_pipe }).to_string(),
    )
    .await;
    assert_eq!(cr["code"], 200, "cr={cr}");
    // Stop pipe immediately so it doesn't retry 127.0.0.1:65530 in background.
    let _ = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        &json!({ "sql": "STOP PIPE sec_pipe" }).to_string(),
    )
    .await;

    let show_pipes = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        &json!({ "sql": "SHOW PIPES" }).to_string(),
    )
    .await;
    let show_pipes_str = show_pipes.to_string();
    assert!(
        !show_pipes_str.contains("TopSecretPassword!42"),
        "password leaked in SHOW PIPES: {show_pipes_str}"
    );
    assert!(
        show_pipes_str.contains("******"),
        "expected masked password in SHOW PIPES: {show_pipes_str}"
    );

    let show_create = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        &json!({ "sql": "SHOW CREATE PIPE sec_pipe" }).to_string(),
    )
    .await;
    let show_create_str = show_create.to_string();
    assert!(
        !show_create_str.contains("TopSecretPassword!42"),
        "password leaked in SHOW CREATE PIPE: {show_create_str}"
    );
    assert!(show_create_str.contains("******"));

    let _ = tx.send(true);
    let _ = h_rpc.await;
    let _ = h_rest.await;
}

#[test]
fn ctr_encryption_keystream_disjoint_across_chunk_offsets_with_low_iv_bits() {
    let key = *b"0123456789abcdef";
    // Under the old `(iv ^ chunk_offset) + block_idx` counter, iv ending in `0x02` caused
    // `(chunk_offset=0, block=0)` -> `(2 ^ 0) + 0 = 2` and `(chunk_offset=2, block=2)` -> `(2 ^ 2) + 2 = 2`!
    let mut iv = [0u8; 16];
    iv[15] = 2;

    for cfg in [EncryptConfig::aes128(key, iv), EncryptConfig::sm4(key, iv)] {
        let zeros = [0u8; 64]; // 4 blocks of 16 bytes -> pure keystream
        let ks_chunk0 = cfg.apply_ctr(0, &zeros);
        let ks_chunk2 = cfg.apply_ctr(2, &zeros);
        // Compare block 0 of chunk_offset=0 against block 2 of chunk_offset=2 (and every block pair).
        for b0 in 0..4 {
            for b2 in 0..4 {
                assert_ne!(
                    &ks_chunk0[b0 * 16..(b0 + 1) * 16],
                    &ks_chunk2[b2 * 16..(b2 + 1) * 16],
                    "CTR keystream collision for {:?} between chunk0 block {b0} and chunk2 block {b2}",
                    cfg.algorithm
                );
            }
        }
        // Symmetric decrypt roundtrip.
        let msg = b"UU-IoTDB v0.6.0 collision-free 64+64 CTR test payload!";
        let ct = cfg.apply_ctr(4096, msg);
        assert_ne!(ct.as_slice(), msg.as_slice());
        assert_eq!(cfg.apply_ctr(4096, &ct), msg);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rbac_enforced_on_table_tvf_rest_insert_tablet_and_load_rejects_internal_data_dir() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h_rest = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    // Provision table + unprivileged user `guest`.
    for sql in [
        "CREATE DATABASE sec_db",
        "CREATE TABLE sec_db.secret_metrics (time TIMESTAMP TIME, dev TAG, v DOUBLE FIELD)",
        "INSERT INTO sec_db.secret_metrics(time, dev, v) VALUES (1000, 'd1', 99.0)",
        "CREATE USER guest 'GuestPass123!'",
    ] {
        let r = rest_post(
            rest_addr,
            "/rest/table/v1/nonQuery",
            "root",
            "root",
            &json!({ "sql": sql, "database": "sec_db" }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "sql={sql} resp={r}");
    }

    // 1. Unprivileged `guest` querying Table TVF (`IOTDB_QUERY_EXT` path) MUST get NoPermission (803).
    let tvf_denied = rest_post(
        rest_addr,
        "/rest/table/v1/query",
        "guest",
        "GuestPass123!",
        &json!({
            "sql": "SELECT window_start, COUNT(*) FROM TUMBLE(DATA => secret_metrics, TIMECOL => 'time', SIZE => 1s) GROUP BY window_start",
            "database": "sec_db"
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        tvf_denied["code"],
        TSStatusCode::NoPermission.code(),
        "tvf_denied={tvf_denied}"
    );

    // 2. Unprivileged `guest` calling `/rest/v2/insertTablet` MUST get NoPermission (803).
    let insert_denied = rest_post(
        rest_addr,
        "/rest/v2/insertTablet",
        "guest",
        "GuestPass123!",
        &json!({
            "device": "root.sec_tree.d1",
            "is_aligned": false,
            "measurements": ["temp"],
            "data_types": ["DOUBLE"],
            "timestamps": [1000],
            "values": [[42.0]]
        })
        .to_string(),
    )
    .await;
    assert_eq!(
        insert_denied["code"],
        TSStatusCode::NoPermission.code(),
        "insert_denied={insert_denied}"
    );

    // 3. `LOAD` referencing DataNode's active `data/` directory or `..` traversal MUST be rejected.
    let internal_data_file = dir.path().join("data").join("internal.tsfile");
    std::fs::create_dir_all(internal_data_file.parent().unwrap()).unwrap();
    std::fs::write(&internal_data_file, b"dummy").unwrap();
    let load_internal_sql = format!(
        "LOAD '{}'",
        internal_data_file.to_string_lossy().replace('\\', "/")
    );
    let load_internal_resp = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        &json!({ "sql": load_internal_sql }).to_string(),
    )
    .await;
    assert_eq!(
        load_internal_resp["code"],
        TSStatusCode::IllegalParameter.code(),
        "load_internal_resp={load_internal_resp}"
    );

    let load_traversal_resp = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        &json!({ "sql": "LOAD '../outside/evil.tsfile'" }).to_string(),
    )
    .await;
    assert_eq!(
        load_traversal_resp["code"],
        TSStatusCode::IllegalParameter.code(),
        "load_traversal_resp={load_traversal_resp}"
    );

    let _ = tx.send(true);
    let _ = h_rest.await;
}

#[test]
fn ldap_dn_injection_escaping_and_local_user_fallback() {
    // 1. RFC 4514 DN escaping blocks attribute/RDN injection.
    assert_eq!(
        escape_ldap_dn_value("alice,ou=admins+cn=\"root\""),
        "alice\\,ou\\=admins\\+cn\\=\\\"root\\\""
    );
    assert_eq!(escape_ldap_dn_value("#lead "), "\\#lead\\ ");
    assert_eq!(escape_ldap_dn_value(" normal_user "), "\\ normal_user\\ ");

    // 2. Local RBAC users still authenticate when external LDAP provider fails/unreachable.
    let dir = tempdir().unwrap();
    let server = ClientRpcServer::open(dir.path()).unwrap();
    server
        .auth
        .create_user("local_ops", "LocalSecret#123")
        .unwrap();
    server
        .auth
        .set_external_auth(Some(Arc::new(LdapAuthProvider::new(LdapAuthConfig {
            host: "127.0.0.1".into(),
            port: 1, // unreachable closed port
            bind_dn_template: "uid={username},ou=users,dc=iotdb,dc=local".into(),
            timeout_ms: 200,
            ..Default::default()
        }))));

    // Local user with valid local password succeeds via fallback; bad password fails.
    server
        .auth
        .authenticate("local_ops", "LocalSecret#123")
        .expect("local user fallback should succeed when LDAP is unreachable");
    assert!(server.auth.authenticate("local_ops", "WrongPass").is_err());
    assert!(server
        .auth
        .authenticate("unknown_ldap_user", "AnyPass")
        .is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tree_last_cache_not_poisoned_by_time_filtered_last_and_invalidated_on_write() {
    let dir = tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h_rest = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&server)));
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    for sql in [
        "CREATE DATABASE root.lc",
        "CREATE TIMESERIES root.lc.d1.temp WITH DATATYPE=DOUBLE, ENCODING=PLAIN",
        "INSERT INTO root.lc.d1(timestamp, temp) VALUES (1000, 10.0)",
        "INSERT INTO root.lc.d1(timestamp, temp) VALUES (2000, 20.0)",
    ] {
        let r = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &json!({ "sql": sql }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200);
    }

    // 1. Filtered `SELECT LAST ... WHERE time < 1500` returns t=1000, val=10.0, and MUST NOT poison cache.
    let r_filtered = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        &json!({ "sql": "SELECT LAST temp FROM root.lc.d1 WHERE time < 1500" }).to_string(),
    )
    .await;
    assert_eq!(r_filtered["timestamps"][0], 1000, "r_filtered={r_filtered}");

    // 2. Subsequent unfiltered `SELECT LAST` MUST return true latest point (t=2000, val=20.0).
    let r_latest = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        &json!({ "sql": "SELECT LAST temp FROM root.lc.d1" }).to_string(),
    )
    .await;
    assert_eq!(r_latest["timestamps"][0], 2000, "r_latest={r_latest}");

    // 3. Foreground write invalidates TreeLastCache so next `SELECT LAST` sees t=3000.
    let r_ins = rest_post(
        rest_addr,
        "/rest/v2/nonQuery",
        "root",
        "root",
        &json!({ "sql": "INSERT INTO root.lc.d1(timestamp, temp) VALUES (3000, 30.0)" })
            .to_string(),
    )
    .await;
    assert_eq!(r_ins["code"], 200);

    let r_after_write = rest_post(
        rest_addr,
        "/rest/v2/query",
        "root",
        "root",
        &json!({ "sql": "SELECT LAST temp FROM root.lc.d1" }).to_string(),
    )
    .await;
    assert_eq!(
        r_after_write["timestamps"][0], 3000,
        "r_after_write={r_after_write}"
    );

    let _ = tx.send(true);
    let _ = h_rest.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tiered_storage_preserves_partition_hierarchy_and_tools_load_deletes_on_success() {
    let dir = tempdir().unwrap();

    // 1. TieredStoragePolicy preserves relative `<seq>/<db>/<region>/<partition>/` hierarchy across partitions.
    let hot_dir = dir.path().join("hot");
    let warm_dir = dir.path().join("warm");
    let p0_file = hot_dir
        .join("sequence")
        .join("root.tier")
        .join("0")
        .join("100")
        .join("1-1-0-0.tsfile");
    let p1_file = hot_dir
        .join("sequence")
        .join("root.tier")
        .join("0")
        .join("101")
        .join("1-1-0-0.tsfile");
    std::fs::create_dir_all(p0_file.parent().unwrap()).unwrap();
    std::fs::create_dir_all(p1_file.parent().unwrap()).unwrap();
    std::fs::write(&p0_file, b"partition-100").unwrap();
    std::fs::write(&p1_file, b"partition-101").unwrap();

    let mut mgr = TsFileManager::new();
    let tier_dev = DeviceID::from_path_str("root.tier.d1").unwrap();
    for (part_id, p, payload_ts) in [(100i64, &p0_file, 1_000i64), (101i64, &p1_file, 2_000i64)] {
        let mut res = TsFileResource::new(p.clone(), true);
        res.update_time(&tier_dev, payload_ts);
        res.serialize_to_file().unwrap();
        mgr.add(part_id, res);
    }

    let policy = TieredStoragePolicy::new(vec![
        TierDirConfig {
            tier: StorageTier::Hot,
            dir: hot_dir.clone(),
            max_age_ms: Some(10_000),
            max_bytes: None,
        },
        TierDirConfig {
            tier: StorageTier::Warm,
            dir: warm_dir.clone(),
            max_age_ms: None,
            max_bytes: None,
        },
    ])
    .unwrap();
    let report = policy.migrate_eligible_files(&mut mgr, 100_000).unwrap();
    assert_eq!(report.migrated_files, 2);
    let migrated_p0 = warm_dir
        .join("sequence")
        .join("root.tier")
        .join("0")
        .join("100")
        .join("1-1-0-0.tsfile");
    let migrated_p1 = warm_dir
        .join("sequence")
        .join("root.tier")
        .join("0")
        .join("101")
        .join("1-1-0-0.tsfile");
    assert_eq!(std::fs::read(&migrated_p0).unwrap(), b"partition-100");
    assert_eq!(std::fs::read(&migrated_p1).unwrap(), b"partition-101");

    // 2. `iotdb_tools::load_tsfile_remote` with `on_success = Some("delete")` (`'on-success'='delete'`)
    // actually deletes the external source TsFile after loading.
    let dn = Arc::new(ClientRpcServer::open(dir.path().join("dn")).unwrap());
    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_port = rest_l.local_addr().unwrap().port();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let h_rest = tokio::spawn({
        let r = Arc::new(RestServer::new(Arc::clone(&dn)));
        async move {
            let _ = r.serve(rest_l, rx).await;
        }
    });

    let ext_tsfile = dir.path().join("staging").join("batch_load.tsfile");
    std::fs::create_dir_all(ext_tsfile.parent().unwrap()).unwrap();
    {
        let mut w = TsFileIOWriter::new(&ext_tsfile).unwrap();
        let dev = DeviceID::from_path_str("root.cli_load.d1").unwrap();
        w.start_chunk_group(dev).unwrap();
        let schema = MeasurementSchema::new(
            "val".to_string(),
            TSDataType::Double,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        );
        let mut cw = ChunkWriter::new(schema).unwrap();
        cw.write(1000, &TsValue::Double(77.7)).unwrap();
        let ch = cw.finish_chunk().unwrap().unwrap();
        w.write_chunk(&ch).unwrap();
        w.end_chunk_group().unwrap();
        w.end_file().unwrap();
    }
    assert!(ext_tsfile.exists());

    let ext_clone = ext_tsfile.clone();
    tokio::task::spawn_blocking(move || {
        let cfg = BatchConnConfig {
            host: "127.0.0.1".into(),
            port: rest_port,
            username: "root".into(),
            password: "root".into(),
            dialect: "tree".into(),
            database: None,
        };
        load_tsfile_remote(&cfg, &ext_clone, Some("delete"), Some(1)).unwrap();
    })
    .await
    .unwrap();

    assert!(
        !ext_tsfile.exists(),
        "external TsFile should be deleted when on-success=delete is honored"
    );

    let _ = tx.send(true);
    let _ = h_rest.await;
}
