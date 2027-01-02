// P0 Security Hardening Regression Tests (Prompt 1):
// 1. Thrift session-to-connection binding & anti-hijacking, CSPRNG session_id, auth on
//    fetchAllConnectionsInfo / getBackupConfiguration / fetchMetadata / SHOW QUERIES / fetchResultsV2.
// 2. TCP disconnect cleanup + DROP USER / ALTER USER immediate session revocation.
// 3. REST `/grafana/v2/node` RBAC enforcement & MQTT QoS 1 rejection on RBAC failure.
// 4. PBKDF2-HMAC-SHA256 hashing, transparent legacy MD5 upgrade, min password policy, login backoff.
// 5. Internal cluster 4-port (10710, 10720, 10730, 10760) shared cluster_token enforcement.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::security::cluster_transport::ClusterSecurityConfig;
use iotdb_common::security::PBKDF2_PREFIX;
use iotdb_common::TSStatusCode;
use iotdb_confignode::{
    ConfigControlClient, ConfigControlRequest, ConfigControlServer, ConfigNodeStateMachine,
    NodeManager, PartitionManager, DEFAULT_SERIES_PARTITION_SLOT_NUM,
};
use iotdb_consensus::{
    ConsensusGroupId, IoTConsensusNode, IoTLogEntry, IoTRpcRequest, MultiGroupTcpIoTServer,
    RaftNode, RaftRpcRequest, StateMachine, TcpIoTTransport, TcpRaftServer, TcpRaftTransport,
};
use iotdb_datanode::{
    md5_hex, ClientRpcServer, ClusterPartitionCache, DataNodeInternalRpcClient,
    DataNodeInternalRpcServer, InternalRpcCommand, LdapAuthProvider, MqttBrokerServer, RestServer,
    TreePrivilege,
};
use iotdb_thrift::client::{
    TsBackupConfigurationResp, TsCloseOperationReq, TsCloseSessionReq, TsConnectionInfoResp,
    TsExecuteStatementReq, TsExecuteStatementResp, TsFetchMetadataReq, TsFetchMetadataResp,
    TsFetchResultsReq, TsFetchResultsResp, TsOpenSessionReq, TsOpenSessionResp, TsProtocolVersion,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn send_thrift_raw<Req: Message>(
    stream: &mut TcpStream,
    method: &str,
    seq_id: i32,
    req: Option<&Req>,
) -> (TMessageType, Bytes) {
    let mut payload = BytesMut::with_capacity(256);
    {
        let mut oprot = TBinaryProtocol::new(&mut payload, true);
        oprot
            .write_message_begin(&TMessageIdentifier::new(
                method.to_string().into(),
                TMessageType::Call,
                seq_id,
            ))
            .unwrap();
        oprot
            .write_struct_begin(&TStructIdentifier { name: "args" })
            .unwrap();
        if let Some(r) = req {
            oprot.write_field_begin(TType::Struct, 1).unwrap();
            r.encode(&mut oprot).unwrap();
            oprot.write_field_end().unwrap();
        }
        oprot.write_field_stop().unwrap();
        oprot.write_struct_end().unwrap();
        oprot.write_message_end().unwrap();
    }
    let frame_bytes = payload.freeze();
    let mut wire = BytesMut::with_capacity(4 + frame_bytes.len());
    wire.put_u32(frame_bytes.len() as u32);
    wire.put_slice(&frame_bytes);
    stream.write_all(&wire).await.unwrap();
    stream.flush().await.unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let resp_len = u32::from_be_bytes(len_buf) as usize;
    let mut resp_buf = vec![0u8; resp_len];
    stream.read_exact(&mut resp_buf).await.unwrap();

    let mut bytes = Bytes::from(resp_buf);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let ident = iprot.read_message_begin().unwrap();
    (ident.message_type, bytes)
}

async fn call_thrift<Req: Message, Resp: Message>(
    stream: &mut TcpStream,
    method: &str,
    seq_id: i32,
    req: Option<&Req>,
) -> Resp {
    let (msg_type, mut rest) = send_thrift_raw(stream, method, seq_id, req).await;
    assert_eq!(msg_type, TMessageType::Reply, "expected Reply for {method}");
    let mut iprot = TBinaryProtocol::new(&mut rest, true);
    iprot.read_struct_begin().unwrap();
    let f = iprot.read_field_begin().unwrap();
    assert_eq!(f.id, Some(0), "expected result field 0 for {method}");
    let resp = Resp::decode(&mut iprot).unwrap();
    iprot.read_field_end().unwrap();
    let stop = iprot.read_field_begin().unwrap();
    assert_eq!(stop.field_type, TType::Stop);
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    resp
}

async fn open_thrift_session(stream: &mut TcpStream, user: &str, pass: &str, seq: i32) -> i64 {
    let resp: TsOpenSessionResp = call_thrift(
        stream,
        "openSession",
        seq,
        Some(&TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: user.to_string().into(),
            password: Some(pass.to_string().into()),
            configuration: None,
        }),
    )
    .await;
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "openSession for {user} failed: {:?}",
        resp.status
    );
    resp.session_id.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn thrift_session_binding_blocks_hijacking_and_unauthed_info_leaks() {
    let dir = tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    srv.auth.create_user("bob", "bob_secret_1").unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let srv_bg = Arc::clone(&srv);
    tokio::spawn(async move {
        let _ = srv_bg.serve(listener, rx).await;
    });

    // 1. Unauthenticated connection calling fetchAllConnectionsInfo -> Exception!
    let mut attacker = TcpStream::connect(addr).await.unwrap();
    let (msg_type, _) =
        send_thrift_raw::<TsStatus>(&mut attacker, "fetchAllConnectionsInfo", 1, None).await;
    assert_eq!(
        msg_type,
        TMessageType::Exception,
        "unauthenticated fetchAllConnectionsInfo must be rejected"
    );

    // Unauthenticated getBackupConfiguration -> NotLogin (801)
    let backup: TsBackupConfigurationResp = call_thrift::<TsStatus, TsBackupConfigurationResp>(
        &mut attacker,
        "getBackupConfiguration",
        2,
        None,
    )
    .await;
    assert_eq!(backup.status.code, TSStatusCode::NotLogin.code());

    // 2. Legitimate root connection opens a CSPRNG session and creates paginated cursor
    let mut root_conn = TcpStream::connect(addr).await.unwrap();
    let root_sid = open_thrift_session(&mut root_conn, "root", "root", 1).await;
    assert!(root_sid > 0);
    // Create DB + 5 rows to produce a paginated query cursor
    for (idx, sql) in [
        "CREATE DATABASE root.sec",
        "INSERT INTO root.sec.d1(timestamp, s1) VALUES (1, 10.0)",
        "INSERT INTO root.sec.d1(timestamp, s1) VALUES (2, 20.0)",
        "INSERT INTO root.sec.d1(timestamp, s1) VALUES (3, 30.0)",
    ]
    .iter()
    .enumerate()
    {
        let r: TsExecuteStatementResp = call_thrift(
            &mut root_conn,
            "executeStatementV2",
            10 + idx as i32,
            Some(&TsExecuteStatementReq {
                session_id: root_sid,
                statement: (*sql).into(),
                statement_id: 1,
                fetch_size: None,
                timeout: None,
                enable_redirect_query: None,
                jdbc_query: None,
            }),
        )
        .await;
        assert_eq!(r.status.code, 200, "sql failed: {sql} => {:?}", r.status);
    }

    // Root opens paginated query (fetch_size=1 -> creates server cursor)
    let q_resp: TsExecuteStatementResp = call_thrift(
        &mut root_conn,
        "executeStatementV2",
        20,
        Some(&TsExecuteStatementReq {
            session_id: root_sid,
            statement: "SELECT s1 FROM root.sec.d1".into(),
            statement_id: 1,
            fetch_size: Some(1),
            timeout: None,
            enable_redirect_query: None,
            jdbc_query: None,
        }),
    )
    .await;
    assert_eq!(q_resp.status.code, 200);
    let root_qid = q_resp.query_id.expect("paginated query_id");

    // 3. Attacker tries to hijack root's session_id on a separate TCP connection!
    let hijack_exec: TsExecuteStatementResp = call_thrift(
        &mut attacker,
        "executeStatementV2",
        3,
        Some(&TsExecuteStatementReq {
            session_id: root_sid,
            statement: "SELECT s1 FROM root.sec.d1".into(),
            statement_id: 1,
            fetch_size: None,
            timeout: None,
            enable_redirect_query: None,
            jdbc_query: None,
        }),
    )
    .await;
    assert_eq!(
        hijack_exec.status.code,
        TSStatusCode::NotLogin.code(),
        "stolen root session_id on another TCP connection must be rejected"
    );

    let hijack_meta: TsFetchMetadataResp = call_thrift(
        &mut attacker,
        "fetchMetadata",
        4,
        Some(&TsFetchMetadataReq {
            session_id: root_sid,
            r#type: "COLUMNS".into(),
            column_path: Some("root.**".into()),
        }),
    )
    .await;
    assert_eq!(hijack_meta.status.code, TSStatusCode::NotLogin.code());

    let hijack_close: TsStatus = call_thrift(
        &mut attacker,
        "closeSession",
        5,
        Some(&TsCloseSessionReq {
            session_id: root_sid,
        }),
    )
    .await;
    assert_eq!(
        hijack_close.status_code_or_code(),
        TSStatusCode::NotLogin.code()
    );

    // 4. Low-privilege user `bob` logs in on its own TCP connection
    let mut bob_conn = TcpStream::connect(addr).await.unwrap();
    let bob_sid = open_thrift_session(&mut bob_conn, "bob", "bob_secret_1", 1).await;

    // bob calling fetchAllConnectionsInfo only sees himself (never root, never raw session_id)
    let bob_conns: TsConnectionInfoResp = call_thrift::<TsStatus, TsConnectionInfoResp>(
        &mut bob_conn,
        "fetchAllConnectionsInfo",
        2,
        None,
    )
    .await;
    assert_eq!(bob_conns.connection_info_list.len(), 1);
    assert_eq!(bob_conns.connection_info_list[0].user_name.as_str(), "bob");
    assert!(!bob_conns.connection_info_list[0]
        .connection_id
        .as_str()
        .contains(&bob_sid.to_string()));

    // bob cannot call getBackupConfiguration (NoPermission)
    let bob_backup: TsBackupConfigurationResp = call_thrift::<TsStatus, TsBackupConfigurationResp>(
        &mut bob_conn,
        "getBackupConfiguration",
        3,
        None,
    )
    .await;
    assert_eq!(bob_backup.status.code, TSStatusCode::NoPermission.code());

    // bob cannot fetch or close root's paginated query_id!
    let snoop_fetch: TsFetchResultsResp = call_thrift(
        &mut bob_conn,
        "fetchResultsV2",
        4,
        Some(&TsFetchResultsReq {
            session_id: bob_sid,
            statement: "SELECT s1 FROM root.sec.d1".into(),
            fetch_size: 1,
            query_id: root_qid,
            is_align: true,
            timeout: None,
            statement_id: Some(1),
        }),
    )
    .await;
    assert_eq!(snoop_fetch.status.code, TSStatusCode::NoPermission.code());

    let snoop_close: TsStatus = call_thrift(
        &mut bob_conn,
        "closeOperation",
        5,
        Some(&TsCloseOperationReq {
            session_id: bob_sid,
            query_id: Some(root_qid),
            statement_id: None,
            prepared_statement_name: None,
        }),
    )
    .await;
    assert_eq!(snoop_close.code, TSStatusCode::NoPermission.code());

    // bob cannot probe root.sec.** metadata via fetchMetadata
    let bob_meta: TsFetchMetadataResp = call_thrift(
        &mut bob_conn,
        "fetchMetadata",
        6,
        Some(&TsFetchMetadataReq {
            session_id: bob_sid,
            r#type: "COLUMNS".into(),
            column_path: Some("root.sec.**".into()),
        }),
    )
    .await;
    assert_eq!(bob_meta.status.code, TSStatusCode::NoPermission.code());

    // 5. ALTER USER / DROP USER revokes bob's live session immediately!
    srv.auth
        .alter_user_password("bob", "bob_rotated_2")
        .unwrap();
    let bob_after_rotate: TsExecuteStatementResp = call_thrift(
        &mut bob_conn,
        "executeStatementV2",
        7,
        Some(&TsExecuteStatementReq {
            session_id: bob_sid,
            statement: "SHOW DATABASES".into(),
            statement_id: 1,
            fetch_size: None,
            timeout: None,
            enable_redirect_query: None,
            jdbc_query: None,
        }),
    )
    .await;
    assert_eq!(
        bob_after_rotate.status.code,
        TSStatusCode::NotLogin.code(),
        "bob session must be revoked immediately after password rotation"
    );

    // 6. Dropping root TCP connection automatically cleans up root's session and cursors!
    assert!(srv.sessions.get_session(root_sid).is_some());
    drop(root_conn);
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert!(
        srv.sessions.get_session(root_sid).is_none(),
        "session must be cleaned up when TCP connection closes"
    );
    assert_eq!(srv.query_manager.active_queries_count(), 0);

    let _ = tx.send(true);
}

trait StatusCodeExt {
    fn status_code_or_code(&self) -> i32;
}
impl StatusCodeExt for TsStatus {
    fn status_code_or_code(&self) -> i32 {
        self.code
    }
}

fn encode_basic_auth(user: &str, pass: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let input = format!("{user}:{pass}");
    let bytes = input.as_bytes();
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = *chunk.get(1).unwrap_or(&0) as u32;
        let b2 = *chunk.get(2).unwrap_or(&0) as u32;
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    format!("Basic {out}")
}

async fn http_post(
    addr: std::net::SocketAddr,
    path: &str,
    user: &str,
    pass: &str,
    body: &str,
) -> (u16, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let auth = encode_basic_auth(user, pass);
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: {auth}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw).to_string();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .unwrap_or(0);
    let body_out = text.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
    (status, body_out.to_string())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_grafana_node_rbac_and_mqtt_qos1_rejection() {
    let dir = tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    srv.auth.create_user("guest", "guest_pw1").unwrap();
    srv.auth.create_user("scoped", "scoped_pw1").unwrap();
    srv.auth
        .grant_user_tree_privilege("scoped", "root.allowed.**", TreePrivilege::ReadSchema)
        .unwrap();

    // Seed two databases via root
    let root_sid = srv
        .open_session_req(TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: "root".into(),
            password: Some("root".into()),
            configuration: None,
        })
        .session_id
        .unwrap();
    for sql in [
        "INSERT INTO root.allowed.d1(timestamp, s1) VALUES (1, 1.0)",
        "INSERT INTO root.secret.d1(timestamp, s1) VALUES (1, 2.0)",
    ] {
        let r = srv.execute_statement_req(TsExecuteStatementReq {
            session_id: root_sid,
            statement: sql.into(),
            statement_id: 1,
            fetch_size: None,
            timeout: None,
            enable_redirect_query: None,
            jdbc_query: None,
        });
        assert_eq!(r.status.code, 200);
    }

    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let rest = Arc::new(RestServer::new(Arc::clone(&srv)));
    let r_rx = rx.clone();
    tokio::spawn(async move {
        let _ = rest.serve(rest_l, r_rx).await;
    });

    // guest with zero privileges gets 403 Forbidden on /grafana/v2/node!
    let (st_guest, _) = http_post(
        rest_addr,
        "/grafana/v2/node",
        "guest",
        "guest_pw1",
        r#"["root"]"#,
    )
    .await;
    assert_eq!(st_guest, 403, "guest must receive 403 on /grafana/v2/node");

    // scoped user only sees `allowed`, never `secret`, and gets 403 probing `secret`!
    let (st_scoped_root, body_scoped) = http_post(
        rest_addr,
        "/grafana/v2/node",
        "scoped",
        "scoped_pw1",
        r#"["root"]"#,
    )
    .await;
    assert_eq!(st_scoped_root, 200);
    assert!(body_scoped.contains("allowed"));
    assert!(!body_scoped.contains("secret"));

    let (st_scoped_secret, _) = http_post(
        rest_addr,
        "/grafana/v2/node",
        "scoped",
        "scoped_pw1",
        r#"["root","secret"]"#,
    )
    .await;
    assert_eq!(st_scoped_secret, 403);

    // MQTT QoS 1 publish by unauthorized `guest` must NOT receive PUBACK and must increment mqtt_errors_total!
    let mqtt_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mqtt_addr = mqtt_l.local_addr().unwrap();
    let mqtt = Arc::new(MqttBrokerServer::new(Arc::clone(&srv)));
    let m_rx = rx.clone();
    tokio::spawn(async move {
        let _ = mqtt.serve(mqtt_l, m_rx).await;
    });

    let mut ms = TcpStream::connect(mqtt_addr).await.unwrap();
    // CONNECT packet for guest/guest_pw1
    let mut conn_body = Vec::new();
    conn_body.extend_from_slice(&[0x00, 0x04, b'M', b'Q', b'T', b'T', 0x04, 0xC2, 0x00, 0x3C]);
    let write_str = |buf: &mut Vec<u8>, s: &str| {
        buf.extend_from_slice(&(s.len() as u16).to_be_bytes());
        buf.extend_from_slice(s.as_bytes());
    };
    write_str(&mut conn_body, "cid1");
    write_str(&mut conn_body, "guest");
    write_str(&mut conn_body, "guest_pw1");
    let mut pkt = vec![0x10, conn_body.len() as u8];
    pkt.extend_from_slice(&conn_body);
    ms.write_all(&pkt).await.unwrap();
    let mut connack = [0u8; 4];
    ms.read_exact(&mut connack).await.unwrap();
    assert_eq!(connack, [0x20, 0x02, 0x00, 0x00]);

    // PUBLISH QoS 1 to unauthorized root.secret.d1
    let payload =
        r#"{"device":"root.secret.d1","timestamp":99,"measurements":["s1"],"values":[9.9]}"#;
    let mut pub_body = Vec::new();
    write_str(&mut pub_body, "root.secret.d1");
    pub_body.extend_from_slice(&42u16.to_be_bytes()); // packet_id
    pub_body.extend_from_slice(payload.as_bytes());
    let mut pub_pkt = vec![0x32, pub_body.len() as u8]; // PUBLISH QoS 1
    pub_pkt.extend_from_slice(&pub_body);
    ms.write_all(&pub_pkt).await.unwrap();

    // Expect EOF (connection closed without PUBACK)
    let mut ack = [0u8; 4];
    let read_res = tokio::time::timeout(Duration::from_secs(2), ms.read_exact(&mut ack)).await;
    assert!(
        matches!(read_res, Ok(Err(_))),
        "unauthorized QoS 1 publish must not receive PUBACK"
    );
    assert!(
        srv.mqtt_errors_total
            .load(std::sync::atomic::Ordering::Relaxed)
            >= 1,
        "mqtt_errors_total should increment on RBAC rejection"
    );

    let _ = tx.send(true);
}

#[test]
fn pbkdf2_hashing_legacy_md5_upgrade_password_policy_and_login_backoff() {
    let dir = tempdir().unwrap();
    let users_dir = dir.path().join("users");
    std::fs::create_dir_all(&users_dir).unwrap();

    // 1. Seed a legacy unsalted MD5 auth.snapshot (simulating pre-v0.7.0 or Java migration)
    let legacy_md5 = md5_hex(b"LegacyPass123");
    let legacy_json = serde_json::json!({
        "users": {
            "root": {
                "name": "root",
                "password_hash": md5_hex(b"root"),
                "roles": [],
                "privileges": { "system": [], "tree_paths": {}, "table_scopes": {} }
            },
            "legacy_user": {
                "name": "legacy_user",
                "password_hash": legacy_md5,
                "roles": [],
                "privileges": { "system": [], "tree_paths": {}, "table_scopes": {} }
            }
        },
        "roles": {}
    });
    let snap_path = users_dir.join("auth.snapshot");
    std::fs::write(&snap_path, serde_json::to_vec(&legacy_json).unwrap()).unwrap();

    // 2. Open Authorizer, authenticate legacy_user -> must succeed and transparently upgrade to PBKDF2!
    let auth = iotdb_datanode::Authorizer::open(&users_dir).unwrap();
    auth.authenticate("legacy_user", "LegacyPass123")
        .expect("legacy MD5 user must authenticate");
    let persisted = std::fs::read_to_string(&snap_path).unwrap();
    assert!(
        persisted.contains(PBKDF2_PREFIX),
        "legacy MD5 hash should be transparently upgraded to PBKDF2-HMAC-SHA256"
    );
    assert!(
        !persisted.contains(&legacy_md5),
        "old unsalted MD5 hash should no longer remain in auth.snapshot"
    );

    // 3. Re-open from disk and confirm upgraded PBKDF2 hash authenticates properly
    let auth2 = iotdb_datanode::Authorizer::open(&users_dir).unwrap();
    auth2.authenticate("legacy_user", "LegacyPass123").unwrap();
    assert!(auth2.authenticate("legacy_user", "WrongPass").is_err());

    // 4. Password minimum length policy (>= 6 chars)
    assert!(auth2.create_user("short_u", "12345").is_err());
    auth2.create_user("valid_u", "123456").unwrap();

    // 5. Login brute-force backoff triggers after 5 consecutive failures
    for _ in 0..5 {
        assert!(auth2.authenticate("valid_u", "wrong_pw").is_err());
    }
    let locked_err = auth2.authenticate("valid_u", "123456").unwrap_err();
    assert!(
        locked_err
            .to_string()
            .contains("Too many failed login attempts"),
        "expected backoff lockout message, got: {locked_err}"
    );

    // 6. LDAP StartTLS BER frame encode/decode sanity check
    let st_req = LdapAuthProvider::encode_starttls_request(1);
    assert_eq!(st_req[0], 0x30);
    // Synthetic ExtendedResponse (0x78) with ENUMERATED resultCode = 0
    let ext_ok = [
        0x30, 0x09, 0x02, 0x01, 0x01, 0x78, 0x04, 0x0A, 0x01, 0x00, 0x04,
    ];
    assert_eq!(
        LdapAuthProvider::decode_extended_response_code(&ext_ok).unwrap(),
        0
    );
}

#[derive(Default)]
struct NoopSm;
impl StateMachine for NoopSm {
    fn write(
        &self,
        _req: &iotdb_consensus::ConsensusRequest,
    ) -> iotdb_common::Result<iotdb_consensus::ConsensusResponse> {
        Ok(iotdb_consensus::ConsensusResponse::ok(Some(b"ok".to_vec())))
    }
    fn read(
        &self,
        _req: &iotdb_consensus::ConsensusRequest,
    ) -> iotdb_common::Result<iotdb_consensus::ConsensusResponse> {
        Ok(iotdb_consensus::ConsensusResponse::ok(Some(Vec::new())))
    }
    fn take_snapshot(&self, _dir: &std::path::Path) -> iotdb_common::Result<()> {
        Ok(())
    }
    fn load_snapshot(&self, _dir: &std::path::Path) -> iotdb_common::Result<()> {
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cluster_internal_4_ports_reject_unauthenticated_and_accept_valid_token() {
    let dir = tempdir().unwrap();
    let sec = Arc::new(ClusterSecurityConfig::with_token_only(
        "super-secret-cluster-token-v070",
    ));
    let wrong_sec = Arc::new(ClusterSecurityConfig::with_token_only("wrong-token"));
    let no_sec = Arc::new(ClusterSecurityConfig::insecure_default());
    let (tx, rx) = tokio::sync::watch::channel(false);

    // --- Port 10720 (Raft) + Port 10710 (ConfigNode Control) ---
    let cn_dir = dir.path().join("cn1");
    let sm = Arc::new(ConfigNodeStateMachine::default());
    let raft_transport = Arc::new(TcpRaftTransport::default().with_security(Arc::clone(&sec)));
    let members: BTreeSet<i32> = [1].into_iter().collect();
    let raft = Arc::new(
        RaftNode::open(
            1,
            ConsensusGroupId::config_region(0),
            &cn_dir,
            members,
            Arc::clone(&sm) as Arc<dyn StateMachine>,
            raft_transport,
        )
        .unwrap(),
    );
    let _ = raft.campaign();

    let raft_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let raft_addr = raft_l.local_addr().unwrap().to_string();
    let raft_bg = Arc::clone(&raft);
    let sec_bg = Arc::clone(&sec);
    let rx_bg = rx.clone();
    tokio::spawn(async move {
        let _ = TcpRaftServer::serve_with_security(raft_l, raft_bg, sec_bg, rx_bg).await;
    });

    let ctrl_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ctrl_addr = ctrl_l.local_addr().unwrap().to_string();
    let mut cpeers = BTreeMap::new();
    cpeers.insert(1, ctrl_addr.clone());
    let nm = Arc::new(NodeManager::new(Arc::clone(&raft), Arc::clone(&sm), 5000));
    let pm = Arc::new(PartitionManager::new(
        Arc::clone(&raft),
        Arc::clone(&sm),
        DEFAULT_SERIES_PARTITION_SLOT_NUM,
        604_800_000,
    ));
    let ctrl_srv = Arc::new(ConfigControlServer::new(1, raft, sm, nm, pm, cpeers));
    ctrl_srv.set_security(Arc::clone(&sec));
    let ctrl_rx = rx.clone();
    tokio::spawn(async move {
        let _ = ctrl_srv.serve(ctrl_l, ctrl_rx).await;
    });

    // Unauthenticated & wrong-token Raft RPC must fail; valid token must succeed!
    let vote_req = RaftRpcRequest::RequestVote {
        term: 0,
        candidate_id: 2,
        last_log_index: 0,
        last_log_term: 0,
        pre_vote: false,
        leader_lease_ms: 0,
    };
    assert!(
        TcpRaftServer::send_once_with_security(&raft_addr, &vote_req, &no_sec)
            .await
            .is_err()
    );
    assert!(
        TcpRaftServer::send_once_with_security(&raft_addr, &vote_req, &wrong_sec)
            .await
            .is_err()
    );
    assert!(
        TcpRaftServer::send_once_with_security(&raft_addr, &vote_req, &sec)
            .await
            .is_ok()
    );

    // Unauthenticated & wrong-token ConfigNode Control RPC must fail; valid token must succeed!
    assert!(ConfigControlClient::send_once_with_security(
        &ctrl_addr,
        &ConfigControlRequest::GetClusterOverview,
        &no_sec,
    )
    .await
    .is_err());
    assert!(ConfigControlClient::send_once_with_security(
        &ctrl_addr,
        &ConfigControlRequest::GetClusterOverview,
        &wrong_sec,
    )
    .await
    .is_err());
    assert!(ConfigControlClient::send_once_with_security(
        &ctrl_addr,
        &ConfigControlRequest::GetClusterOverview,
        &sec,
    )
    .await
    .is_ok());

    // --- Port 10730 (DataNode Internal RPC) ---
    let dn_dir = dir.path().join("dn1");
    let dn_srv = Arc::new(ClientRpcServer::open(&dn_dir).unwrap());
    let cache = Arc::new(ClusterPartitionCache::new());
    let int_srv = Arc::new(DataNodeInternalRpcServer::new(dn_srv, cache));
    int_srv.set_security(Arc::clone(&sec));
    let int_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let int_addr = int_l.local_addr().unwrap();
    let int_rx = rx.clone();
    tokio::spawn(async move {
        let _ = int_srv.serve(int_l, int_rx).await;
    });

    let evil_cmd = InternalRpcCommand::ForwardTableSql {
        database: None,
        sql: "SHOW DATABASES".to_string(),
        username: "root".to_string(),
    };
    assert!(
        DataNodeInternalRpcClient::send_with_security(int_addr, &evil_cmd, &no_sec)
            .await
            .is_err(),
        "unauthenticated DataNode internal RPC must be rejected"
    );
    assert!(
        DataNodeInternalRpcClient::send_with_security(int_addr, &evil_cmd, &wrong_sec)
            .await
            .is_err(),
        "wrong cluster_token on DataNode internal RPC must be rejected"
    );
    let ok_resp = DataNodeInternalRpcClient::send_with_security(int_addr, &evil_cmd, &sec)
        .await
        .expect("valid cluster_token must succeed on DataNode internal RPC");
    assert_eq!(ok_resp.code, 200);

    // --- Port 10760 (MultiGroup IoTConsensus) ---
    let iot_dir = dir.path().join("iot1");
    let iot_srv = MultiGroupTcpIoTServer::new();
    let gid = ConsensusGroupId::data_region(7);
    let iot_transport = Arc::new(TcpIoTTransport::default().with_security(Arc::clone(&sec)));
    let iot_node = Arc::new(
        IoTConsensusNode::open(
            1,
            gid,
            &iot_dir,
            BTreeSet::new(),
            Arc::new(NoopSm),
            iot_transport.scoped(gid),
        )
        .unwrap(),
    );
    iot_srv.register_group(iot_node);
    let iot_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let iot_addr = iot_l.local_addr().unwrap();
    let iot_sec = Arc::clone(&sec);
    let iot_rx = rx.clone();
    tokio::spawn(async move {
        let _ = iot_srv.serve_with_security(iot_l, iot_sec, iot_rx).await;
    });

    let no_sec_tr = Arc::new(TcpIoTTransport::default().with_security(Arc::clone(&no_sec)));
    no_sec_tr.register_peer(1, iot_addr);
    let valid_tr = Arc::new(TcpIoTTransport::default().with_security(Arc::clone(&sec)));
    valid_tr.register_peer(1, iot_addr);

    let sync_req = IoTRpcRequest::SyncLogEntries {
        from_node: 2,
        entries: vec![IoTLogEntry {
            search_index: 1,
            payload: b"hello".to_vec(),
        }],
    };
    use iotdb_consensus::IoTTransport;
    assert!(
        no_sec_tr.scoped(gid).send(2, 1, sync_req.clone()).is_err(),
        "unauthenticated IoTConsensus peer must be rejected"
    );
    assert!(
        valid_tr.scoped(gid).send(2, 1, sync_req).is_ok(),
        "valid cluster_token IoTConsensus peer must succeed"
    );

    let _ = tx.send(true);
}
