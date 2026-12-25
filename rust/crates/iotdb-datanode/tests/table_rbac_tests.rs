// End-to-end verification for M1.2:
// Full Table-model RBAC enforcement, Table RBAC SQL (CREATE/DROP/ALTER USER, CREATE/DROP ROLE,
// GRANT/REVOKE on ANY / DATABASE / TABLE & system privileges, LIST USER/ROLE/PRIVILEGES),
// audit logging of denials, REST `/rest/table/v1/*` Basic-Auth RBAC, and Thrift Table insertTablet RBAC.

use std::fs;
use std::sync::Arc;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::TSStatusCode;
use iotdb_datanode::{AuditEvent, ClientRpcServer, RestServer, SqlDialect, TsBlock};
use iotdb_thrift::client::{
    TsExecuteStatementReq, TsExecuteStatementResp, TsInsertTabletReq, TsOpenSessionReq,
    TsOpenSessionResp, TsProtocolVersion,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::AHashMap;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;

fn exec_sql(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: sql.to_string().into(),
        statement_id: 1,
        ..Default::default()
    })
}

fn first_col_strings(resp: &TsExecuteStatementResp) -> Vec<String> {
    let mut out = Vec::new();
    for raw in resp.query_result.as_deref().unwrap_or(&[]) {
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
        if let Some(col) = blk.columns.first() {
            for v in &col.values {
                if let Some(TsValue::Text(b) | TsValue::String(b)) = v {
                    out.push(String::from_utf8_lossy(b.values()).into_owned());
                }
            }
        }
    }
    out
}

fn encode_base64(input: &str) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = input.as_bytes();
    let mut out = String::new();
    let mut i = 0;
    while i < bytes.len() {
        let b0 = bytes[i] as u32;
        let b1 = if i + 1 < bytes.len() {
            bytes[i + 1] as u32
        } else {
            0
        };
        let b2 = if i + 2 < bytes.len() {
            bytes[i + 2] as u32
        } else {
            0
        };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if i + 1 < bytes.len() {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < bytes.len() {
            out.push(TABLE[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

async fn rest_post_as(
    addr: std::net::SocketAddr,
    user: &str,
    pass: &str,
    path: &str,
    body: &str,
) -> serde_json::Value {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let b64 = encode_base64(&format!("{user}:{pass}"));
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {b64}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await.unwrap();
    let text = String::from_utf8_lossy(&raw);
    let (_, json_str) = text.split_once("\r\n\r\n").unwrap();
    serde_json::from_str(json_str).unwrap()
}

async fn rpc_call_binary<Req: Message, Resp: Message + Default>(
    stream: &mut TcpStream,
    method: &str,
    seq: i32,
    req: &Req,
) -> Resp {
    let mut buf = BytesMut::new();
    let mut oprot = TBinaryProtocol::new(&mut buf, true);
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
    oprot.write_field_begin(TType::Struct, 1).unwrap();
    req.encode(&mut oprot).unwrap();
    oprot.write_field_end().unwrap();
    oprot.write_field_stop().unwrap();
    oprot.write_struct_end().unwrap();
    oprot.write_message_end().unwrap();
    let payload = buf.freeze();

    let mut framed = BytesMut::with_capacity(4 + payload.len());
    framed.put_u32(payload.len() as u32);
    framed.put_slice(&payload);
    stream.write_all(&framed).await.unwrap();
    stream.flush().await.unwrap();

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await.unwrap();
    let len = u32::from_be_bytes(len_buf) as usize;
    let mut resp_bytes = vec![0u8; len];
    stream.read_exact(&mut resp_bytes).await.unwrap();
    let mut bytes = Bytes::from(resp_bytes);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    let _ = iprot.read_message_begin().unwrap();
    iprot.read_struct_begin().unwrap();
    let mut val = Resp::default();
    loop {
        let f = iprot.read_field_begin().unwrap();
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            val = Resp::decode(&mut iprot).unwrap();
        } else {
            iprot.skip(f.field_type).unwrap();
        }
        iprot.read_field_end().unwrap();
    }
    iprot.read_struct_end().unwrap();
    iprot.read_message_end().unwrap();
    val
}

#[test]
fn table_rbac_sql_enforcement_roles_revocation_and_audit() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();

    let root_sid =
        srv.sessions
            .create_authenticated_session("root", "UTC", SqlDialect::Table, None);

    // 1. Root sets up 2 databases, 3 tables, initial data, and 2 users (`alice`, `bob`).
    for sql in [
        "CREATE DATABASE factory",
        "CREATE DATABASE secret_db",
        "CREATE TABLE factory.sensors (time TIMESTAMP TIME, device STRING TAG, loc STRING ATTRIBUTE, temp DOUBLE FIELD)",
        "CREATE TABLE factory.secret_tbl (time TIMESTAMP TIME, device STRING TAG, val INT64 FIELD)",
        "CREATE TABLE secret_db.vault (time TIMESTAMP TIME, key_id STRING TAG, code INT64 FIELD)",
        "INSERT INTO factory.sensors (time, device, loc, temp) VALUES (1000, 'd1', 'lab', 22.5)",
        "INSERT INTO factory.secret_tbl (time, device, val) VALUES (1000, 's1', 99)",
        "INSERT INTO secret_db.vault (time, key_id, code) VALUES (1000, 'k1', 777)",
        "CREATE USER alice 'alice1234'",
        "CREATE USER bob 'bob12345'",
    ] {
        let r = exec_sql(&srv, root_sid, sql);
        assert_eq!(r.status.code, 200, "root setup failed on '{sql}': {:?}", r.status);
    }

    let alice_sid =
        srv.sessions
            .create_authenticated_session("alice", "UTC", SqlDialect::Table, None);

    // 2. Unprivileged `alice` is denied across all Table DDL/DML/Query/Admin statements (803).
    let no_perm = TSStatusCode::NoPermission.code();
    for denied_sql in [
        "CREATE DATABASE rogue",
        "DROP DATABASE factory",
        "USE factory",
        "CREATE TABLE factory.t2 (time TIMESTAMP TIME, temp DOUBLE FIELD)",
        "ALTER TABLE factory.sensors ADD COLUMN extra INT32 FIELD",
        "DROP TABLE factory.sensors",
        "INSERT INTO factory.sensors (time, device, temp) VALUES (2000, 'd2', 25.0)",
        "UPDATE factory.sensors SET loc='hacked' WHERE device='d1'",
        "DELETE FROM factory.sensors WHERE time < 2000",
        "SELECT * FROM factory.sensors",
        "EXPLAIN SELECT * FROM factory.sensors",
        "SHOW DEVICES FROM factory.sensors",
        "COUNT DEVICES FROM factory.sensors",
        "DESCRIBE factory.sensors",
        "SHOW TABLES FROM factory",
        "FLUSH",
        "SHOW CLUSTER",
        "CREATE USER charlie 'pass1234'",
        "GRANT SELECT ON ANY TO USER alice",
    ] {
        let r = exec_sql(&srv, alice_sid, denied_sql);
        assert_eq!(
            r.status.code, no_perm,
            "expected NoPermission (803) for alice on '{denied_sql}', got {:?}",
            r.status
        );
    }

    // SHOW DATABASES for unprivileged alice only reveals `information_schema`.
    let dbs = first_col_strings(&exec_sql(&srv, alice_sid, "SHOW DATABASES"));
    assert_eq!(dbs, vec!["information_schema".to_string()]);

    // Audit log recorded TABLE_AUTH_DENIED entries with code 803.
    let audit_raw = fs::read_to_string(dir.path().join("system").join("audit.log")).unwrap();
    let denied_events: Vec<AuditEvent> = audit_raw
        .lines()
        .filter_map(|l| serde_json::from_str::<AuditEvent>(l).ok())
        .filter(|e| {
            e.username == "alice" && e.action == "TABLE_AUTH_DENIED" && e.status_code == 803
        })
        .collect();
    assert!(
        denied_events.len() >= 10,
        "expected >= 10 TABLE_AUTH_DENIED audit logs, found {}",
        denied_events.len()
    );

    // 3. Grant SELECT only on `factory.sensors` to alice -> SELECT/DESCRIBE/SHOW DEVICES work;
    //    other tables and writes/deletes remain denied (803).
    assert_eq!(
        exec_sql(
            &srv,
            root_sid,
            "GRANT SELECT ON TABLE factory.sensors TO USER alice"
        )
        .status
        .code,
        200
    );

    assert_eq!(exec_sql(&srv, alice_sid, "USE factory").status.code, 200);
    let visible_dbs = first_col_strings(&exec_sql(&srv, alice_sid, "SHOW DATABASES"));
    assert!(visible_dbs.contains(&"factory".to_string()));
    assert!(!visible_dbs.contains(&"secret_db".to_string()));

    let visible_tbls = first_col_strings(&exec_sql(&srv, alice_sid, "SHOW TABLES"));
    assert_eq!(visible_tbls, vec!["sensors".to_string()]);

    assert_eq!(
        exec_sql(&srv, alice_sid, "SELECT temp FROM sensors")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "DESCRIBE sensors").status.code,
        200
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "SHOW DEVICES FROM sensors")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "EXPLAIN SELECT temp FROM sensors")
            .status
            .code,
        200
    );

    // Still denied on other table & on writes/deletes/alter/drop on `sensors`.
    for still_denied in [
        "SELECT * FROM factory.secret_tbl",
        "SELECT * FROM secret_db.vault",
        "INSERT INTO sensors (time, device, temp) VALUES (2000, 'd2', 25.0)",
        "UPDATE sensors SET loc='new' WHERE device='d1'",
        "DELETE FROM sensors WHERE time < 2000",
        "ALTER TABLE sensors ADD COLUMN c2 INT32 FIELD",
        "DROP TABLE sensors",
    ] {
        let r = exec_sql(&srv, alice_sid, still_denied);
        assert_eq!(
            r.status.code, no_perm,
            "expected 803 for '{still_denied}', got {:?}",
            r.status
        );
    }

    // alice can inspect her own privileges via LIST PRIVILEGES OF USER alice.
    let priv_resp = exec_sql(&srv, alice_sid, "LIST PRIVILEGES OF USER alice");
    assert_eq!(priv_resp.status.code, 200);
    let pblk =
        TsBlock::deserialize_from_bytes(priv_resp.query_result.unwrap()[0].as_ref()).unwrap();
    assert_eq!(pblk.position_count(), 1);

    // 4. REVOKE immediately invalidates SELECT on `factory.sensors`.
    assert_eq!(
        exec_sql(
            &srv,
            root_sid,
            "REVOKE SELECT ON TABLE factory.sensors FROM USER alice"
        )
        .status
        .code,
        200
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "SELECT temp FROM sensors")
            .status
            .code,
        no_perm
    );

    // 5. Role-based database grants (`CREATE ROLE`, `GRANT ... ON DATABASE`, `GRANT ROLE`, `LIST`, `REVOKE ROLE`).
    for sql in [
        "CREATE ROLE editor",
        "GRANT SELECT, INSERT, DELETE ON DATABASE factory TO ROLE editor",
        "GRANT ROLE editor TO alice",
    ] {
        let r = exec_sql(&srv, root_sid, sql);
        assert_eq!(
            r.status.code, 200,
            "role setup failed on '{sql}': {:?}",
            r.status
        );
    }

    assert_eq!(
        exec_sql(
            &srv,
            alice_sid,
            "INSERT INTO factory.sensors (time, device, loc, temp) VALUES (2000, 'd2', 'lab2', 24.0)"
        )
        .status
        .code,
        200
    );
    assert_eq!(
        exec_sql(
            &srv,
            alice_sid,
            "UPDATE factory.sensors SET loc='lab_updated' WHERE device='d2'"
        )
        .status
        .code,
        200
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "SELECT * FROM factory.secret_tbl")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(
            &srv,
            alice_sid,
            "DELETE FROM factory.sensors WHERE time = 2000"
        )
        .status
        .code,
        200
    );
    // Still no DROP/ALTER on factory and no SELECT on secret_db.
    assert_eq!(
        exec_sql(&srv, alice_sid, "DROP TABLE factory.sensors")
            .status
            .code,
        no_perm
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "SELECT * FROM secret_db.vault")
            .status
            .code,
        no_perm
    );

    let role_users = first_col_strings(&exec_sql(&srv, root_sid, "LIST USER OF ROLE editor"));
    assert_eq!(role_users, vec!["alice".to_string()]);
    let alice_roles = first_col_strings(&exec_sql(&srv, alice_sid, "LIST ROLE OF USER alice"));
    assert_eq!(alice_roles, vec!["editor".to_string()]);

    // Revoking role removes inherited permissions immediately.
    assert_eq!(
        exec_sql(&srv, root_sid, "REVOKE ROLE editor FROM alice")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(&srv, alice_sid, "SELECT * FROM factory.sensors")
            .status
            .code,
        no_perm
    );

    // 6. Self password change allowed; changing another user's password denied; `GRANT ALL ON ANY` for bob.
    assert_eq!(
        exec_sql(
            &srv,
            alice_sid,
            "ALTER USER alice SET PASSWORD 'newalice99'"
        )
        .status
        .code,
        200
    );
    srv.auth.authenticate("alice", "newalice99").unwrap();
    assert_eq!(
        exec_sql(&srv, alice_sid, "ALTER USER bob SET PASSWORD 'hacked99'")
            .status
            .code,
        no_perm
    );

    assert_eq!(
        exec_sql(&srv, root_sid, "GRANT ALL ON ANY TO USER bob")
            .status
            .code,
        200
    );
    let bob_sid = srv
        .sessions
        .create_authenticated_session("bob", "UTC", SqlDialect::Table, None);
    assert_eq!(
        exec_sql(&srv, bob_sid, "SELECT * FROM secret_db.vault")
            .status
            .code,
        200
    );
    assert_eq!(
        exec_sql(&srv, bob_sid, "CREATE DATABASE bob_db")
            .status
            .code,
        200
    );

    // Cleanup via DROP ROLE & DROP USER.
    assert_eq!(
        exec_sql(&srv, root_sid, "DROP ROLE editor").status.code,
        200
    );
    assert_eq!(exec_sql(&srv, root_sid, "DROP USER bob").status.code, 200);
    let users = first_col_strings(&exec_sql(&srv, root_sid, "LIST USER"));
    assert_eq!(users, vec!["alice".to_string(), "root".to_string()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn table_rbac_over_rest_and_thrift_insert_tablet() {
    let dir = TempDir::new().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());

    let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rest_addr = rest_l.local_addr().unwrap();
    let rpc_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rpc_addr = rpc_l.local_addr().unwrap();

    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(Arc::clone(&srv).serve(rpc_l, rx.clone()));
    tokio::spawn(Arc::new(RestServer::new(Arc::clone(&srv))).serve(rest_l, rx));

    // Root creates DB, table, user `reader` over Table REST.
    for body in [
        r#"{"sql":"CREATE DATABASE plant"}"#,
        r#"{"database":"plant","sql":"CREATE TABLE meters (time TIMESTAMP TIME, dev STRING TAG, kw DOUBLE FIELD)"}"#,
        r#"{"database":"plant","sql":"INSERT INTO meters (time, dev, kw) VALUES (1000, 'm1', 12.5)"}"#,
        r#"{"sql":"CREATE USER reader 'read1234'"}"#,
    ] {
        let r = rest_post_as(rest_addr, "root", "root", "/rest/table/v1/nonQuery", body).await;
        assert_eq!(r["code"], 200, "setup failed: {r}");
    }

    // `reader` cannot query via REST before GRANT -> 803.
    let q_denied = rest_post_as(
        rest_addr,
        "reader",
        "read1234",
        "/rest/table/v1/query",
        r#"{"database":"plant","sql":"SELECT dev, kw FROM meters"}"#,
    )
    .await;
    assert_eq!(q_denied["code"], TSStatusCode::NoPermission.code());

    // Grant SELECT on `plant.meters` -> REST query succeeds, REST INSERT & Thrift insertTablet still 803!
    let g = rest_post_as(
        rest_addr,
        "root",
        "root",
        "/rest/table/v1/nonQuery",
        r#"{"sql":"GRANT SELECT ON TABLE plant.meters TO USER reader"}"#,
    )
    .await;
    assert_eq!(g["code"], 200);

    let q_ok = rest_post_as(
        rest_addr,
        "reader",
        "read1234",
        "/rest/table/v1/query",
        r#"{"database":"plant","sql":"SELECT dev, kw FROM meters"}"#,
    )
    .await;
    assert_eq!(q_ok["dataset"], serde_json::json!([["m1", 12.5]]));

    let w_denied = rest_post_as(
        rest_addr,
        "reader",
        "read1234",
        "/rest/table/v1/nonQuery",
        r#"{"database":"plant","sql":"INSERT INTO meters (time, dev, kw) VALUES (2000, 'm2', 15.0)"}"#,
    )
    .await;
    assert_eq!(w_denied["code"], TSStatusCode::NoPermission.code());

    // Thrift Binary Table `insertTablet(write_to_table=true)` as `reader` is denied (803), then succeeds after GRANT INSERT.
    let mut stream = TcpStream::connect(rpc_addr).await.unwrap();
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), "table".into());
    cfg.insert("db".into(), "plant".into());
    let open: TsOpenSessionResp = rpc_call_binary(
        &mut stream,
        "openSession",
        1,
        &TsOpenSessionReq {
            client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
            zone_id: "UTC".into(),
            username: "reader".into(),
            password: Some("read1234".into()),
            configuration: Some(cfg),
        },
    )
    .await;
    assert_eq!(open.status.code, 200);
    let sid = open.session_id.unwrap();

    let mut ts_bytes = BytesMut::new();
    ts_bytes.put_i64(2000);
    let mut val_bytes = BytesMut::new();
    val_bytes.put_i32(2);
    val_bytes.put_slice(b"m2");
    val_bytes.put_f64(18.5);
    let tablet = TsInsertTabletReq {
        session_id: sid,
        prefix_path: "meters".into(),
        measurements: vec!["dev".into(), "kw".into()],
        values: val_bytes.freeze(),
        timestamps: ts_bytes.freeze(),
        types: vec![TSDataType::String as i32, TSDataType::Double as i32],
        size: 1,
        write_to_table: Some(true),
        column_categories: Some(vec![0, 1]),
        ..Default::default()
    };
    let st_denied: TsStatus = rpc_call_binary(&mut stream, "insertTablet", 2, &tablet).await;
    assert_eq!(st_denied.code, TSStatusCode::NoPermission.code());

    let gi = rest_post_as(
        rest_addr,
        "root",
        "root",
        "/rest/table/v1/nonQuery",
        r#"{"sql":"GRANT INSERT ON TABLE plant.meters TO USER reader"}"#,
    )
    .await;
    assert_eq!(gi["code"], 200);

    let st_ok: TsStatus = rpc_call_binary(&mut stream, "insertTablet", 3, &tablet).await;
    assert_eq!(st_ok.code, 200);

    let q_final = rest_post_as(
        rest_addr,
        "reader",
        "read1234",
        "/rest/table/v1/query",
        r#"{"database":"plant","sql":"SELECT dev, kw FROM meters ORDER BY time"}"#,
    )
    .await;
    assert_eq!(
        q_final["dataset"],
        serde_json::json!([["m1", 12.5], ["m2", 18.5]])
    );

    let _ = tx.send(true);
}
