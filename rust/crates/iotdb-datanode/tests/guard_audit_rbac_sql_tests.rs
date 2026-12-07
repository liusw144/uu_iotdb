use std::fs;
use std::sync::Arc;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    execute_tree_statement, AuditEvent, AuditLogger, ClientRpcServer, MemoryManager, SqlDialect,
    TsBlock,
};
use tempfile::TempDir;

#[test]
fn memory_manager_audit_logger_and_rbac_sql_end_to_end() {
    // 1. MemoryManager RAII reservation, peak tracking, OOM rejection (709), and release on Drop.
    let mem = Arc::new(MemoryManager::new(1024));
    let r1 = mem.try_reserve(600).unwrap();
    assert_eq!(mem.used_bytes(), 600);
    assert_eq!(mem.peak_bytes(), 600);

    // Exceeding budget -> MppMemoryNotEnough (709)
    let oom = mem.try_reserve(500).err().unwrap();
    assert_eq!(oom.status_code(), TSStatusCode::MppMemoryNotEnough);
    assert_eq!(mem.used_bytes(), 600);

    drop(r1);
    assert_eq!(mem.used_bytes(), 0);
    assert_eq!(mem.peak_bytes(), 600);
    let _r2 = mem.try_reserve(1024).unwrap();
    assert_eq!(mem.used_bytes(), 1024);

    // 2. AuditLogger JSON-lines persistence.
    let dir = TempDir::new().unwrap();
    let audit_path = dir.path().join("audit.log");
    let audit = AuditLogger::open(&audit_path).unwrap();
    audit.record("root", "LOGIN", "tree", TSStatusCode::SuccessStatus);
    audit.record(
        "bob",
        "LOGIN_FAILED",
        "tree",
        TSStatusCode::WrongLoginPassword,
    );

    let lines: Vec<AuditEvent> = fs::read_to_string(&audit_path)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].action, "LOGIN");
    assert_eq!(lines[0].status_code, 200);
    assert_eq!(lines[1].action, "LOGIN_FAILED");
    assert_eq!(lines[1].status_code, 801);

    // 3. SQL-driven RBAC: CREATE USER -> GRANT -> LIST USER -> Query & Write interception!
    let server = ClientRpcServer::open(dir.path().join("node")).unwrap();
    let root_sid =
        server
            .sessions
            .create_authenticated_session("root", "UTC", SqlDialect::Tree, None);
    let root_sess = server.sessions.get_session(root_sid).unwrap();

    for sql in [
        "CREATE DATABASE root.sg",
        "CREATE TIMESERIES root.sg.d1.s1 WITH DATATYPE=INT32",
        "INSERT INTO root.sg.d1(time, s1) VALUES (1, 100)",
        "CREATE USER bob 'bobpass123'",
        "GRANT READ_DATA ON root.sg.** TO USER bob",
    ] {
        let resp = execute_tree_statement(
            sql,
            &root_sess,
            &server.auth,
            &server.tree_schema,
            &server.storage,
            &server.tree_write_config,
            &server.tree_last_cache,
        );
        assert_eq!(
            resp.status.code, 200,
            "SQL failed: {sql} -> {:?}",
            resp.status
        );
    }

    // LIST USER returns root + bob
    let list_resp = execute_tree_statement(
        "LIST USER",
        &root_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(list_resp.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(list_resp.query_result.unwrap()[0].as_ref()).unwrap();
    assert_eq!(blk.position_count(), 2);

    // Login as bob & verify SELECT allowed, INSERT denied (803).
    server.auth.authenticate("bob", "bobpass123").unwrap();
    let bob_sid =
        server
            .sessions
            .create_authenticated_session("bob", "UTC", SqlDialect::Tree, None);
    let bob_sess = server.sessions.get_session(bob_sid).unwrap();

    let bob_read = execute_tree_statement(
        "SELECT s1 FROM root.sg.d1",
        &bob_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(bob_read.status.code, 200);

    let bob_write = execute_tree_statement(
        "INSERT INTO root.sg.d1(time, s1) VALUES (2, 200)",
        &bob_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(bob_write.status.code, TSStatusCode::NoPermission.code());
}
