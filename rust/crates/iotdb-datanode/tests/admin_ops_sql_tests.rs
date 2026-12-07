// Integration tests for Batch 5 production hardening:
// Online admin ops SQL (`SET SYSTEM TO READONLY`, `SET SYSTEM TO RUNNING`, `FLUSH`)
// with RBAC Maintain privilege enforcement and snapshot/TsFile persistence.

use iotdb_common::TSStatusCode;
use iotdb_datanode::{execute_tree_statement, ClientRpcServer, ClientSession, SqlDialect};

fn make_session(_srv: &ClientRpcServer, username: &str) -> ClientSession {
    ClientSession {
        session_id: 1,
        username: username.to_string(),
        zone_id: "UTC".to_string(),
        database: None,
        sql_dialect: SqlDialect::Tree,
        statement_ids: Default::default(),
    }
}

#[test]
fn admin_ops_sql_readonly_running_flush_and_rbac() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    srv.auth.create_user("bob", "bobpass").unwrap();

    let root = make_session(&srv, "root");
    let bob = make_session(&srv, "bob");

    // 1. Non-admin `bob` cannot run SET SYSTEM TO READONLY or FLUSH.
    let deny_ro = execute_tree_statement(
        "SET SYSTEM TO READONLY",
        &bob,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(deny_ro.status.code, TSStatusCode::NoPermission.code());

    let deny_flush = execute_tree_statement(
        "FLUSH",
        &bob,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(deny_flush.status.code, TSStatusCode::NoPermission.code());

    // 2. `root` creates database & inserts initial row.
    let r1 = execute_tree_statement(
        "INSERT INTO root.ops.d1(timestamp, s1) VALUES (1000, 42)",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(r1.status.code, TSStatusCode::SuccessStatus.code());

    // 3. `root` switches system to READONLY; subsequent writes return SystemReadOnly (600).
    let ro = execute_tree_statement(
        "SET SYSTEM TO READONLY",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(ro.status.code, TSStatusCode::SuccessStatus.code());
    assert!(srv.storage.is_read_only());

    let blocked_write = execute_tree_statement(
        "INSERT INTO root.ops.d1(timestamp, s1) VALUES (2000, 99)",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(
        blocked_write.status.code,
        TSStatusCode::SystemReadOnly.code()
    );

    // 4. `root` resumes RUNNING; writes succeed again and `FLUSH` checkpoints snapshot to disk.
    let run = execute_tree_statement(
        "SET SYSTEM TO RUNNING",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(run.status.code, TSStatusCode::SuccessStatus.code());
    assert!(!srv.storage.is_read_only());

    let r2 = execute_tree_statement(
        "INSERT INTO root.ops.d1(timestamp, s1) VALUES (2000, 99)",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(r2.status.code, TSStatusCode::SuccessStatus.code());

    let fl = execute_tree_statement(
        "FLUSH",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(fl.status.code, TSStatusCode::SuccessStatus.code());
    assert!(dir
        .path()
        .join("system")
        .join("schema")
        .join("tree")
        .join("mtree-1.snapshot")
        .exists());
}
