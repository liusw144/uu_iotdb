use std::sync::Arc;
use std::time::Duration;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{execute_tree_statement, ClientRpcServer, SqlDialect, TreePrivilege, TsBlock};
use tempfile::TempDir;
use tsfile::reader::TsValue;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn production_tree_sql_rbac_enforcement_read_only_guard_and_bg_flusher() {
    let dir = TempDir::new().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());

    // 1. Root creates database, timeseries, and inserts data via unified execute_tree_statement.
    let root_sid =
        server
            .sessions
            .create_authenticated_session("root", "UTC", SqlDialect::Tree, None);
    let root_sess = server.sessions.get_session(root_sid).unwrap();

    for sql in [
        "CREATE DATABASE root.prod",
        "CREATE TIMESERIES root.prod.d1.temp WITH DATATYPE=DOUBLE, ENCODING=GORILLA",
        "INSERT INTO root.prod.d1(time, temp) VALUES (1000, 25.5), (2000, 26.5)",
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
            "failed SQL: {sql} -> {:?}",
            resp.status
        );
    }

    // 2. Background async flusher persists MemTable automatically within ~100ms.
    let (tx, rx) = tokio::sync::watch::channel(false);
    let flusher =
        Arc::clone(&server.storage).spawn_background_flusher(Duration::from_millis(50), rx);
    tokio::time::sleep(Duration::from_millis(120)).await;
    let _ = tx.send(true);
    let _ = flusher.await;

    // 3. Create non-root RBAC user `viewer` with ReadData ONLY on `root.prod.**`.
    server.auth.create_user("viewer", "view1234").unwrap();
    server
        .auth
        .grant_user_tree_privilege("viewer", "root.prod.**", TreePrivilege::ReadData)
        .unwrap();
    let viewer_sid =
        server
            .sessions
            .create_authenticated_session("viewer", "UTC", SqlDialect::Tree, None);
    let viewer_sess = server.sessions.get_session(viewer_sid).unwrap();

    // Allowed: SELECT on root.prod.d1 -> 200 + valid TsBlock with 2 rows!
    let q_resp = execute_tree_statement(
        "SELECT temp FROM root.prod.d1",
        &viewer_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(q_resp.status.code, 200);
    let raw_blk = &q_resp.query_result.unwrap()[0];
    let blk = TsBlock::deserialize_from_bytes(raw_blk.as_ref()).unwrap();
    assert_eq!(blk.position_count(), 2);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Double(25.5)));

    // Denied: INSERT by viewer -> NoPermission (803)
    let w_resp = execute_tree_statement(
        "INSERT INTO root.prod.d1(time, temp) VALUES (3000, 99.0)",
        &viewer_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(w_resp.status.code, TSStatusCode::NoPermission.code());

    // Denied: SELECT on root.secret.d1 -> NoPermission (803)
    let s_resp = execute_tree_statement(
        "SELECT temp FROM root.secret.d1",
        &viewer_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(s_resp.status.code, TSStatusCode::NoPermission.code());

    // 4. SystemReadOnly (600) protection blocks writes while keeping queries online!
    server.storage.set_read_only(true);
    let ro_write = execute_tree_statement(
        "INSERT INTO root.prod.d1(time, temp) VALUES (4000, 30.0)",
        &root_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(ro_write.status.code, TSStatusCode::SystemReadOnly.code());

    // Queries still succeed in read-only mode.
    let ro_read = execute_tree_statement(
        "SELECT temp FROM root.prod.d1",
        &root_sess,
        &server.auth,
        &server.tree_schema,
        &server.storage,
        &server.tree_write_config,
        &server.tree_last_cache,
    );
    assert_eq!(ro_read.status.code, 200);
}
