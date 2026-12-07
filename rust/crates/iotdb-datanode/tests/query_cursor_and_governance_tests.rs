// End-to-end tests for P1 #6 + P2 #10:
// - Server-side Thrift query cursor pagination (`fetchResultsV2` with `fetch_size`)
// - `SHOW QUERIES` active query listing
// - `KILL QUERY <id>` with RBAC `Maintain` privilege check
// - Slow query tracking & Prometheus metrics (`iotdb_rust_active_queries`, `iotdb_rust_slow_queries_total`)

use std::sync::Arc;
use std::time::Duration;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, MetricsRegistry, SqlDialect, TsBlock};
use iotdb_thrift::client::{TsExecuteStatementReq, TsFetchResultsReq};

fn exec_req(session_id: i64, sql: &str, fetch_size: Option<i32>) -> TsExecuteStatementReq {
    TsExecuteStatementReq {
        session_id,
        statement: sql.to_string().into(),
        statement_id: 1,
        fetch_size,
        timeout: None,
        enable_redirect_query: None,
        jdbc_query: None,
    }
}

#[test]
fn fetch_results_v2_pagination_show_queries_kill_query_and_slow_query_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    srv.auth.create_user("viewer", "viewpass").unwrap();

    let root_sid = srv
        .sessions
        .create_authenticated_session("root", "UTC", SqlDialect::Tree, None);
    let viewer_sid =
        srv.sessions
            .create_authenticated_session("viewer", "UTC", SqlDialect::Tree, None);

    // 1. Insert 10 rows into root.page_db.d1.
    for i in 0..10 {
        let sql = format!(
            "INSERT INTO root.page_db.d1(timestamp, s1) VALUES ({}, {})",
            1_000 + i * 100,
            i * 10
        );
        let r = srv.execute_statement_req(exec_req(root_sid, &sql, None));
        assert_eq!(r.status.code, TSStatusCode::SuccessStatus.code());
    }

    // 2. Query with fetch_size = 3 -> page 1 returns 3 rows, more_data = true, cursor registered.
    let p1 = srv.execute_statement_req(exec_req(
        root_sid,
        "SELECT s1 FROM root.page_db.d1",
        Some(3),
    ));
    assert_eq!(p1.status.code, 200);
    assert_eq!(p1.more_data, Some(true));
    let qid = p1.query_id.expect("paginated query must return query_id");
    assert_eq!(srv.query_manager.active_queries_count(), 1);

    let b1 = TsBlock::deserialize_from_bytes(&p1.query_result.unwrap()[0]).unwrap();
    assert_eq!(b1.position_count(), 3);

    // 3. SHOW QUERIES lists the active paginated cursor.
    let show = srv.execute_statement_req(exec_req(root_sid, "SHOW QUERIES", None));
    assert_eq!(show.status.code, 200);
    let show_blk = TsBlock::deserialize_from_bytes(&show.query_result.unwrap()[0]).unwrap();
    assert_eq!(show_blk.position_count(), 1);

    // 4. Fetch remaining pages via fetchResultsV2 until more_data == false (3 + 3 + 3 + 1 = 10 rows).
    let mut total_rows = b1.position_count();
    let mut has_more = true;
    while has_more {
        let f = srv.fetch_results_req(TsFetchResultsReq {
            session_id: root_sid,
            statement: "SELECT s1 FROM root.page_db.d1".into(),
            fetch_size: 3,
            query_id: qid,
            is_align: true,
            timeout: None,
            statement_id: Some(1),
        });
        assert_eq!(f.status.code, 200);
        assert!(f.has_result_set);
        let blk = TsBlock::deserialize_from_bytes(&f.query_result.unwrap()[0]).unwrap();
        total_rows += blk.position_count();
        has_more = f.more_data.unwrap_or(false);
    }
    assert_eq!(total_rows, 10);
    assert_eq!(srv.query_manager.active_queries_count(), 0);

    // 5. Open a new cursor and verify KILL QUERY enforces RBAC Maintain privilege.
    let p2 = srv.execute_statement_req(exec_req(
        root_sid,
        "SELECT s1 FROM root.page_db.d1",
        Some(2),
    ));
    let qid2 = p2.query_id.unwrap();
    assert_eq!(srv.query_manager.active_queries_count(), 1);

    let deny = srv.execute_statement_req(exec_req(viewer_sid, &format!("KILL QUERY {qid2}"), None));
    assert_eq!(deny.status.code, TSStatusCode::NoPermission.code());
    assert_eq!(srv.query_manager.active_queries_count(), 1);

    let killed = srv.execute_statement_req(exec_req(root_sid, &format!("KILL QUERY {qid2}"), None));
    assert_eq!(killed.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(srv.query_manager.active_queries_count(), 0);

    // 6. Slow query counter & Prometheus exposure.
    srv.query_manager
        .set_slow_query_threshold(Duration::from_millis(1));
    srv.query_manager
        .observe_latency("root", "SELECT * FROM root.**", Duration::from_millis(25));
    let prom = MetricsRegistry::from_server(Arc::clone(&srv)).render_prometheus();
    assert!(prom.contains("iotdb_rust_active_queries 0"), "{prom}");
    assert!(prom.contains("iotdb_rust_slow_queries_total 1"), "{prom}");
}
