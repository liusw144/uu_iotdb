use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::tsblock::TsBlock;
use iotdb_query::TableDeviceLastCache;
use tempfile::tempdir;
use tsfile::reader::TsValue;

#[test]
fn join_cte_subquery_window_fill_and_last_cache() {
    let dir = tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("catalog.redb")).unwrap();
    let storage = StorageEngine::new(dir.path());
    let sessions = SessionManager::new();
    let sid = sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
        .unwrap();

    for sql in [
        "CREATE DATABASE adv",
        "USE adv",
        "CREATE TABLE t1 (dev TAG, v1 DOUBLE FIELD, v2 DOUBLE FIELD)",
        "CREATE TABLE t2 (dev TAG, label STRING FIELD)",
        "INSERT INTO t1(time, dev, v1, v2) VALUES (1000, 'd1', 10.0, 100.0), (2000, 'd1', NULL, 200.0), (3000, 'd1', 30.0, 300.0), (1000, 'd2', 5.0, 50.0)",
        "INSERT INTO t2(time, dev, label) VALUES (1000, 'd1', 'primary'), (1000, 'd2', 'backup')",
    ] {
        let resp = execute_statement(sql, sid, 1, &sessions, &catalog, &storage);
        assert_eq!(
            resp.status.code,
            TSStatusCode::SuccessStatus.code(),
            "failed: {sql} -> {:?}",
            resp.status.message
        );
    }

    // 1. INNER JOIN & LEFT JOIN
    let resp = execute_statement(
        "SELECT t1.time, t1.dev, t1.v1, t2.label FROM t1 INNER JOIN t2 ON t1.dev = t2.dev AND t1.time = t2.time ORDER BY t1.dev ASC",
        sid,
        2,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "{:?}",
        resp.status.message
    );
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 2);

    // 2. WITH CTE + Subquery
    let resp = execute_statement(
        "WITH d1_rows AS (SELECT time, v2 FROM t1 WHERE dev IN (SELECT dev FROM t2 WHERE label = 'primary')) SELECT count(v2) AS c, sum(v2) AS s FROM d1_rows",
        sid,
        3,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "{:?}",
        resp.status.message
    );
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Int64(3)));
    assert_eq!(blk.columns[1].values[0], Some(TsValue::Double(600.0)));

    // 3. Window function: ROW_NUMBER() + running SUM()
    let resp = execute_statement(
        "SELECT time, ROW_NUMBER() OVER (PARTITION BY dev ORDER BY time ASC) AS rn, SUM(v2) OVER (PARTITION BY dev ORDER BY time ASC) AS running_sum FROM t1 WHERE dev = 'd1' ORDER BY time ASC",
        sid,
        4,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "{:?}",
        resp.status.message
    );
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 3);
    assert_eq!(blk.columns[1].values[2], Some(TsValue::Int64(3)));
    assert_eq!(blk.columns[2].values[2], Some(TsValue::Double(600.0)));

    // 4. FILL METHOD PREVIOUS / LINEAR / CONSTANT
    let resp_prev = execute_statement(
        "SELECT time, v1 FROM t1 WHERE dev = 'd1' ORDER BY time ASC FILL METHOD PREVIOUS",
        sid,
        5,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(
        resp_prev.status.code,
        TSStatusCode::SuccessStatus.code(),
        "{:?}",
        resp_prev.status.message
    );
    let blk =
        TsBlock::deserialize_from_bytes(&resp_prev.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.columns[1].values[1], Some(TsValue::Double(10.0)));

    let resp_lin = execute_statement(
        "SELECT time, v1 FROM t1 WHERE dev = 'd1' ORDER BY time ASC FILL METHOD LINEAR",
        sid,
        6,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(
        resp_lin.status.code,
        TSStatusCode::SuccessStatus.code(),
        "{:?}",
        resp_lin.status.message
    );
    let blk = TsBlock::deserialize_from_bytes(&resp_lin.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.columns[1].values[1], Some(TsValue::Double(20.0)));

    let resp_const = execute_statement(
        "SELECT time, v1 FROM t1 WHERE dev = 'd1' ORDER BY time ASC FILL METHOD CONSTANT -1.0",
        sid,
        7,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(
        resp_const.status.code,
        TSStatusCode::SuccessStatus.code(),
        "{:?}",
        resp_const.status.message
    );
    let blk =
        TsBlock::deserialize_from_bytes(&resp_const.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.columns[1].values[1], Some(TsValue::Double(-1.0)));

    // 5. TableDeviceLastCache
    let cache = TableDeviceLastCache::new();
    cache.update_if_newer("adv", "t1", "t1.d1", "v1", 1000, TsValue::Double(10.0));
    cache.update_if_newer("adv", "t1", "t1.d1", "v1", 3000, TsValue::Double(30.0));
    cache.update_if_newer("adv", "t1", "t1.d1", "v1", 2000, TsValue::Double(20.0)); // older ignored
    let latest = cache.get("adv", "t1", "t1.d1", "v1").unwrap();
    assert_eq!(latest.timestamp, 3000);
    assert_eq!(latest.value, TsValue::Double(30.0));
    cache.invalidate_table("adv", "t1");
    assert!(cache.is_empty());
}
