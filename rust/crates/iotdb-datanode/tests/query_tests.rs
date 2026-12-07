use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::tsblock::TsBlock;
use tempfile::tempdir;
use tsfile::reader::TsValue;

#[test]
fn datafusion_select_scan_pushdown_order_limit_offset() {
    let dir = tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("catalog.redb")).unwrap();
    let storage = StorageEngine::new(dir.path());
    let sessions = SessionManager::new();
    let sid = sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
        .unwrap();

    for sql in [
        "CREATE DATABASE qdb",
        "USE qdb",
        "CREATE TABLE sensors (region TAG, device TAG, model ATTRIBUTE, temp DOUBLE FIELD, hum INT32 FIELD)",
        "INSERT INTO sensors(time, region, device, model, temp, hum) VALUES (1000, 'us', 'd1', 'M1', 20.5, 50), (2000, 'us', 'd1', 'M1', 25.0, 55), (3000, 'us', 'd2', 'M2', 30.0, 60), (1500, 'eu', 'd3', 'M1', 18.0, 45)",
    ] {
        let resp = execute_statement(sql, sid, 1, &sessions, &catalog, &storage);
        assert_eq!(
            resp.status.code,
            TSStatusCode::SuccessStatus.code(),
            "failed: {sql} -> {:?}",
            resp.status.message
        );
    }

    // 1. SELECT * ORDER BY time ASC
    let resp = execute_statement(
        "SELECT * FROM sensors ORDER BY time ASC",
        sid,
        2,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(
        resp.columns.as_ref().unwrap(),
        &vec!["time", "region", "device", "model", "temp", "hum"]
    );
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 4);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Timestamp(1000)));
    assert_eq!(blk.columns[0].values[3], Some(TsValue::Timestamp(3000)));

    // 2. Projection + WHERE time + TAG + ATTRIBUTE + FIELD + LIMIT/OFFSET
    let resp = execute_statement(
        "SELECT time, device, temp FROM sensors WHERE region = 'us' AND time >= 1500 ORDER BY time DESC LIMIT 1 OFFSET 1",
        sid,
        3,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 1);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Timestamp(2000)));
    assert_eq!(blk.columns[2].values[0], Some(TsValue::Double(25.0)));

    // 3. ATTRIBUTE pruning + FLUSH -> query still reads identically from flushed TsFiles!
    assert_eq!(
        execute_statement("FLUSH", sid, 4, &sessions, &catalog, &storage)
            .status
            .code,
        TSStatusCode::SuccessStatus.code()
    );
    let resp = execute_statement(
        "SELECT device, hum FROM sensors WHERE model = 'M1' AND hum > 45 ORDER BY time ASC",
        sid,
        5,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 2);
    assert_eq!(blk.columns[1].values[0], Some(TsValue::Int32(50)));
    assert_eq!(blk.columns[1].values[1], Some(TsValue::Int32(55)));
}
