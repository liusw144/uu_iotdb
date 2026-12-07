use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::tsblock::TsBlock;
use tempfile::tempdir;
use tsfile::reader::TsValue;

#[test]
fn scalar_aggregate_and_date_bin_group_by_functions() {
    let dir = tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("catalog.redb")).unwrap();
    let storage = StorageEngine::new(dir.path());
    let sessions = SessionManager::new();
    let sid = sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
        .unwrap();

    for sql in [
        "CREATE DATABASE fdb",
        "USE fdb",
        "CREATE TABLE m (region TAG, device TAG, temp DOUBLE FIELD, note STRING FIELD)",
        "INSERT INTO m(time, region, device, temp, note) VALUES (1000, 'us', 'd1', -10.5, 'Alpha'), (3000, 'us', 'd1', 20.0, 'beta'), (6000, 'us', 'd1', 5.5, 'Alpha'), (8000, 'eu', 'd2', -25.0, 'gamma')",
    ] {
        let resp = execute_statement(sql, sid, 1, &sessions, &catalog, &storage);
        assert_eq!(
            resp.status.code,
            TSStatusCode::SuccessStatus.code(),
            "failed: {sql} -> {:?}",
            resp.status.message
        );
    }

    // 1. Scalar functions: abs, upper, lower, CAST(... AS INT32), CASE WHEN
    let resp = execute_statement(
        "SELECT abs(temp) AS a, upper(region) AS r, CAST(temp AS INT32) AS ti, CASE WHEN temp > 0 THEN 'pos' ELSE 'neg' END AS s FROM m WHERE time = 1000",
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
    assert_eq!(blk.position_count(), 1);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Double(10.5)));

    // 2. Time-series aggregate functions: count, sum, avg, min, max, first, last, extreme, count_if, mode
    let resp = execute_statement(
        "SELECT count(temp) AS c, sum(temp) AS s, min(temp) AS mn, max(temp) AS mx, first(temp, time) AS f, last(temp, time) AS l, extreme(temp) AS ex, count_if(temp > 0) AS ci, mode(region) AS md FROM m",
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
    assert_eq!(blk.position_count(), 1);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Int64(4))); // count
    assert_eq!(blk.columns[1].values[0], Some(TsValue::Double(-10.0))); // sum
    assert_eq!(blk.columns[4].values[0], Some(TsValue::Double(-10.5))); // first
    assert_eq!(blk.columns[5].values[0], Some(TsValue::Double(-25.0))); // last
    assert_eq!(blk.columns[6].values[0], Some(TsValue::Double(-25.0))); // extreme
    assert_eq!(blk.columns[7].values[0], Some(TsValue::Int64(2))); // count_if

    // 3. date_bin(5s, time) + GROUP BY
    let resp = execute_statement(
        "SELECT date_bin(5s, time) AS bin, count(temp) AS cnt, first_by(temp, time) AS fb, last_by(temp, time) AS lb FROM m GROUP BY date_bin(5s, time) ORDER BY bin ASC",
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
    assert_eq!(blk.position_count(), 2); // bin 0 (1000, 3000) and bin 5000 (6000, 8000)
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Int64(0)));
    assert_eq!(blk.columns[1].values[0], Some(TsValue::Int64(2)));
    assert_eq!(blk.columns[2].values[0], Some(TsValue::Double(-10.5)));
    assert_eq!(blk.columns[3].values[0], Some(TsValue::Double(20.0)));
    assert_eq!(blk.columns[0].values[1], Some(TsValue::Int64(5000)));
    assert_eq!(blk.columns[1].values[1], Some(TsValue::Int64(2)));
    assert_eq!(blk.columns[2].values[1], Some(TsValue::Double(5.5)));
    assert_eq!(blk.columns[3].values[1], Some(TsValue::Double(-25.0)));
}
