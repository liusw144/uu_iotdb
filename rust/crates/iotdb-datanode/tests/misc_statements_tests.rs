use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::tsblock::TsBlock;
use tempfile::tempdir;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

#[test]
fn delete_update_explain_and_show_admin_statements() {
    let dir = tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("catalog.redb")).unwrap();
    let storage = StorageEngine::new(dir.path());
    let sessions = SessionManager::new();
    let sid = sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
        .unwrap();

    for sql in [
        "CREATE DATABASE mdb",
        "USE mdb",
        "CREATE TABLE sensors (region TAG, device TAG, model ATTRIBUTE, temp DOUBLE FIELD)",
        "INSERT INTO sensors(time, region, device, model, temp) VALUES (1000, 'us', 'd1', 'M1', 10.0), (2000, 'us', 'd1', 'M1', 20.0), (3000, 'us', 'd1', 'M1', 30.0), (1500, 'eu', 'd2', 'M1', 15.0)",
    ] {
        assert_eq!(
            execute_statement(sql, sid, 1, &sessions, &catalog, &storage)
                .status
                .code,
            TSStatusCode::SuccessStatus.code()
        );
    }

    // 1. UPDATE attribute on matching TAG
    let resp = execute_statement(
        "UPDATE sensors SET model = 'M2' WHERE region = 'us'",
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
    let resp = execute_statement(
        "SELECT model FROM sensors WHERE region = 'us' ORDER BY time ASC LIMIT 1",
        sid,
        3,
        &sessions,
        &catalog,
        &storage,
    );
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(
        blk.columns[0].values[0],
        Some(TsValue::Text(Binary::from("M2")))
    );

    // 2. FLUSH then DELETE time range [1000, 2000] for region = 'us' (writes .mods2)
    assert_eq!(
        execute_statement("FLUSH", sid, 4, &sessions, &catalog, &storage)
            .status
            .code,
        TSStatusCode::SuccessStatus.code()
    );
    let resp = execute_statement(
        "DELETE FROM sensors WHERE region = 'us' AND time >= 1000 AND time <= 2000",
        sid,
        5,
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

    // Only t=3000 (us) and t=1500 (eu) remain!
    let resp = execute_statement(
        "SELECT time, region FROM sensors ORDER BY time ASC",
        sid,
        6,
        &sessions,
        &catalog,
        &storage,
    );
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 2);
    assert_eq!(blk.columns[0].values[0], Some(TsValue::Timestamp(1500)));
    assert_eq!(blk.columns[0].values[1], Some(TsValue::Timestamp(3000)));

    // 3. EXPLAIN
    let resp = execute_statement(
        "EXPLAIN SELECT * FROM sensors",
        sid,
        7,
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
    assert_eq!(resp.columns.as_ref().unwrap(), &vec!["distribution plan"]);
    let blk = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert!(blk.position_count() >= 1);

    // 4. SHOW QUERIES / SHOW VARIABLES / SHOW CLUSTER
    assert_eq!(
        execute_statement("SHOW QUERIES", sid, 8, &sessions, &catalog, &storage)
            .status
            .code,
        TSStatusCode::SuccessStatus.code()
    );
    let vars = execute_statement("SHOW VARIABLES", sid, 9, &sessions, &catalog, &storage);
    assert_eq!(vars.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(vars.columns.as_ref().unwrap(), &vec!["Variable", "Value"]);

    let cluster = execute_statement("SHOW CLUSTER", sid, 10, &sessions, &catalog, &storage);
    assert_eq!(cluster.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(
        cluster.columns.as_ref().unwrap(),
        &vec![
            "NodeID",
            "NodeType",
            "Status",
            "InternalAddress",
            "InternalPort",
            "Version",
            "BuildInfo"
        ]
    );
}
