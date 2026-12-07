use std::collections::BTreeMap;

use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::tsblock::TsBlock;
use tempfile::tempdir;
use tsfile::reader::TsValue;

#[test]
fn ddl_and_show_end_to_end() {
    let dir = tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("catalog.redb")).unwrap();
    let storage = StorageEngine::new(dir.path());
    let sessions = SessionManager::new();
    let sid = sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
        .unwrap();

    // CREATE DATABASE + SHOW DATABASES + USE
    let resp = execute_statement(
        "CREATE DATABASE test_db WITH (ttl=3600000)",
        sid,
        1,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());

    let resp = execute_statement("SHOW DATABASES", sid, 2, &sessions, &catalog, &storage);
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(
        resp.columns.as_ref().unwrap(),
        &vec![
            "Database",
            "TTL(ms)",
            "SchemaReplicationFactor",
            "DataReplicationFactor",
            "TimePartitionInterval"
        ]
    );
    let block = TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(block.position_count(), 2); // information_schema + test_db

    let resp = execute_statement("USE test_db", sid, 3, &sessions, &catalog, &storage);
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(resp.database.as_deref(), Some("test_db"));

    // CREATE TABLE + SHOW TABLES + DESC + ALTER TABLE
    let resp = execute_statement(
        "CREATE TABLE sensors (region STRING TAG, device TAG, model ATTRIBUTE, temp DOUBLE FIELD) WITH (ttl=60000)",
        sid,
        4,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());

    let resp = execute_statement("SHOW TABLES", sid, 5, &sessions, &catalog, &storage);
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    let tbl_block =
        TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(tbl_block.position_count(), 1);

    let resp = execute_statement(
        "ALTER TABLE sensors ADD COLUMN humidity FLOAT FIELD",
        sid,
        6,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());

    let resp = execute_statement("DESC sensors", sid, 7, &sessions, &catalog, &storage);
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    let desc_block =
        TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(desc_block.position_count(), 6); // time + region + device + model + temp + humidity

    // Seed a device and verify SHOW DEVICES + COUNT DEVICES
    let mut attrs = BTreeMap::new();
    attrs.insert("model".into(), Some("M1".into()));
    catalog
        .upsert_device(
            "test_db",
            "sensors",
            vec![Some("us".into()), Some("d1".into())],
            attrs,
        )
        .unwrap();

    let resp = execute_statement(
        "SHOW DEVICES FROM sensors",
        sid,
        8,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(
        resp.columns.as_ref().unwrap(),
        &vec!["region", "device", "model"]
    );
    let dev_block =
        TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(dev_block.position_count(), 1);

    let resp = execute_statement(
        "COUNT DEVICES FROM sensors",
        sid,
        9,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    let cnt_block =
        TsBlock::deserialize_from_bytes(&resp.query_result.as_ref().unwrap()[0]).unwrap();
    assert_eq!(cnt_block.columns[0].values[0], Some(TsValue::Int64(1)));

    // DROP TABLE + DROP DATABASE
    let resp = execute_statement("DROP TABLE sensors", sid, 10, &sessions, &catalog, &storage);
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    let resp = execute_statement(
        "DROP DATABASE test_db",
        sid,
        11,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
}
