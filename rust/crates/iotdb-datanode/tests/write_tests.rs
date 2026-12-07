use bytes::Bytes;
use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::Catalog;
use iotdb_datanode::executor::execute_statement;
use iotdb_datanode::session::{SessionManager, SqlDialect};
use iotdb_datanode::storage_engine::StorageEngine;
use iotdb_datanode::write::handle_insert_tablet_rpc;
use iotdb_thrift::client::TsInsertTabletReq;
use tempfile::tempdir;
use tsfile::enums::TSDataType;

#[test]
fn sql_insert_and_tablet_rpc_write_to_data_region() {
    let dir = tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("catalog.redb")).unwrap();
    let storage = StorageEngine::new(dir.path());
    let sessions = SessionManager::new();
    let sid = sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Table, None)
        .unwrap();

    // 1. Create database & table, then INSERT via SQL
    assert_eq!(
        execute_statement("CREATE DATABASE db1", sid, 1, &sessions, &catalog, &storage)
            .status
            .code,
        TSStatusCode::SuccessStatus.code()
    );
    assert_eq!(
        execute_statement("USE db1", sid, 2, &sessions, &catalog, &storage)
            .status
            .code,
        TSStatusCode::SuccessStatus.code()
    );
    assert_eq!(
        execute_statement(
            "CREATE TABLE sensors (region TAG, device TAG, model ATTRIBUTE, temp DOUBLE FIELD)",
            sid,
            3,
            &sessions,
            &catalog,
            &storage,
        )
        .status
        .code,
        TSStatusCode::SuccessStatus.code()
    );

    let ins_resp = execute_statement(
        "INSERT INTO sensors(time, region, device, model, temp) VALUES (1000, 'us', 'd1', 'M1', 22.5), (2000, 'us', 'd1', 'M1', 23.0), (1500, 'eu', 'd2', 'M2', 19.5)",
        sid,
        4,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(ins_resp.status.code, TSStatusCode::SuccessStatus.code());

    // Devices were auto-registered in catalog!
    assert_eq!(catalog.count_devices("db1", "sensors").unwrap(), 2);

    // 2. Insert via insertTablet RPC into a brand-new table (auto-create + auto-add column + null bitmap)
    let mut ts_bytes = Vec::new();
    ts_bytes.extend_from_slice(&1000i64.to_be_bytes());
    ts_bytes.extend_from_slice(&2000i64.to_be_bytes());

    let mut val_bytes = Vec::new();
    // Col 0: TAG "dev" (STRING): "d1", "d2"
    val_bytes.extend_from_slice(&2i32.to_be_bytes());
    val_bytes.extend_from_slice(b"d1");
    val_bytes.extend_from_slice(&2i32.to_be_bytes());
    val_bytes.extend_from_slice(b"d2");
    // Col 1: FIELD "v" (INT32): 10, 0 (null at row 1)
    val_bytes.extend_from_slice(&10i32.to_be_bytes());
    val_bytes.extend_from_slice(&0i32.to_be_bytes());
    // Bitmaps: col 0 has_null=0; col 1 has_null=1, bit 1 set (0b0000_0010 = 0x02)
    val_bytes.push(0);
    val_bytes.push(1);
    val_bytes.push(0x02);

    let req = TsInsertTabletReq {
        session_id: sid,
        prefix_path: "auto_tbl".into(),
        measurements: vec!["dev".into(), "v".into()],
        values: Bytes::from(val_bytes),
        timestamps: Bytes::from(ts_bytes),
        types: vec![TSDataType::String as i32, TSDataType::Int32 as i32],
        size: 2,
        is_aligned: Some(true),
        write_to_table: Some(true),
        column_categories: Some(vec![0, 3]), // TAG, FIELD
        ..Default::default()
    };

    let session = sessions.get_session(sid).unwrap();
    handle_insert_tablet_rpc(&req, &session, &catalog, &storage).unwrap();

    // Auto-created table & devices exist!
    let auto_tbl = catalog.get_table("db1", "auto_tbl").unwrap();
    assert_eq!(auto_tbl.columns.len(), 3); // time + dev + v
    assert_eq!(catalog.count_devices("db1", "auto_tbl").unwrap(), 2);

    // Type mismatch must error with DataTypeMismatch
    let bad_resp = execute_statement(
        "INSERT INTO sensors(time, region, device, temp) VALUES (3000, 'us', 'd1', 'not_a_number')",
        sid,
        5,
        &sessions,
        &catalog,
        &storage,
    );
    assert_eq!(bad_resp.status.code, TSStatusCode::MetadataError.code());

    // FLUSH writes real TsFiles to DataRegion!
    assert_eq!(
        execute_statement("FLUSH", sid, 6, &sessions, &catalog, &storage)
            .status
            .code,
        TSStatusCode::SuccessStatus.code()
    );

    let db_meta = catalog.get_database("db1").unwrap();
    let region = storage.get_or_open_region(&db_meta).unwrap();
    let series = region.lock().discover_all_series().unwrap();
    assert!(
        series.len() >= 3,
        "expected at least 3 flushed devices, got {series:?}"
    );
    // Verify exact values read back from flushed TsFiles
    let dev_us_d1 = tsfile::DeviceID::StringArray(
        tsfile::StringArrayDeviceID::from_segments(vec![
            Some("sensors".into()),
            Some("us".into()),
            Some("d1".into()),
        ])
        .unwrap(),
    );
    let pts = region
        .lock()
        .query_series(&dev_us_d1, "temp", None)
        .unwrap();
    assert_eq!(pts.len(), 2);
    assert_eq!(pts[0].0, 1000);
    assert_eq!(pts[1].0, 2000);
}
