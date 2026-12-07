use bytes::Bytes;
use iotdb_common::{PartialPath, TSStatusCode};
use iotdb_datanode::{
    encode_record_values_buffer, encode_tablet_column, execute_tree_ddl_or_insert_sql,
    execute_tree_insert_record, execute_tree_insert_records,
    execute_tree_insert_records_of_one_device, execute_tree_insert_string_record,
    execute_tree_insert_string_records, execute_tree_insert_string_records_of_one_device,
    execute_tree_insert_tablet, execute_tree_insert_tablets, StorageEngine, TreeWriteConfig,
};
use iotdb_schema::SchemaRegion;
use iotdb_thrift::client::{
    TsInsertRecordReq, TsInsertRecordsOfOneDeviceReq, TsInsertRecordsReq, TsInsertStringRecordReq,
    TsInsertStringRecordsOfOneDeviceReq, TsInsertStringRecordsReq, TsInsertTabletReq,
    TsInsertTabletsReq,
};
use tempfile::TempDir;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;
use tsfile::DeviceID;

#[test]
fn tree_all_8_write_rpcs_sql_insert_auto_schema_and_error_codes() {
    let dir = TempDir::new().unwrap();
    let schema = SchemaRegion::open(dir.path().join("schema")).unwrap();
    let storage = StorageEngine::new(dir.path().join("data"));
    let cfg = TreeWriteConfig::default();

    // 1. insertRecord (auto-creates database root.sg and non-aligned series d1.s_bool/s_int/s_flt/s_txt)
    let rec_buf = encode_record_values_buffer(&[
        Some(TsValue::Boolean(true)),
        Some(TsValue::Int32(42)),
        Some(TsValue::Float(3.5)),
        Some(TsValue::Text(Binary::from_str_utf8("hello"))),
    ]);
    execute_tree_insert_record(
        &TsInsertRecordReq {
            session_id: 1,
            prefix_path: "root.sg.d1".into(),
            measurements: vec![
                "s_bool".into(),
                "s_int".into(),
                "s_flt".into(),
                "s_txt".into(),
            ],
            values: Bytes::from(rec_buf),
            timestamp: 1000,
            is_aligned: Some(false),
            is_write_to_table: None,
            column_categoryies: None,
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 2. insertRecords (multi-device batch)
    let b1 = encode_record_values_buffer(&[Some(TsValue::Int32(43))]);
    let b2 = encode_record_values_buffer(&[Some(TsValue::Double(99.25))]);
    execute_tree_insert_records(
        &TsInsertRecordsReq {
            session_id: 1,
            prefix_paths: vec!["root.sg.d1".into(), "root.sg.d2".into()],
            measurements_list: vec![vec!["s_int".into()], vec!["s_dbl".into()]],
            values_list: vec![Bytes::from(b1), Bytes::from(b2)],
            timestamps: vec![2000, 2000],
            is_aligned: Some(false),
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 3. insertRecordsOfOneDevice (aligned device root.sg.aligned1 with null value)
    let a1 = encode_record_values_buffer(&[Some(TsValue::Int64(10)), Some(TsValue::Double(1.25))]);
    let a2 = encode_record_values_buffer(&[None, Some(TsValue::Double(2.5))]);
    execute_tree_insert_records_of_one_device(
        &TsInsertRecordsOfOneDeviceReq {
            session_id: 1,
            prefix_path: "root.sg.aligned1".into(),
            measurements_list: vec![
                vec!["v1".into(), "v2".into()],
                vec!["v1".into(), "v2".into()],
            ],
            values_list: vec![Bytes::from(a1), Bytes::from(a2)],
            timestamps: vec![100, 200],
            is_aligned: Some(true),
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 4. insertStringRecord (type inference: "true" -> Boolean, "123" -> Int64, "4.5" -> Float, "abc" -> Text)
    execute_tree_insert_string_record(
        &TsInsertStringRecordReq {
            session_id: 1,
            prefix_path: "root.sg.str_dev".into(),
            measurements: vec!["b".into(), "i".into(), "f".into(), "t".into()],
            values: vec!["true".into(), "123".into(), "4.5".into(), "abc".into()],
            timestamp: 500,
            is_aligned: Some(false),
            timeout: None,
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();
    let (m_b, _) = schema
        .get_measurement(&PartialPath::parse("root.sg.str_dev").unwrap(), "b")
        .unwrap();
    assert_eq!(m_b.data_type, TSDataType::Boolean);
    let (m_i, _) = schema
        .get_measurement(&PartialPath::parse("root.sg.str_dev").unwrap(), "i")
        .unwrap();
    assert_eq!(m_i.data_type, TSDataType::Int64);

    // 5. insertStringRecords
    execute_tree_insert_string_records(
        &TsInsertStringRecordsReq {
            session_id: 1,
            prefix_paths: vec!["root.sg.str_dev".into()],
            measurements_list: vec![vec!["i".into(), "t".into()]],
            values_list: vec![vec!["456".into(), "xyz".into()]],
            timestamps: vec![600],
            is_aligned: Some(false),
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 6. insertStringRecordsOfOneDevice
    execute_tree_insert_string_records_of_one_device(
        &TsInsertStringRecordsOfOneDeviceReq {
            session_id: 1,
            prefix_path: "root.sg.str_dev".into(),
            measurements_list: vec![vec!["i".into()], vec!["i".into()]],
            values_list: vec![vec!["700".into()], vec!["800".into()]],
            timestamps: vec![700, 800],
            is_aligned: Some(false),
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 7. insertTablet (aligned tablet with null)
    let mut ts_buf = Vec::new();
    for t in [300i64, 400i64] {
        ts_buf.extend_from_slice(&t.to_be_bytes());
    }
    let mut col_buf = Vec::new();
    col_buf.extend_from_slice(&encode_tablet_column(
        TSDataType::Int64,
        &[Some(TsValue::Int64(30)), None],
    ));
    col_buf.extend_from_slice(&encode_tablet_column(
        TSDataType::Double,
        &[Some(TsValue::Double(3.5)), Some(TsValue::Double(4.5))],
    ));
    execute_tree_insert_tablet(
        &TsInsertTabletReq {
            session_id: 1,
            prefix_path: "root.sg.aligned1".into(),
            measurements: vec!["v1".into(), "v2".into()],
            values: Bytes::from(col_buf.clone()),
            timestamps: Bytes::from(ts_buf.clone()),
            types: vec![
                TSDataType::Int64.serialize() as i32,
                TSDataType::Double.serialize() as i32,
            ],
            size: 2,
            is_aligned: Some(true),
            write_to_table: Some(false),
            column_categories: None,
            is_compressed: None,
            encoding_types: None,
            compress_type: None,
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 8. insertTablets (multi-device batch)
    let mut ts_buf2 = Vec::new();
    ts_buf2.extend_from_slice(&500i64.to_be_bytes());
    let col_buf2 = encode_tablet_column(TSDataType::Int32, &[Some(TsValue::Int32(99))]);
    execute_tree_insert_tablets(
        &TsInsertTabletsReq {
            session_id: 1,
            prefix_paths: vec!["root.sg.d1".into()],
            measurements_list: vec![vec!["s_int".into()]],
            values_list: vec![Bytes::from(col_buf2)],
            timestamps_list: vec![Bytes::from(ts_buf2)],
            types_list: vec![vec![TSDataType::Int32.serialize() as i32]],
            size_list: vec![1],
            is_aligned: Some(false),
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // 9. Tree SQL DDL + INSERT INTO root.xxx
    execute_tree_ddl_or_insert_sql(
        "CREATE TIMESERIES root.sg.sql_dev.temp WITH DATATYPE=DOUBLE, ENCODING=GORILLA",
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();
    execute_tree_ddl_or_insert_sql(
        "INSERT INTO root.sg.sql_dev(time, temp) VALUES (10, 22.5), (20, 23.0)",
        &schema,
        &storage,
        &cfg,
    )
    .unwrap();

    // Error-code alignment checks:
    // (a) Aligned mismatch -> AlignedTimeseriesError (609)
    let align_err = execute_tree_ddl_or_insert_sql(
        "INSERT INTO root.sg.aligned1(time, v1) VALUES (999, 1)",
        &schema,
        &storage,
        &cfg,
    )
    .unwrap_err();
    assert_eq!(
        align_err.status_code(),
        TSStatusCode::AlignedTimeseriesError
    );

    // (b) Type mismatch -> DataTypeMismatch (614)
    let type_err = execute_tree_insert_string_record(
        &TsInsertStringRecordReq {
            session_id: 1,
            prefix_path: "root.sg.str_dev".into(),
            measurements: vec!["i".into()],
            values: vec!["not_a_number".into()],
            timestamp: 900,
            is_aligned: Some(false),
            timeout: None,
        },
        &schema,
        &storage,
        &cfg,
    )
    .unwrap_err();
    assert_eq!(type_err.status_code(), TSStatusCode::DataTypeMismatch);

    // (c) Disabled auto-create schema -> DatabaseNotExist / PathNotExist
    let strict_cfg = TreeWriteConfig {
        enable_auto_create_schema: false,
        ..Default::default()
    };
    let no_db = execute_tree_ddl_or_insert_sql(
        "INSERT INTO root.no_such_db.d1(time, s1) VALUES (1, 1)",
        &schema,
        &storage,
        &strict_cfg,
    )
    .unwrap_err();
    assert_eq!(no_db.status_code(), TSStatusCode::DatabaseNotExist);

    let no_series = execute_tree_ddl_or_insert_sql(
        "INSERT INTO root.sg.d1(time, missing_s) VALUES (1, 1)",
        &schema,
        &storage,
        &strict_cfg,
    )
    .unwrap_err();
    assert_eq!(no_series.status_code(), TSStatusCode::PathNotExist);

    // Flush to TsFile & verify persisted rows in DataRegion!
    storage.flush_all().unwrap();
    let region = storage.get_or_open_tree_region("root.sg").unwrap();
    let dev_sql = DeviceID::from_path_str("root.sg.sql_dev").unwrap();
    let pts = region.lock().query_series(&dev_sql, "temp", None).unwrap();
    assert_eq!(pts.len(), 2);
    assert_eq!(pts[0], (10, TsValue::Double(22.5)));
    assert_eq!(pts[1], (20, TsValue::Double(23.0)));

    let dev_aligned = DeviceID::from_path_str("root.sg.aligned1").unwrap();
    let v2_pts = region
        .lock()
        .query_series(&dev_aligned, "v2", None)
        .unwrap();
    assert_eq!(v2_pts.len(), 4);
    assert_eq!(v2_pts[0], (100, TsValue::Double(1.25)));
    assert_eq!(v2_pts[3], (400, TsValue::Double(4.5)));
}
