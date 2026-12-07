use std::collections::BTreeMap;

use iotdb_common::TSStatusCode;
use iotdb_datanode::catalog::{
    Catalog, ColumnCategory, ColumnSchema, INFORMATION_SCHEMA_DB, TIME_COLUMN_NAME,
};
use tempfile::tempdir;
use tsfile::enums::TSDataType;

#[test]
fn catalog_crud_and_restart_persistence() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("catalog.redb");

    {
        let cat = Catalog::open(&db_path).unwrap();
        assert!(cat.database_exists(INFORMATION_SCHEMA_DB));

        // Create database with properties
        let mut props = BTreeMap::new();
        props.insert("TTL".into(), "3600000".into());
        props.insert("time_partition_interval".into(), "86400000".into());
        let db1 = cat.create_database("TestDB", false, props).unwrap();
        assert_eq!(db1.name, "testdb");
        assert_eq!(db1.ttl_ms, Some(3_600_000));
        assert_eq!(db1.time_partition_interval_ms, 86_400_000);
        assert_eq!(db1.data_region_id, 1);

        // Duplicate create fails without IF NOT EXISTS, succeeds with IF NOT EXISTS
        let err = cat
            .create_database("testdb", false, BTreeMap::new())
            .unwrap_err();
        assert_eq!(err.status_code(), TSStatusCode::DatabaseAlreadyExists);
        let db1_again = cat
            .create_database("TESTDB", true, BTreeMap::new())
            .unwrap();
        assert_eq!(db1_again.data_region_id, 1);

        // Second database gets monotonically increasing DataRegion ID
        let db2 = cat.create_database("db2", false, BTreeMap::new()).unwrap();
        assert_eq!(db2.data_region_id, 2);

        // Create table without explicit TIME column -> auto-prepended `time TIMESTAMP TIME`
        let cols = vec![
            ColumnSchema::tag("region"),
            ColumnSchema::tag("device"),
            ColumnSchema::attribute("model"),
            ColumnSchema::field("temperature", TSDataType::Double),
        ];
        let mut tprops = BTreeMap::new();
        tprops.insert("ttl".into(), "60000".into());
        let tbl = cat
            .create_table(
                "testdb",
                "Sensors",
                cols,
                tprops,
                Some("sensor table".into()),
                false,
            )
            .unwrap();
        assert_eq!(tbl.name, "sensors");
        assert_eq!(tbl.columns.len(), 5);
        assert_eq!(tbl.columns[0].name, TIME_COLUMN_NAME);
        assert_eq!(tbl.columns[0].category, ColumnCategory::Time);
        assert_eq!(tbl.columns[0].data_type, TSDataType::Timestamp);
        assert_eq!(tbl.ttl_display(), "60000");

        // Alter table: add column, set properties, drop field column
        cat.alter_table_add_column(
            "testdb",
            "sensors",
            ColumnSchema::field("humidity", TSDataType::Float),
            false,
            false,
        )
        .unwrap();
        let mut set_props = BTreeMap::new();
        set_props.insert("ttl".into(), Some("INF".into()));
        cat.alter_table_set_properties("testdb", "sensors", set_props, false)
            .unwrap();

        // Upsert devices (TAG tuple -> DeviceID + ATTRIBUTE)
        let mut attrs = BTreeMap::new();
        attrs.insert("model".into(), Some("M1".into()));
        let dev = cat
            .upsert_device(
                "testdb",
                "sensors",
                vec![Some("us-east".into()), Some("d1".into())],
                attrs,
            )
            .unwrap();
        assert_eq!(dev.device_id, "sensors.us-east.d1");
        assert_eq!(dev.attributes.get("model"), Some(&Some("M1".to_string())));

        // Upsert second device with trailing null tag
        let dev2 = cat
            .upsert_device(
                "testdb",
                "sensors",
                vec![Some("eu-west".into()), None],
                BTreeMap::new(),
            )
            .unwrap();
        assert_eq!(dev2.device_id, "sensors.eu-west");
        assert_eq!(cat.count_devices("testdb", "sensors").unwrap(), 2);
    }

    // Reopen catalog from disk and verify full persistence!
    {
        let cat = Catalog::open(&db_path).unwrap();
        let db1 = cat.get_database("testdb").unwrap();
        assert_eq!(db1.data_region_id, 1);
        assert_eq!(db1.ttl_ms, Some(3_600_000));

        let db3 = cat.create_database("db3", false, BTreeMap::new()).unwrap();
        assert_eq!(db3.data_region_id, 3);

        let tbl = cat.get_table("testdb", "sensors").unwrap();
        assert_eq!(tbl.columns.len(), 6);
        assert_eq!(tbl.ttl_display(), "INF");
        assert!(tbl.column("humidity").is_some());

        // Cannot drop TAG or TIME column
        let err = cat
            .alter_table_drop_column("testdb", "sensors", "region", false, false)
            .unwrap_err();
        assert_eq!(err.status_code(), TSStatusCode::SemanticError);

        // Can drop FIELD column
        cat.alter_table_drop_column("testdb", "sensors", "humidity", false, false)
            .unwrap();
        assert!(cat
            .get_table("testdb", "sensors")
            .unwrap()
            .column("humidity")
            .is_none());

        // Devices survived restart
        let devices = cat.list_devices("testdb", "sensors").unwrap();
        assert_eq!(devices.len(), 2);

        // Drop database cascades to tables & devices
        cat.drop_database("testdb", false).unwrap();
        assert!(!cat.database_exists("testdb"));
        assert!(cat.get_table("testdb", "sensors").is_none());
    }
}
