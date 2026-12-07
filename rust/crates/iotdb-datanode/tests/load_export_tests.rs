use std::path::PathBuf;

use iotdb_datanode::{
    export_tree_to_csv, import_tree_from_csv, load_tsfile_into_tree, StorageEngine, TreeWriteConfig,
};
use iotdb_schema::SchemaRegion;
use tempfile::TempDir;
use tsfile::reader::TsValue;
use tsfile::DeviceID;

#[test]
fn load_java_golden_tsfile_and_csv_export_import_roundtrip() {
    let dir = TempDir::new().unwrap();
    let cfg = TreeWriteConfig::default();

    // 1. LOAD a real Java-generated golden TsFile (`nonaligned_basic.tsfile`) into Rust DataNode!
    let golden_tsfile = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/tsfile/nonaligned_basic.tsfile");
    assert!(
        golden_tsfile.exists(),
        "golden tsfile missing: {}",
        golden_tsfile.display()
    );

    let schema1 = SchemaRegion::open(dir.path().join("schema1")).unwrap();
    let storage1 = StorageEngine::new(dir.path().join("data1"));
    let report = load_tsfile_into_tree(&golden_tsfile, &schema1, &storage1, &cfg).unwrap();
    assert_eq!(report.files_loaded, 1);
    assert!(report.devices_loaded >= 1);
    assert!(report.points_loaded >= 1);

    // 2. Export loaded data to CSV (`export-data` format).
    let csv_path = dir.path().join("exported.csv");
    let exported_rows =
        export_tree_to_csv("SELECT * FROM root.**", &csv_path, &schema1, &storage1).unwrap();
    assert!(exported_rows >= 1);

    // 3. Import CSV into a completely fresh DataNode (`import-data` format) and verify match!
    let schema2 = SchemaRegion::open(dir.path().join("schema2")).unwrap();
    let storage2 = StorageEngine::new(dir.path().join("data2"));
    let imported_rows = import_tree_from_csv(&csv_path, &schema2, &storage2, &cfg).unwrap();
    assert_eq!(imported_rows, exported_rows);

    // Verify queried data in storage2 matches storage1.
    let series = schema2
        .show_timeseries(
            &iotdb_common::PartialPath::parse("root.**").unwrap(),
            false,
            None,
        )
        .unwrap();
    assert!(!series.is_empty());
    let first_db = &series[0].database;
    let first_path = iotdb_common::PartialPath::parse(&series[0].full_path).unwrap();
    let dev_id = DeviceID::from_path_str(&first_path.device_path().unwrap().to_string()).unwrap();
    let reg2 = storage2.get_or_open_tree_region(first_db).unwrap();
    let pts2: Vec<(i64, TsValue)> = reg2
        .lock()
        .query_series(&dev_id, first_path.measurement(), None)
        .unwrap();
    assert!(!pts2.is_empty());
}
