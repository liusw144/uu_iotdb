use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, WritePlanNode};
use iotdb_storage::{
    dump_database_storage, parse_tree_device_id, purge_expired_tsfiles, DataRegion,
    DataRegionConfig, SnapshotLoader, SnapshotTaker, TTLManager, SNAPSHOT_LOG_FILENAME,
};
use iotdb_wal::WALMode;
use tempfile::TempDir;
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::{CompressionType, TSDataType, TSEncoding};

fn row_node(device: &str, time: i64, val: i32, idx: i64) -> WritePlanNode {
    WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: device.to_string(),
        is_aligned: false,
        time,
        schemas: vec![MeasurementSchema::new(
            "s1",
            TSDataType::Int32,
            TSEncoding::Ts2Diff,
            CompressionType::Lz4,
            None,
        )],
        values: vec![Some(TsValue::Int32(val))],
        search_index: idx,
    })
}

#[test]
fn ttl_hides_expired_data_on_query_and_purges_expired_files() {
    let mut ttl_mgr = TTLManager::new();
    ttl_mgr.set_ttl("root.ttl.**", 5000);
    ttl_mgr.set_ttl("root.ttl.d2.**", 2000);
    assert_eq!(ttl_mgr.get_ttl_for_device("root.ttl.d1"), 5000);
    assert_eq!(ttl_mgr.get_ttl_for_device("root.ttl.d2"), 2000);

    let tmp = TempDir::new().unwrap();
    let mut cfg = DataRegionConfig::new(tmp.path(), "root.ttl", "1");
    cfg.wal_mode = WALMode::Disable;
    let mut region = DataRegion::open(cfg.clone()).unwrap();

    // Old file: t=1000, 2000
    region.write(&row_node("root.ttl.d1", 1000, 10, 1)).unwrap();
    region.write(&row_node("root.ttl.d1", 2000, 20, 2)).unwrap();
    region.sync_flush().unwrap();

    // Newer file: t=6000, 8000
    region.write(&row_node("root.ttl.d1", 6000, 60, 3)).unwrap();
    region.write(&row_node("root.ttl.d1", 8000, 80, 4)).unwrap();
    region.sync_flush().unwrap();

    // Active MemTable: t=9000
    region.write(&row_node("root.ttl.d1", 9000, 90, 5)).unwrap();

    // At now=10000 with TTL=5000 -> lower_bound = 5000 (points < 5000 invisible!)
    let lower = TTLManager::ttl_lower_bound(10000, ttl_mgr.get_ttl_for_device("root.ttl.d1"));
    assert_eq!(lower, Some(5000));
    region.set_ttl_lower_bound(lower);

    let d1 = parse_tree_device_id("root.ttl.d1").unwrap();
    let pts = region.query_series(&d1, "s1", None).unwrap();
    assert_eq!(
        pts,
        vec![
            (6000, TsValue::Int32(60)),
            (8000, TsValue::Int32(80)),
            (9000, TsValue::Int32(90)),
        ]
    );

    // Purge completely expired files (max_end_time < 5000) -> old file [1000, 2000] deleted!
    let purged = purge_expired_tsfiles(&mut region, 5000).unwrap();
    assert_eq!(purged, 1);
    region.sync_flush().unwrap();

    // Reopen and verify only surviving files remain on disk
    let reopened = DataRegion::open(cfg).unwrap();
    assert_eq!(reopened.tsfile_manager().all_sequence_files().len(), 2);
}

#[test]
fn snapshot_take_and_load_preserves_layout_and_data() {
    let src_dir = TempDir::new().unwrap();
    let snap_dir = TempDir::new().unwrap();
    let dst_dir = TempDir::new().unwrap();

    let mut cfg = DataRegionConfig::new(src_dir.path(), "root.snap", "1");
    cfg.wal_mode = WALMode::Sync;
    let mut region = DataRegion::open(cfg).unwrap();

    region
        .write(&row_node("root.snap.d1", 1000, 10, 1))
        .unwrap();
    region
        .write(&row_node("root.snap.d1", 2000, 20, 2))
        .unwrap();
    region.sync_flush().unwrap();

    // Write unseq + mods2 + unflushed memtable entry
    region
        .write(&row_node("root.snap.d1", 1500, 15, 3))
        .unwrap();
    let del = WritePlanNode::DeleteData(DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec!["root.snap.d1.s1".to_string()],
        start_time: 1000,
        end_time: 1200,
        search_index: 4,
    });
    region.write(&del).unwrap();

    let expected = dump_database_storage(src_dir.path(), "root.snap").unwrap();

    // Take snapshot -> verifies IoTDB 2.0.12 snapshot layout (sequence/unsequence/<db>/<rid>/<part>/ + snapshot.log)
    let summary = SnapshotTaker::take_snapshot(&mut region, snap_dir.path()).unwrap();
    assert!(summary.files_copied >= 4); // tsfile + resource (+ mods2)
    assert!(snap_dir.path().join(SNAPSHOT_LOG_FILENAME).exists());
    assert!(snap_dir.path().join("sequence/root.snap/1/0").exists());
    assert!(snap_dir.path().join("unsequence/root.snap/1/0").exists());

    // Load snapshot into a brand-new datanode directory and verify 100% identical storage-dump!
    let restored_files = SnapshotLoader::load_snapshot(snap_dir.path(), dst_dir.path()).unwrap();
    assert_eq!(restored_files, summary.files_copied);
    let actual = dump_database_storage(dst_dir.path(), "root.snap").unwrap();
    assert_eq!(actual, expected);
}
