use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, WritePlanNode};
use iotdb_storage::{dump_database_storage, parse_tree_device_id, DataRegion, DataRegionConfig};
use iotdb_wal::WALMode;
use tempfile::TempDir;
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;
use tsfile::{CompressionType, TSDataType, TSEncoding};

fn s_int(name: &str) -> MeasurementSchema {
    MeasurementSchema::new(
        name,
        TSDataType::Int32,
        TSEncoding::Ts2Diff,
        CompressionType::Lz4,
        None,
    )
}

fn s_str(name: &str) -> MeasurementSchema {
    MeasurementSchema::new(
        name,
        TSDataType::Text,
        TSEncoding::Plain,
        CompressionType::Lz4,
        None,
    )
}

fn row_node(device: &str, time: i64, val: i32, aligned: bool, search_index: i64) -> WritePlanNode {
    WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: device.to_string(),
        is_aligned: aligned,
        time,
        schemas: vec![s_int("s1"), s_str("s2")],
        values: vec![
            Some(TsValue::Int32(val)),
            Some(TsValue::Text(Binary::from(format!("v{val}").as_str()))),
        ],
        search_index,
    })
}

#[test]
fn data_region_write_flush_unseq_delete_and_wal_crash_recovery() {
    let tmp = TempDir::new().unwrap();
    let d1 = parse_tree_device_id("root.dr.d1").unwrap();

    // Session 1: write seq -> flush -> write unseq (t=1500 < 2000) -> flush -> write WAL-only -> delete -> crash (no close)
    {
        let cfg = DataRegionConfig::new(tmp.path(), "root.dr", "1");
        let mut region = DataRegion::open(cfg).unwrap();

        region
            .write(&row_node("root.dr.d1", 1000, 10, false, 1))
            .unwrap();
        region
            .write(&row_node("root.dr.d1", 2000, 20, false, 2))
            .unwrap();
        assert_eq!(region.sync_flush().unwrap(), 1);
        assert_eq!(region.tsfile_manager().all_sequence_files().len(), 1);

        // Out-of-order write (t=1500 < last_flush_time 2000) -> goes to unsequence!
        region
            .write(&row_node("root.dr.d1", 1500, 15, false, 3))
            .unwrap();
        // Overwrite t=2000 with 200 -> also unsequence!
        region
            .write(&row_node("root.dr.d1", 2000, 200, false, 4))
            .unwrap();
        assert_eq!(region.sync_flush().unwrap(), 1);
        assert_eq!(region.tsfile_manager().all_unsequence_files().len(), 1);

        // Unflushed write (survives only in WAL!)
        region
            .write(&row_node("root.dr.d1", 3000, 30, false, 5))
            .unwrap();

        // Delete [1000, 1200] on s1 -> persists to .mods2 on seq file
        let del = WritePlanNode::DeleteData(DeleteDataNode {
            plan_node_id: String::new(),
            paths: vec!["root.dr.d1.s1".to_string()],
            start_time: 1000,
            end_time: 1200,
            search_index: 6,
        });
        region.write(&del).unwrap();
        // Drop without calling close() -> simulates crash!
    }

    // Session 2: reopen and verify full recovery (seq + unseq + .mods2 + WAL replay!)
    let cfg2 = DataRegionConfig::new(tmp.path(), "root.dr", "1");
    let region2 = DataRegion::open(cfg2).unwrap();
    let s1 = region2.query_series(&d1, "s1", None).unwrap();
    assert_eq!(
        s1,
        vec![
            (1500, TsValue::Int32(15)),
            (2000, TsValue::Int32(200)),
            (3000, TsValue::Int32(30)),
        ]
    );
    let s2 = region2.query_series(&d1, "s2", None).unwrap();
    assert_eq!(s2.len(), 4); // s2 was NOT deleted at t=1000!
    region2.close().unwrap();

    // Verify storage-dump JSON
    let dumped = dump_database_storage(tmp.path(), "root.dr").unwrap();
    assert_eq!(dumped["database"], "root.dr");
    assert_eq!(dumped["devices"].as_array().unwrap().len(), 1);
    assert_eq!(dumped["devices"][0]["device"], "root.dr.d1");
}

#[test]
fn data_region_auto_flush_and_missing_resource_recovery() {
    let tmp = TempDir::new().unwrap();
    let d1 = parse_tree_device_id("root.af.d1").unwrap();

    let tsfile_path = {
        let mut cfg = DataRegionConfig::new(tmp.path(), "root.af", "1");
        cfg.wal_mode = WALMode::Disable;
        cfg.memtable_size_threshold = 64; // tiny threshold forces immediate auto-flush
        let mut region = DataRegion::open(cfg).unwrap();
        region
            .write(&row_node("root.af.d1", 100, 1, false, 1))
            .unwrap();
        assert_eq!(region.tsfile_manager().all_sequence_files().len(), 1);
        region.tsfile_manager().all_sequence_files()[0]
            .tsfile_path
            .clone()
    };

    // Delete the .resource file to simulate crash before resource persistence
    let res_path = std::path::PathBuf::from(format!("{}.resource", tsfile_path.to_string_lossy()));
    assert!(res_path.exists());
    std::fs::remove_file(&res_path).unwrap();
    assert!(!res_path.exists());

    // Reopen DataRegion -> must recover TsFile and rebuild .resource automatically!
    let mut cfg2 = DataRegionConfig::new(tmp.path(), "root.af", "1");
    cfg2.wal_mode = WALMode::Disable;
    let region2 = DataRegion::open(cfg2).unwrap();
    assert!(res_path.exists(), ".resource should be rebuilt on recovery");
    let pts = region2.query_series(&d1, "s1", None).unwrap();
    assert_eq!(pts, vec![(100, TsValue::Int32(1))]);
}
