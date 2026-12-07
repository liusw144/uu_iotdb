use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_storage::{
    dump_database_storage, CompactionCrashPoint, CompactionLogEntries, CompactionSelector,
    DataRegion, DataRegionConfig, TsFileIdentifier,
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

fn setup_3_file_region() -> TempDir {
    let tmp = TempDir::new().unwrap();
    let mut cfg = DataRegionConfig::new(tmp.path(), "root.sched", "1");
    cfg.wal_mode = WALMode::Disable;
    let mut region = DataRegion::open(cfg).unwrap();

    // Seq 1
    region
        .write(&row_node("root.sched.d1", 1000, 10, 1))
        .unwrap();
    region.sync_flush().unwrap();
    // Seq 2
    region
        .write(&row_node("root.sched.d1", 2000, 20, 2))
        .unwrap();
    region.sync_flush().unwrap();
    // Unseq 1 (overwrites 1000 and adds 1500)
    region
        .write(&row_node("root.sched.d1", 1000, 11, 3))
        .unwrap();
    region
        .write(&row_node("root.sched.d1", 1500, 15, 4))
        .unwrap();
    region.sync_flush().unwrap();
    region.close().unwrap();
    tmp
}

#[test]
fn compaction_log_format_matches_iotdb_2_0_12() {
    let tmp = TempDir::new().unwrap();
    let log_path = tmp.path().join("1000-2-1-0.tsfile.inner-compaction.log");
    let entries = CompactionLogEntries {
        sources: vec![
            TsFileIdentifier {
                is_seq: true,
                database: "root.db".to_string(),
                region_id: "1".to_string(),
                time_partition_id: "0".to_string(),
                filename: "1000-1-0-0.tsfile".to_string(),
            },
            TsFileIdentifier {
                is_seq: true,
                database: "root.db".to_string(),
                region_id: "1".to_string(),
                time_partition_id: "0".to_string(),
                filename: "2000-2-0-0.tsfile".to_string(),
            },
        ],
        targets: vec![TsFileIdentifier {
            is_seq: true,
            database: "root.db".to_string(),
            region_id: "1".to_string(),
            time_partition_id: "0".to_string(),
            filename: "2000-2-1-0.tsfile".to_string(),
        }],
        empty_targets: vec![],
    };
    entries.write_to_file(&log_path).unwrap();
    let raw = std::fs::read_to_string(&log_path).unwrap();
    assert!(raw.contains("source sequence root.db 1 0 1000-1-0-0.tsfile"));
    assert!(raw.contains("target sequence root.db 1 0 2000-2-1-0.tsfile"));

    let parsed = CompactionLogEntries::read_from_file(&log_path).unwrap();
    assert_eq!(parsed, entries);
}

#[test]
fn compaction_crash_before_target_complete_rolls_back_and_preserves_data() {
    let tmp = setup_3_file_region();
    let expected = dump_database_storage(tmp.path(), "root.sched").unwrap();

    let mut cfg = DataRegionConfig::new(tmp.path(), "root.sched", "1");
    cfg.wal_mode = WALMode::Disable;
    let region = DataRegion::open(cfg.clone()).unwrap();
    let seq: Vec<_> = region
        .tsfile_manager()
        .all_sequence_files()
        .into_iter()
        .cloned()
        .collect();
    let unseq: Vec<_> = region
        .tsfile_manager()
        .all_unsequence_files()
        .into_iter()
        .cloned()
        .collect();

    let task = CompactionSelector::select_cross_space(&seq, &unseq).unwrap();
    assert!(task
        .execute_with_crash_point(Some(CompactionCrashPoint::BeforeTargetComplete))
        .is_err());
    assert!(task.log_path.exists());
    assert!(task.target_path.exists()); // partial corrupted target exists on disk

    // Restart DataRegion -> must rollback partial target and remove .compaction.log
    let recovered = DataRegion::open(cfg).unwrap();
    assert!(!task.log_path.exists());
    assert!(!task.target_path.exists());
    assert_eq!(recovered.tsfile_manager().all_sequence_files().len(), 2);
    assert_eq!(recovered.tsfile_manager().all_unsequence_files().len(), 1);

    let after = dump_database_storage(tmp.path(), "root.sched").unwrap();
    assert_eq!(expected, after);
}

#[test]
fn compaction_crash_after_partial_source_delete_rolls_forward_and_preserves_data() {
    let tmp = setup_3_file_region();
    let expected = dump_database_storage(tmp.path(), "root.sched").unwrap();

    let mut cfg = DataRegionConfig::new(tmp.path(), "root.sched", "1");
    cfg.wal_mode = WALMode::Disable;
    let region = DataRegion::open(cfg.clone()).unwrap();
    let seq: Vec<_> = region
        .tsfile_manager()
        .all_sequence_files()
        .into_iter()
        .cloned()
        .collect();
    let unseq: Vec<_> = region
        .tsfile_manager()
        .all_unsequence_files()
        .into_iter()
        .cloned()
        .collect();

    let task = CompactionSelector::select_cross_space(&seq, &unseq).unwrap();
    assert!(task
        .execute_with_crash_point(Some(CompactionCrashPoint::AfterPartialSourceDelete))
        .is_err());
    assert!(task.log_path.exists());
    assert!(task.target_path.exists());

    // Restart DataRegion -> must roll-forward (delete remaining sources, keep finalized target + non-overlapping seq2)
    let recovered = DataRegion::open(cfg).unwrap();
    assert!(!task.log_path.exists());
    assert!(task.target_path.exists());
    assert_eq!(recovered.tsfile_manager().all_sequence_files().len(), 2);
    assert_eq!(recovered.tsfile_manager().all_unsequence_files().len(), 0);

    let after = dump_database_storage(tmp.path(), "root.sched").unwrap();
    assert_eq!(expected, after);
}

#[test]
fn selector_inner_and_cross_space_compaction_end_to_end() {
    let tmp = setup_3_file_region();
    let expected = dump_database_storage(tmp.path(), "root.sched").unwrap();

    let mut cfg = DataRegionConfig::new(tmp.path(), "root.sched", "1");
    cfg.wal_mode = WALMode::Disable;
    let region = DataRegion::open(cfg.clone()).unwrap();
    let seq: Vec<_> = region
        .tsfile_manager()
        .all_sequence_files()
        .into_iter()
        .cloned()
        .collect();

    // Inner-space seq compaction: 2 seq -> 1 seq
    let inner = CompactionSelector::select_inner_space(&seq, true, 2, 10).unwrap();
    inner.execute().unwrap();
    assert!(!inner.log_path.exists());

    let region2 = DataRegion::open(cfg.clone()).unwrap();
    assert_eq!(region2.tsfile_manager().all_sequence_files().len(), 1);
    assert_eq!(region2.tsfile_manager().all_unsequence_files().len(), 1);

    // Cross-space compaction: 1 seq + 1 unseq -> 1 seq
    let seq2: Vec<_> = region2
        .tsfile_manager()
        .all_sequence_files()
        .into_iter()
        .cloned()
        .collect();
    let unseq2: Vec<_> = region2
        .tsfile_manager()
        .all_unsequence_files()
        .into_iter()
        .cloned()
        .collect();
    let cross = CompactionSelector::select_cross_space(&seq2, &unseq2).unwrap();
    cross.execute().unwrap();

    let region3 = DataRegion::open(cfg).unwrap();
    assert_eq!(region3.tsfile_manager().all_sequence_files().len(), 1);
    assert_eq!(region3.tsfile_manager().all_unsequence_files().len(), 0);
    assert_eq!(
        dump_database_storage(tmp.path(), "root.sched").unwrap(),
        expected
    );
}
