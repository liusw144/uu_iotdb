use std::fs;
use std::path::PathBuf;

use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, WritePlanNode};
use iotdb_storage::{
    dump_database_storage, CompactionPerformer, DataRegion, DataRegionConfig,
    FastCompactionPerformer, ReadChunkCompactionPerformer, ReadPointCompactionPerformer,
    TsFileName,
};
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

fn row_node(device: &str, time: i64, val: i32, aligned: bool, idx: i64) -> WritePlanNode {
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
        search_index: idx,
    })
}

fn build_multi_file_region(with_unseq: bool) -> TempDir {
    let tmp = TempDir::new().unwrap();
    let mut cfg = DataRegionConfig::new(tmp.path(), "root.cmp", "1");
    cfg.wal_mode = WALMode::Disable;
    let mut region = DataRegion::open(cfg).unwrap();

    // Seq file 1
    region
        .write(&row_node("root.cmp.d1", 1000, 10, false, 1))
        .unwrap();
    region
        .write(&row_node("root.cmp.d2", 1000, 100, true, 2))
        .unwrap();
    region.sync_flush().unwrap();

    // Seq file 2
    region
        .write(&row_node("root.cmp.d1", 2000, 20, false, 3))
        .unwrap();
    region
        .write(&row_node("root.cmp.d2", 2000, 200, true, 4))
        .unwrap();
    region.sync_flush().unwrap();

    if with_unseq {
        // Unseq file 1 (overwrites d1@1000 and adds d1@1500, d2@1500)
        region
            .write(&row_node("root.cmp.d1", 1000, 11, false, 5))
            .unwrap();
        region
            .write(&row_node("root.cmp.d1", 1500, 15, false, 6))
            .unwrap();
        region
            .write(&row_node("root.cmp.d2", 1500, 150, true, 7))
            .unwrap();
        region.sync_flush().unwrap();
    }

    // Delete d1.s1 in [1900, 2100] -> persists .mods2
    let del = WritePlanNode::DeleteData(DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec!["root.cmp.d1.s1".to_string()],
        start_time: 1900,
        end_time: 2100,
        search_index: 8,
    });
    region.write(&del).unwrap();
    region.close().unwrap();
    tmp
}

fn remove_source_files(files: &[iotdb_storage::TsFileResource]) {
    for r in files {
        let _ = fs::remove_file(&r.tsfile_path);
        let _ = fs::remove_file(r.resource_path());
        let mods = PathBuf::from(format!("{}.mods2", r.tsfile_path.to_string_lossy()));
        let _ = fs::remove_file(mods);
    }
}

#[test]
fn read_chunk_inner_seq_compaction_preserves_storage_dump() {
    let tmp = build_multi_file_region(false);
    let before = dump_database_storage(tmp.path(), "root.cmp").unwrap();

    let mut cfg = DataRegionConfig::new(tmp.path(), "root.cmp", "1");
    cfg.read_only = true;
    cfg.wal_mode = WALMode::Disable;
    let region = DataRegion::open(cfg).unwrap();
    let seq: Vec<_> = region
        .tsfile_manager()
        .all_sequence_files()
        .into_iter()
        .cloned()
        .collect();
    assert_eq!(seq.len(), 2);

    let target_dir = seq[0].tsfile_path.parent().unwrap();
    let target_path = target_dir.join(TsFileName::new(9000, 10, 1, 0).to_tsfile_name());
    let compacted = ReadChunkCompactionPerformer
        .perform(&seq, &[], &target_path, true)
        .unwrap();
    assert!(compacted.tsfile_path.exists());
    assert!(compacted.resource_path().exists());

    // Replace old files with compacted target and verify storage-dump is 100% identical.
    remove_source_files(&seq);
    let after = dump_database_storage(tmp.path(), "root.cmp").unwrap();
    assert_eq!(before, after);
}

#[test]
fn fast_and_read_point_cross_space_compaction_preserve_storage_dump() {
    for use_fast in [true, false] {
        let tmp = build_multi_file_region(true);
        let before = dump_database_storage(tmp.path(), "root.cmp").unwrap();

        let mut cfg = DataRegionConfig::new(tmp.path(), "root.cmp", "1");
        cfg.read_only = true;
        cfg.wal_mode = WALMode::Disable;
        let region = DataRegion::open(cfg).unwrap();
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
        assert_eq!(seq.len(), 2);
        assert_eq!(unseq.len(), 1);

        let target_dir = seq[0].tsfile_path.parent().unwrap();
        let target_path = target_dir.join(TsFileName::new(9500, 20, 0, 1).to_tsfile_name());
        if use_fast {
            FastCompactionPerformer
                .perform(&seq, &unseq, &target_path, true)
                .unwrap();
        } else {
            ReadPointCompactionPerformer
                .perform(&seq, &unseq, &target_path, true)
                .unwrap();
        }

        remove_source_files(&seq);
        remove_source_files(&unseq);
        let after = dump_database_storage(tmp.path(), "root.cmp").unwrap();
        assert_eq!(before, after, "mismatch for use_fast={use_fast}");
    }
}

#[cfg(feature = "java-compat")]
#[test]
fn compacted_tsfile_and_resource_verified_by_java_harness() {
    use std::process::Command;
    use tsfile::reader::TsFileSequenceReader;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let jar = repo_root.join("rust/compat/java-harness/target/java-harness.jar");
    assert!(jar.exists(), "java-harness.jar not found");

    let tmp = build_multi_file_region(true);
    let mut cfg = DataRegionConfig::new(tmp.path(), "root.cmp", "1");
    cfg.read_only = true;
    cfg.wal_mode = WALMode::Disable;
    let region = DataRegion::open(cfg).unwrap();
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

    let target_path = tmp.path().join("9999-99-0-1.tsfile");
    let compacted = FastCompactionPerformer
        .perform(&seq, &unseq, &target_path, true)
        .unwrap();

    // Verify TsFile with Java dump-tsfile
    let java_ts_out = tmp.path().join("java_compacted_tsfile.json");
    let out1 = Command::new("java")
        .env("IOTDB_HOME", tmp.path())
        .args([
            "-jar",
            jar.to_str().unwrap(),
            "dump-tsfile",
            "--in",
            compacted.tsfile_path.to_str().unwrap(),
            "--out",
            java_ts_out.to_str().unwrap(),
        ])
        .output()
        .expect("run java-harness dump-tsfile");
    assert!(
        out1.status.success(),
        "java dump-tsfile failed: {}",
        String::from_utf8_lossy(&out1.stderr)
    );
    let java_ts: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&java_ts_out).unwrap()).unwrap();
    let rust_ts = TsFileSequenceReader::open(&compacted.tsfile_path)
        .unwrap()
        .dump_to_canonical_json()
        .unwrap();
    assert_eq!(rust_ts, java_ts);

    // Verify .resource with Java resource-dump
    let java_res_out = tmp.path().join("java_compacted_res.json");
    let out2 = Command::new("java")
        .env("IOTDB_HOME", tmp.path())
        .args([
            "-jar",
            jar.to_str().unwrap(),
            "resource-dump",
            "--in",
            compacted.resource_path().to_str().unwrap(),
            "--out",
            java_res_out.to_str().unwrap(),
        ])
        .output()
        .expect("run java-harness resource-dump");
    assert!(
        out2.status.success(),
        "java resource-dump failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let java_res: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&java_res_out).unwrap()).unwrap();
    assert_eq!(compacted.dump_to_canonical_json(), java_res);
}
