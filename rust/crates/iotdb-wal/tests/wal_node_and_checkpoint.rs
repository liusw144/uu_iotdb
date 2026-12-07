use std::path::PathBuf;

use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_wal::{
    parse_wal_filename, recover_checkpoints, recover_wal_dir, CheckpointManager, MemTableInfo,
    WALManager, WALMode, WALNode, WALNodeConfig,
};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::{CompressionType, TSDataType, TSEncoding};

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("iotdb_wal_t24_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn make_row(device: &str, time: i64, val: i32, search_index: i64) -> WritePlanNode {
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
        search_index,
    })
}

fn count_wal_files(dir: &PathBuf) -> usize {
    std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| {
            e.file_name()
                .to_str()
                .and_then(parse_wal_filename)
                .is_some()
        })
        .count()
}

#[test]
fn wal_node_rolling_checkpoint_and_expired_cleanup() {
    let dir = temp_dir("rolling_cleanup");
    let mut cfg = WALNodeConfig::new(&dir);
    cfg.wal_mode = WALMode::Sync;
    cfg.wal_file_size_threshold_in_byte = 180; // force frequent rolling

    let node = WALNode::open(cfg).unwrap();
    node.on_memtable_created(1, "seq/1-0-0.tsfile".to_string())
        .unwrap();
    for i in 0..5 {
        node.log(1, &make_row("root.sg.d1", 1000 + i, i as i32, i + 1))
            .unwrap();
    }

    // Create MemTable 2 after several rolls have happened.
    node.on_memtable_created(2, "seq/2-0-0.tsfile".to_string())
        .unwrap();
    for i in 0..4 {
        node.log(2, &make_row("root.sg.d2", 2000 + i, 100 + i as i32, 10 + i))
            .unwrap();
    }

    let wal_count_before = count_wal_files(&dir);
    assert!(
        wal_count_before >= 3,
        "expected multiple rolled WAL files, got {wal_count_before}"
    );

    // Flush MemTable 1 -> old WAL files belonging only to MemTable 1 should be deleted.
    node.on_memtable_flushed(1).unwrap();
    let deleted = node.delete_outdated_files().unwrap();
    assert!(deleted >= 1, "expected at least 1 outdated WAL deleted");
    assert!(count_wal_files(&dir) < wal_count_before);

    node.close().unwrap();

    // Recover from disk: only MemTable 2 is unflushed and its 4 entries must be replayed.
    let recovered = recover_wal_dir(&dir).unwrap();
    assert_eq!(recovered.active_memtables.len(), 1);
    assert!(recovered.active_memtables.contains_key(&2));
    assert_eq!(recovered.entries.len(), 4);
    for (mid, _) in &recovered.entries {
        assert_eq!(*mid, 2);
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wal_node_crash_simulation_unsealed_and_truncated_tail() {
    let dir = temp_dir("crash_sim");
    let mut cfg = WALNodeConfig::new(&dir);
    cfg.wal_mode = WALMode::Sync;
    cfg.wal_file_size_threshold_in_byte = 1024 * 1024;

    {
        let node = WALNode::open(cfg).unwrap();
        node.on_memtable_created(7, "seq/7-0-0.tsfile".to_string())
            .unwrap();
        for i in 0..10 {
            node.log(7, &make_row("root.crash.d1", i * 10, i as i32, i + 1))
                .unwrap();
        }
        // Simulate sudden process kill: drop `node` WITHOUT calling `close()`!
    }

    // Append partial/corrupted bytes to the unsealed active .wal file to simulate mid-write crash.
    let wal_file = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .and_then(parse_wal_filename)
                .is_some()
        })
        .expect("active wal file exists");
    {
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&wal_file)
            .unwrap();
        // Partial uncompressed segment header claiming 500 bytes, but only 7 bytes present.
        f.write_all(&[0u8, 0, 0, 1, 0xF4, 1, 2, 3, 4, 5, 6, 7])
            .unwrap();
    }

    let recovered = recover_wal_dir(&dir).unwrap();
    assert_eq!(recovered.active_memtables.len(), 1);
    assert!(recovered.active_memtables.contains_key(&7));
    assert_eq!(recovered.entries.len(), 10);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn wal_mode_disable_and_async_manager() {
    let dir = temp_dir("mode_async");
    let mgr_disabled = WALManager::new(
        dir.join("disabled"),
        WALMode::Disable,
        1024,
        4096,
        CompressionType::Uncompressed,
    );
    let n_dis = mgr_disabled.apply_for_wal_node("r0").unwrap();
    n_dis.log(1, &make_row("root.d", 1, 1, 1)).unwrap();
    n_dis.close().unwrap();
    assert_eq!(count_wal_files(&dir.join("disabled").join("r0")), 0);

    let mgr_async = WALManager::new(
        dir.join("async"),
        WALMode::Async,
        64 * 1024, // large buffer -> buffered until flush
        64 * 1024,
        CompressionType::Lz4,
    );
    let n_async = mgr_async.apply_for_wal_node("r1").unwrap();
    n_async
        .on_memtable_created(10, "seq/10.tsfile".to_string())
        .unwrap();
    let r1 = make_row("root.a.d1", 100, 1, 1);
    let r2 = make_row("root.a.d1", 200, 2, 2);
    n_async.log_batch(&[(10, &r1), (10, &r2)]).unwrap();
    // Not yet flushed to disk because buffer threshold wasn't reached
    assert_eq!(count_wal_files(&dir.join("async").join("r1")), 0);
    n_async.flush(true).unwrap();
    assert_eq!(count_wal_files(&dir.join("async").join("r1")), 1);
    mgr_async.close_all().unwrap();

    let rec = recover_wal_dir(&dir.join("async").join("r1")).unwrap();
    assert_eq!(rec.entries.len(), 2);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn checkpoint_manager_rolling_compaction_and_recovery() {
    let dir = temp_dir("cp_rolling");
    {
        let mut mgr = CheckpointManager::open(&dir, 4096, false).unwrap();
        for id in 1..=80i64 {
            mgr.make_create_memtable_cp(MemTableInfo {
                memtable_id: id,
                tsfile_path: format!("data/sequence/root.db/1/0/{id}-0-0.tsfile"),
                first_file_version_id: id as u64,
            })
            .unwrap();
            if id <= 75 {
                mgr.make_flush_memtable_cp(id).unwrap();
            }
        }
        assert_eq!(mgr.active_memtables().len(), 5);
        assert_eq!(mgr.first_valid_wal_version_id(), Some(76));
    }

    let (_max_ver, max_mid, active) = recover_checkpoints(&dir).unwrap();
    assert_eq!(max_mid, 80);
    assert_eq!(active.len(), 5);
    for id in 76..=80i64 {
        assert!(active.contains_key(&id));
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "java-compat")]
#[test]
fn wal_node_files_readable_by_java_wal_dump() {
    use iotdb_wal::{dump_wal_to_json, read_wal_file};
    use std::process::Command;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let jar = repo_root.join("rust/compat/java-harness/target/java-harness.jar");
    assert!(jar.exists(), "java-harness.jar not found");

    for (tag, comp) in [
        ("uncomp", CompressionType::Uncompressed),
        ("lz4", CompressionType::Lz4),
    ] {
        let dir = temp_dir(&format!("java_node_{tag}"));
        let mut cfg = WALNodeConfig::new(&dir);
        cfg.wal_mode = WALMode::Sync;
        cfg.wal_file_size_threshold_in_byte = 200; // trigger roll -> sealed + active files
        cfg.compression = comp;

        let node = WALNode::open(cfg).unwrap();
        for i in 0..6 {
            node.log(1, &make_row("root.java.d1", 1000 + i, i as i32, i + 1))
                .unwrap();
        }
        node.close().unwrap();

        let wal_files: Vec<PathBuf> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .and_then(parse_wal_filename)
                    .is_some()
            })
            .collect();
        assert!(!wal_files.is_empty());

        for wf in wal_files {
            let rust_json = dump_wal_to_json(&read_wal_file(&wf).unwrap());
            let java_out = dir.join(format!(
                "{}.java.json",
                wf.file_name().unwrap().to_str().unwrap()
            ));
            let output = Command::new("java")
                .args([
                    "-jar",
                    jar.to_str().unwrap(),
                    "wal-dump",
                    "--in",
                    wf.to_str().unwrap(),
                    "--out",
                    java_out.to_str().unwrap(),
                ])
                .output()
                .expect("run java-harness wal-dump");
            assert!(
                output.status.success(),
                "java wal-dump failed on {}: {}",
                wf.display(),
                String::from_utf8_lossy(&output.stderr)
            );
            let java_json: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(&java_out).unwrap()).unwrap();
            assert_eq!(rust_json, java_json, "mismatch on {}", wf.display());
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
