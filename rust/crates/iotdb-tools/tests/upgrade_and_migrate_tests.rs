use std::fs;
use std::path::PathBuf;

use iotdb_tools::migrate::compare_dump_values;
use iotdb_tools::{backup_metadata_for_rollback, restore_metadata_from_backup, run_upgrade_check};
use serde_json::json;
use tempfile::TempDir;

#[test]
fn upgrade_check_detects_clean_and_blocking_data_dirs_and_rollback_restores_metadata() {
    let dir = TempDir::new().unwrap();
    let data_dir = dir.path().join("data");
    let seq_dir = data_dir
        .join("sequence")
        .join("root.sg")
        .join("0")
        .join("0");
    let sys_dir = data_dir.join("system").join("schema");
    fs::create_dir_all(&seq_dir).unwrap();
    fs::create_dir_all(&sys_dir).unwrap();

    // Copy a real Java-generated golden TsFile into the data dir.
    let golden = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/tsfile/nonaligned_basic.tsfile");
    fs::copy(&golden, seq_dir.join("100-0-0-0.tsfile")).unwrap();
    fs::write(sys_dir.join("mlog.bin"), b"MLOG\x01original").unwrap();

    // 1. Clean directory passes pre-flight upgrade check.
    let clean = run_upgrade_check(&data_dir).unwrap();
    assert!(clean.compatible);
    assert_eq!(clean.tsfile_count, 1);
    assert_eq!(clean.metadata_files, 1);
    assert!(clean.blocking_issues.is_empty());

    // 2. Backup metadata, mutate it, then verify one-click rollback restores exact bytes!
    let backup_dir = dir.path().join("backup");
    let manifest = backup_metadata_for_rollback(&data_dir, &backup_dir).unwrap();
    assert_eq!(manifest.files, vec!["system/schema/mlog.bin".to_string()]);
    fs::write(sys_dir.join("mlog.bin"), b"CORRUPTED").unwrap();
    let restored = restore_metadata_from_backup(&backup_dir, &data_dir).unwrap();
    assert_eq!(restored, 1);
    assert_eq!(
        fs::read(sys_dir.join("mlog.bin")).unwrap(),
        b"MLOG\x01original"
    );

    // 3. Inject unfinished compaction log + PBTree file -> MUST be flagged as blocking!
    fs::write(seq_dir.join("1.inner-compaction.log"), b"in-progress").unwrap();
    fs::write(sys_dir.join("pbtree_segment.bin"), b"pbtree").unwrap();
    let blocked = run_upgrade_check(&data_dir).unwrap();
    assert!(!blocked.compatible);
    assert_eq!(blocked.blocking_issues.len(), 2);

    // 4. Cluster migration verifier detects zero-diff match and mismatches.
    let dump_a = json!({"series": [{"path": "root.sg.d1.s1", "points": [[1, 10], [2, 20]]}]});
    let dump_b = json!({"series": [{"path": "root.sg.d1.s1", "points": [[1, 10], [2, 20]]}]});
    let dump_c = json!({"series": [{"path": "root.sg.d1.s1", "points": [[1, 10]]}]});

    let ok_rep = compare_dump_values("root.sg", &dump_a, &dump_b);
    assert!(ok_rep.matched);
    assert_eq!(ok_rep.source_point_count, 2);

    let bad_rep = compare_dump_values("root.sg", &dump_a, &dump_c);
    assert!(!bad_rep.matched);
    assert!(!bad_rep.diffs.is_empty());
}
