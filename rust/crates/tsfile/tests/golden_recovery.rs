// Tests for T1.17 self_check and RestorableTsFileIOWriter across multiple truncation positions.

use std::path::PathBuf;

use tsfile::reader::TsFileSequenceReader;
use tsfile::recovery::{
    is_complete_tsfile, self_check_bytes, RestorableTsFileIOWriter, TsFileCheckStatus,
};

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

#[test]
fn self_check_and_recovery_at_multiple_truncation_offsets() {
    // multi_device_mixed.tsfile has 4 devices (2 non-aligned + 2 aligned) -> 4 ChunkGroups!
    let full_bytes = std::fs::read(golden_tsfile_dir().join("multi_device_mixed.tsfile")).unwrap();
    let full_reader = TsFileSequenceReader::from_bytes(full_bytes.clone()).unwrap();
    let full_json = full_reader.dump_to_canonical_json().unwrap();
    let meta_offset = full_reader.file_metadata().meta_offset as usize;

    // 1. Complete file
    assert!(is_complete_tsfile(&full_bytes));
    let c0 = self_check_bytes(&full_bytes, true);
    assert_eq!(c0.status, TsFileCheckStatus::COMPLETE_FILE);
    let rw0 = RestorableTsFileIOWriter::from_bytes(None, full_bytes.clone()).unwrap();
    assert!(!rw0.can_write());

    // 2. Too short / invalid magic
    assert_eq!(
        self_check_bytes(&full_bytes[..3], true).status,
        TsFileCheckStatus::INCOMPATIBLE_FILE
    );
    assert_eq!(
        self_check_bytes(b"NOT_TSF", true).status,
        TsFileCheckStatus::INCOMPATIBLE_FILE
    );

    // 3. Header only (7 bytes)
    let c_hdr = self_check_bytes(&full_bytes[..7], true);
    assert_eq!(c_hdr.status, 7);
    assert!(c_hdr.chunk_group_metadata_list.is_empty());

    // 4. Truncated inside metadata (after SEPARATOR, before tail magic):
    // ALL 4 devices must be preserved!
    let trunc_meta = meta_offset + 10;
    let mut rw_meta =
        RestorableTsFileIOWriter::from_bytes(None, full_bytes[..trunc_meta].to_vec()).unwrap();
    assert!(rw_meta.can_write());
    assert_eq!(rw_meta.truncated_size(), meta_offset as i64);
    let recovered_meta = rw_meta.end_file().unwrap();
    let rec_reader = TsFileSequenceReader::from_bytes(recovered_meta).unwrap();
    assert_eq!(rec_reader.dump_to_canonical_json().unwrap(), full_json);

    // 5. Truncated in the middle of the data section: recovers complete ChunkGroups before cut
    // without panicking, and produces a valid readable TsFile.
    for cut in [
        15,
        meta_offset / 3,
        meta_offset / 2,
        (meta_offset * 3) / 4,
        meta_offset - 5,
    ] {
        let mut rw =
            RestorableTsFileIOWriter::from_bytes(None, full_bytes[..cut].to_vec()).unwrap();
        assert!(rw.can_write());
        assert!(rw.truncated_size() >= 7 && (rw.truncated_size() as usize) <= cut);
        let sealed = rw.end_file().unwrap();
        let rr = TsFileSequenceReader::from_bytes(sealed).unwrap();
        let dumped = rr.dump_to_canonical_json().unwrap();
        assert!(dumped["devices"].as_array().unwrap().len() <= 4);
    }
}

#[cfg(feature = "java-compat")]
#[test]
fn recovery_truncated_size_and_retained_data_match_java_at_multiple_offsets() {
    use serde_json::Value;
    use std::process::Command;

    let harness_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("java-harness")
        .join("target");
    let jar = std::fs::read_dir(&harness_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .find(|p| {
            p.extension().is_some_and(|e| e == "jar")
                && !p
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("original-"))
        })
        .expect("java-harness jar not found");

    let full_bytes = std::fs::read(golden_tsfile_dir().join("multi_device_mixed.tsfile")).unwrap();
    let meta_offset = TsFileSequenceReader::from_bytes(full_bytes.clone())
        .unwrap()
        .file_metadata()
        .meta_offset as usize;

    let cuts = [
        7usize,
        20,
        meta_offset / 3,
        meta_offset / 2,
        (meta_offset * 3) / 4,
        meta_offset + 12,
        full_bytes.len(),
    ];

    for (idx, &cut) in cuts.iter().enumerate() {
        let slice = &full_bytes[..cut];
        let tmp_in = std::env::temp_dir().join(format!("rec_in_{idx}.tsfile"));
        let tmp_java_out = std::env::temp_dir().join(format!("rec_java_{idx}.tsfile"));
        let tmp_status = std::env::temp_dir().join(format!("rec_status_{idx}.json"));
        std::fs::write(&tmp_in, slice).unwrap();

        let status = Command::new("java")
            .arg("-jar")
            .arg(&jar)
            .arg("recover-tsfile")
            .arg("--in")
            .arg(&tmp_in)
            .arg("--out")
            .arg(&tmp_java_out)
            .arg("--status-out")
            .arg(&tmp_status)
            .status()
            .unwrap();
        assert!(status.success(), "java recover-tsfile failed at cut {cut}");

        let java_status: Value =
            serde_json::from_str(&std::fs::read_to_string(&tmp_status).unwrap()).unwrap();
        let java_recovered_bytes = std::fs::read(&tmp_java_out).unwrap();
        let _ = std::fs::remove_file(&tmp_in);
        let _ = std::fs::remove_file(&tmp_java_out);
        let _ = std::fs::remove_file(&tmp_status);

        let mut rust_rw = RestorableTsFileIOWriter::from_bytes(None, slice.to_vec()).unwrap();
        assert_eq!(
            rust_rw.can_write(),
            java_status["can_write"].as_bool().unwrap(),
            "can_write mismatch at cut {cut}"
        );
        assert_eq!(
            rust_rw.truncated_size(),
            java_status["truncated_size"].as_i64().unwrap(),
            "truncated_size mismatch at cut {cut}"
        );
        let rust_recovered_bytes = rust_rw.end_file().unwrap();

        let rust_json = TsFileSequenceReader::from_bytes(rust_recovered_bytes)
            .unwrap()
            .dump_to_canonical_json()
            .unwrap();
        let java_json = TsFileSequenceReader::from_bytes(java_recovered_bytes)
            .unwrap()
            .dump_to_canonical_json()
            .unwrap();
        assert_eq!(
            rust_json, java_json,
            "recovered data mismatch between Rust and Java at cut {cut}"
        );
    }
}
