// Golden tests verifying Rust aligned TsFile reading against Java TsFile 2.5.0 outputs.

use std::path::PathBuf;

use serde_json::Value;
use tsfile::reader::TsFileSequenceReader;

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

fn assert_tsfile_matches_golden(stem: &str) {
    let dir = golden_dir();
    let tsfile_path = dir.join(format!("{stem}.tsfile"));
    let json_path = dir.join(format!("{stem}.json"));

    let reader = TsFileSequenceReader::open(&tsfile_path)
        .unwrap_or_else(|e| panic!("failed to open {}: {e}", tsfile_path.display()));
    let actual = reader
        .dump_to_canonical_json()
        .unwrap_or_else(|e| panic!("failed to dump {}: {e}", tsfile_path.display()));
    let expected: Value = serde_json::from_str(
        &std::fs::read_to_string(&json_path)
            .unwrap_or_else(|e| panic!("failed to read {}: {e}", json_path.display())),
    )
    .expect("parse golden json");

    assert_eq!(
        actual, expected,
        "canonical JSON mismatch for {stem}.tsfile"
    );
}

#[test]
fn golden_aligned_with_nulls() {
    assert_tsfile_matches_golden("aligned_with_nulls");
}

#[test]
fn golden_all_data_types() {
    assert_tsfile_matches_golden("all_data_types");
}

#[test]
fn golden_multi_device_mixed_full() {
    assert_tsfile_matches_golden("multi_device_mixed");
}
