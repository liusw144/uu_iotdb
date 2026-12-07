// Ported from:
// - L2 logical golden verification for non-aligned TsFileSequenceReader / ChunkReader / PageReader

use std::path::PathBuf;

use serde_json::Value;
use tsfile::reader::TsFileSequenceReader;

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/tsfile")
        .canonicalize()
        .expect("golden/tsfile directory must exist")
}

#[test]
fn golden_nonaligned_tsfiles_match_java_dump_json() {
    let dir = golden_tsfile_dir();

    // 1. Pure non-aligned golden files must match Java dump-tsfile JSON 100%
    for stem in ["nonaligned_basic", "multi_page_large"] {
        let tsfile_path = dir.join(format!("{stem}.tsfile"));
        let json_path = dir.join(format!("{stem}.json"));
        let expected: Value = serde_json::from_slice(&std::fs::read(&json_path).unwrap()).unwrap();

        let reader = TsFileSequenceReader::open(&tsfile_path).unwrap();
        assert_eq!(reader.version_number(), 4);
        let actual = reader.dump_to_canonical_json().unwrap();
        assert_eq!(
            actual, expected,
            "Rust TsFile dump JSON != Java golden for {stem}"
        );
    }

    // 2. Mixed file: verify device alignment detection & exact match on non-aligned devices (dev1 & dev3)
    let mixed_path = dir.join("multi_device_mixed.tsfile");
    let mixed_expected: Value =
        serde_json::from_slice(&std::fs::read(dir.join("multi_device_mixed.json")).unwrap())
            .unwrap();
    let mixed_reader = TsFileSequenceReader::open(&mixed_path).unwrap();
    let mut devs = mixed_reader.all_devices_with_is_aligned().unwrap();
    devs.sort_by_key(|a| a.0.to_string());
    assert_eq!(devs.len(), 4);
    assert_eq!(
        devs.iter()
            .map(|(d, a)| (d.to_string(), *a))
            .collect::<Vec<_>>(),
        vec![
            ("root.factory.line1.dev1".to_string(), false),
            ("root.factory.line2.dev2".to_string(), true),
            ("root.factory.line3.dev3".to_string(), false),
            ("root.factory.line4.dev4".to_string(), true),
        ]
    );

    let mixed_actual = mixed_reader.dump_to_canonical_json().unwrap();
    let act_devs = mixed_actual["devices"].as_array().unwrap();
    let exp_devs = mixed_expected["devices"].as_array().unwrap();
    assert_eq!(act_devs[0], exp_devs[0], "dev1 non-aligned mismatch");
    assert_eq!(act_devs[2], exp_devs[2], "dev3 non-aligned mismatch");
}

#[test]
fn corrupted_or_truncated_tsfile_returns_error() {
    assert!(TsFileSequenceReader::from_bytes(vec![]).is_err());
    assert!(TsFileSequenceReader::from_bytes(b"NotATsFile00000000".to_vec()).is_err());
    assert!(
        TsFileSequenceReader::from_bytes(b"TsFile\x04\x00\x00\x00\x00BadEnd".to_vec()).is_err()
    );
}
