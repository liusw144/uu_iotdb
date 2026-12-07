use std::path::PathBuf;

use iotdb_storage::{
    dump_mods_to_json, parse_tree_device_id, read_legacy_v1_mods_str, read_mods2_bytes,
    DeletionPredicate, ModEntry, TagPredicate, TimeRange,
};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};

#[test]
fn golden_java_server_mods2_byte_exact_and_json_match() {
    let golden_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../compat/golden/mods");
    for stem in ["server_mods_1", "server_mods_2"] {
        let mods_path = golden_dir.join(format!("{stem}.tsfile.mods2"));
        let exp_path = golden_dir.join(format!("{stem}.expected.json"));
        let raw_bytes = std::fs::read(&mods_path).expect("read golden mods2");
        let entries = read_mods2_bytes(&raw_bytes).expect("decode golden mods2");
        assert!(!entries.is_empty(), "{stem} should have entries");

        let actual_json = dump_mods_to_json(&entries);
        let expected_json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&exp_path).unwrap()).unwrap();
        assert_eq!(actual_json, expected_json, "JSON mismatch for {stem}");

        // Re-serialize and verify byte-for-byte identity with Java IoTDB 2.0.12!
        let mut re_encoded = Vec::new();
        for e in &entries {
            e.serialize(&mut re_encoded).unwrap();
        }
        assert_eq!(
            re_encoded, raw_bytes,
            "byte-for-byte re-serialization mismatch for {stem}"
        );
    }
}

#[test]
fn table_and_tree_mod_entries_roundtrip_matching_and_v1_legacy() {
    let dev_us_s1 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("sensors".to_string()),
            Some("us".to_string()),
            Some("s1".to_string()),
        ])
        .unwrap(),
    );
    let dev_eu_s2 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("sensors".to_string()),
            Some("eu".to_string()),
            Some("s2".to_string()),
        ])
        .unwrap(),
    );

    let entries = vec![
        ModEntry::TreeDeletion {
            path_pattern: "root.sg.d1.*".to_string(),
            time_range: TimeRange::new(100, 500),
        },
        ModEntry::TableDeletion {
            predicate: DeletionPredicate {
                table_name: "sensors".to_string(),
                tag_predicate: TagPredicate::And(vec![
                    TagPredicate::SegmentExactMatch {
                        pattern: Some("us".to_string()),
                        segment_index: 1,
                    },
                    TagPredicate::SegmentNotNull { segment_index: 2 },
                ]),
                measurement_names: vec!["temp".to_string()],
            },
            time_range: TimeRange::new(1000, 2000),
        },
        ModEntry::TableDeletion {
            predicate: DeletionPredicate {
                table_name: "sensors".to_string(),
                tag_predicate: TagPredicate::DeviceIn(vec![dev_us_s1.clone(), dev_eu_s2.clone()]),
                measurement_names: vec![],
            },
            time_range: TimeRange::new(0, 50),
        },
    ];

    let mut bytes = Vec::new();
    for e in &entries {
        e.serialize(&mut bytes).unwrap();
    }
    let decoded = read_mods2_bytes(&bytes).unwrap();
    assert_eq!(decoded, entries);

    // Matching semantics
    let tree_dev = parse_tree_device_id("root.sg.d1").unwrap();
    assert!(decoded[0].affects_series(&tree_dev, "s1"));
    assert!(decoded[1].affects_series(&dev_us_s1, "temp"));
    assert!(!decoded[1].affects_series(&dev_us_s1, "hum"));
    assert!(!decoded[1].affects_series(&dev_eu_s2, "temp"));
    assert!(decoded[2].affects_series(&dev_eu_s2, "anything"));

    // Legacy v1 .mods parsing
    let v1_text = "DELETION,root.sg.d1.s1,0,100,500\nDELETION,root.sg.d2.*,12,999\n";
    let v1_entries = read_legacy_v1_mods_str(v1_text).unwrap();
    assert_eq!(v1_entries.len(), 2);
    assert_eq!(v1_entries[0].time_range(), TimeRange::new(100, 500));
    assert_eq!(v1_entries[1].time_range(), TimeRange::new(i64::MIN, 999));
}

#[cfg(feature = "java-compat")]
#[test]
fn rust_written_mods2_readable_by_java_mods_dump() {
    use iotdb_storage::ModificationFile;
    use std::process::Command;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let jar = repo_root.join("rust/compat/java-harness/target/java-harness.jar");
    assert!(jar.exists(), "java-harness.jar not found");

    let tmp = std::env::temp_dir().join("iotdb_rust_mods2_compat_test");
    std::fs::create_dir_all(&tmp).unwrap();
    let mods_path = tmp.join("1700000000000-1-0-0.tsfile.mods2");
    let _ = std::fs::remove_file(&mods_path);

    let dev_us = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("sensors".to_string()),
            Some("us".to_string()),
            Some("s1".to_string()),
        ])
        .unwrap(),
    );

    let entries = vec![
        ModEntry::TreeDeletion {
            path_pattern: "root.sg.d1.s1".to_string(),
            time_range: TimeRange::new(100, 500),
        },
        ModEntry::TableDeletion {
            predicate: DeletionPredicate {
                table_name: "sensors".to_string(),
                tag_predicate: TagPredicate::Nop,
                measurement_names: vec![],
            },
            time_range: TimeRange::new(10, 20),
        },
        ModEntry::TableDeletion {
            predicate: DeletionPredicate {
                table_name: "sensors".to_string(),
                tag_predicate: TagPredicate::FullExactMatch(dev_us),
                measurement_names: vec!["temp".to_string()],
            },
            time_range: TimeRange::new(1000, 2000),
        },
        ModEntry::TableDeletion {
            predicate: DeletionPredicate {
                table_name: "sensors".to_string(),
                tag_predicate: TagPredicate::SegmentExactMatch {
                    pattern: Some("us".to_string()),
                    segment_index: 1,
                },
                measurement_names: vec!["hum".to_string()],
            },
            time_range: TimeRange::new(3000, 4000),
        },
        ModEntry::TableDeletion {
            predicate: DeletionPredicate {
                table_name: "sensors".to_string(),
                tag_predicate: TagPredicate::SegmentNotNull { segment_index: 2 },
                measurement_names: vec![],
            },
            time_range: TimeRange::new(5000, 6000),
        },
    ];

    let mf = ModificationFile::new(&mods_path);
    mf.append_entries(&entries).unwrap();

    let java_out = tmp.join("java_mods.json");
    let output = Command::new("java")
        .env("IOTDB_HOME", &tmp)
        .args([
            "-jar",
            jar.to_str().unwrap(),
            "mods-dump",
            "--in",
            mods_path.to_str().unwrap(),
            "--out",
            java_out.to_str().unwrap(),
        ])
        .output()
        .expect("invoke java-harness mods-dump");
    assert!(
        output.status.success(),
        "java-harness mods-dump failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let java_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&java_out).unwrap()).unwrap();
    let rust_json = dump_mods_to_json(&mf.read_all().unwrap());
    assert_eq!(rust_json, java_json);

    let _ = std::fs::remove_dir_all(&tmp);
}
