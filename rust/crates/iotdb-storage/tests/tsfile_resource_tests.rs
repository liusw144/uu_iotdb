use std::collections::BTreeMap;
use std::path::PathBuf;

use iotdb_storage::{
    parse_tree_device_id, ProgressIndex, TsFileManager, TsFileName, TsFileResource,
};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};

#[test]
fn tsfile_name_parsing_and_formatting() {
    let parsed = TsFileName::parse("1796543241092-1-0-0.tsfile").unwrap();
    assert_eq!(parsed, TsFileName::new(1796543241092, 1, 0, 0));
    assert_eq!(parsed.to_tsfile_name(), "1796543241092-1-0-0.tsfile");
    assert_eq!(
        parsed.to_resource_name(),
        "1796543241092-1-0-0.tsfile.resource"
    );
    assert_eq!(
        TsFileName::parse("1796543241092-1-2-3.tsfile.resource"),
        Some(TsFileName::new(1796543241092, 1, 2, 3))
    );
    assert_eq!(
        TsFileName::parse("1796543241092-1-2-3.tsfile.mods2"),
        Some(TsFileName::new(1796543241092, 1, 2, 3))
    );
    assert_eq!(TsFileName::parse("invalid.tsfile"), None);
    assert_eq!(TsFileName::parse("1-2-3.tsfile"), None);
}

#[test]
fn golden_java_server_resources_match_expected_json_and_roundtrip() {
    let golden_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../compat/golden/resource");
    for stem in ["server_res_1", "server_res_2"] {
        let res_path = golden_dir.join(format!("{stem}.tsfile.resource"));
        let exp_path = golden_dir.join(format!("{stem}.expected.json"));
        let res = TsFileResource::deserialize_from_file(&res_path, true)
            .unwrap_or_else(|e| panic!("failed to deserialize {stem}: {e}"));
        let actual = res.dump_to_canonical_json();
        let expected: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&exp_path).unwrap()).unwrap();
        assert_eq!(actual, expected, "JSON mismatch for {stem}");

        // Roundtrip serialize -> deserialize must preserve every field.
        let bytes = res.serialize_to_bytes().unwrap();
        let roundtripped = TsFileResource::deserialize_from_bytes(&res.tsfile_path, true, &bytes)
            .expect("roundtrip deserialize");
        assert_eq!(roundtripped, res);
    }
}

#[test]
fn resource_progress_index_and_tsfile_manager_ordering() {
    let mut r = TsFileResource::new("data/sequence/root.sg/1/0/1000-2-0-0.tsfile", true);
    let d1 = parse_tree_device_id("root.sg.d1").unwrap();
    let d2 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("sensors".to_string()),
            Some("us-east".to_string()),
            Some("s1".to_string()),
        ])
        .unwrap(),
    );
    r.update_time(&d1, 100);
    r.update_time(&d1, 500);
    r.update_time(&d2, 200);
    r.update_time(&d2, 800);
    r.max_plan_index = 42;
    r.min_plan_index = 10;

    let mut iot_map = BTreeMap::new();
    iot_map.insert(1, 999);
    let mut rec_map = BTreeMap::new();
    rec_map.insert(1, (2, 15));
    let mut hybrid = BTreeMap::new();
    hybrid.insert(2, ProgressIndex::IoT(iot_map));
    hybrid.insert(4, ProgressIndex::Recover(rec_map));
    r.max_progress_index = Some(ProgressIndex::Hybrid(hybrid));

    let bytes = r.serialize_to_bytes().unwrap();
    let decoded = TsFileResource::deserialize_from_bytes(&r.tsfile_path, true, &bytes).unwrap();
    assert_eq!(decoded, r);

    let fti = decoded.time_index.to_file_time_index();
    assert_eq!(fti.start_time, 100);
    assert_eq!(fti.end_time, 800);

    let mut mgr = TsFileManager::new();
    mgr.add(0, TsFileResource::new("2000-2-0-0.tsfile", true));
    mgr.add(0, TsFileResource::new("1000-1-0-0.tsfile", true));
    let seq = mgr.sequence_files(0);
    assert_eq!(seq.len(), 2);
    assert!(seq[0].tsfile_path.to_string_lossy().contains("1000-1-0-0"));
    assert!(seq[1].tsfile_path.to_string_lossy().contains("2000-2-0-0"));
}

#[cfg(feature = "java-compat")]
#[test]
fn rust_written_resource_readable_by_java_resource_dump() {
    use std::process::Command;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let jar = repo_root.join("rust/compat/java-harness/target/java-harness.jar");
    assert!(jar.exists(), "java-harness.jar not found");

    let tmp = std::env::temp_dir().join("iotdb_rust_resource_compat_test");
    std::fs::create_dir_all(&tmp).unwrap();

    let tsfile_path = tmp.join("1700000000000-1-0-0.tsfile");
    let mut res = TsFileResource::new(&tsfile_path, true);
    let d1 = parse_tree_device_id("root.rust.d1").unwrap();
    let d2 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("sensors".to_string()),
            Some("us".to_string()),
            Some("s1".to_string()),
        ])
        .unwrap(),
    );
    res.update_time(&d1, 1000);
    res.update_time(&d1, 2000);
    res.update_time(&d2, 500);
    res.update_time(&d2, 3500);
    res.max_progress_index = Some(ProgressIndex::Simple {
        reboot_times: 1,
        memtable_flush_order_id: 7,
    });
    res.serialize_to_file().unwrap();

    let res_path = res.resource_path();
    let java_out = tmp.join("java_res.json");
    let output = Command::new("java")
        .env("IOTDB_HOME", &tmp)
        .args([
            "-jar",
            jar.to_str().unwrap(),
            "resource-dump",
            "--in",
            res_path.to_str().unwrap(),
            "--out",
            java_out.to_str().unwrap(),
        ])
        .output()
        .expect("run java-harness resource-dump");
    assert!(
        output.status.success(),
        "java-harness resource-dump failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let java_json: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&java_out).unwrap()).unwrap();
    let rust_json = res.dump_to_canonical_json();
    assert_eq!(rust_json, java_json);

    let _ = std::fs::remove_dir_all(&tmp);
}
