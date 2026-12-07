use std::path::PathBuf;

use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, InsertTabletNode, WritePlanNode};
use iotdb_storage::{parse_ratio_filename, CompressionRatio, TsFileProcessor, TsFileResource};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{TsFileSequenceReader, TsValue};
use tsfile::utils::Binary;
use tsfile::{CompressionType, TSDataType, TSEncoding};

fn schema(name: &str, dt: TSDataType, enc: TSEncoding) -> MeasurementSchema {
    MeasurementSchema::new(name, dt, enc, CompressionType::Lz4, None)
}

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("iotdb_flush_t28_{}_{}", name, std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn compression_ratio_filename_and_persistence() {
    assert_eq!(
        parse_ratio_filename("Compress-1024-256"),
        Some((1024, 256, None))
    );
    assert_eq!(
        parse_ratio_filename("Compress-4096-1024.3"),
        Some((4096, 1024, Some("3".to_string())))
    );
    assert_eq!(
        parse_ratio_filename("Ratio-500-100"),
        Some((500, 100, None))
    );
    assert_eq!(parse_ratio_filename("bad-file"), None);

    let dir = temp_dir("cr");
    {
        let cr = CompressionRatio::open(&dir).unwrap();
        cr.update_ratio(4000, 1000, "1").unwrap();
        cr.update_ratio(2000, 500, "1").unwrap();
        assert!((cr.get_ratio() - 4.0).abs() < 1e-6);
        assert!((cr.get_region_ratio("1") - 4.0).abs() < 1e-6);
    }
    // Verify marker files on disk match IoTDB 2.0.12 naming.
    assert!(dir.join("Compress-6000-1500").exists());
    assert!(dir.join("Compress-6000-1500.1").exists());

    // Restore from disk
    let restored = CompressionRatio::open(&dir).unwrap();
    assert!((restored.get_ratio() - 4.0).abs() < 1e-6);
    assert!((restored.get_region_ratio("1") - 4.0).abs() < 1e-6);

    let _ = std::fs::remove_dir_all(&dir);
}

fn populate_sample_processor(proc: &mut TsFileProcessor) {
    // MemTable 1: non-aligned device d1 + aligned device d2
    let r1 = WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.flush.d1".to_string(),
        is_aligned: false,
        time: 2000,
        schemas: vec![
            schema("s1", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("s2", TSDataType::Double, TSEncoding::Gorilla),
        ],
        values: vec![Some(TsValue::Int32(20)), Some(TsValue::Double(2.5))],
        search_index: 1,
    });
    let r2 = WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.flush.d1".to_string(),
        is_aligned: false,
        time: 1000,
        schemas: vec![
            schema("s1", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("s2", TSDataType::Double, TSEncoding::Gorilla),
        ],
        values: vec![Some(TsValue::Int32(10)), Some(TsValue::Double(1.5))],
        search_index: 2,
    });
    let r_aligned = WritePlanNode::InsertTablet(InsertTabletNode {
        plan_node_id: String::new(),
        device_path: "root.flush.d2".to_string(),
        is_aligned: true,
        schemas: vec![
            schema("m1", TSDataType::Boolean, TSEncoding::Rle),
            schema("m2", TSDataType::Text, TSEncoding::Plain),
        ],
        times: vec![1500, 2500, 1500],
        columns: vec![
            vec![Some(TsValue::Boolean(true)), None, None],
            vec![
                None,
                Some(TsValue::Text(Binary::from("row2"))),
                Some(TsValue::Text(Binary::from("merged"))),
            ],
        ],
        search_index: 3,
    });
    proc.apply_write_plan_node(&r1).unwrap();
    proc.apply_write_plan_node(&r2).unwrap();
    proc.apply_write_plan_node(&r_aligned).unwrap();
    let stats1 = proc.flush_active_memtable().unwrap();
    assert!(stats1.points_flushed > 0);

    // MemTable 2: more data + an in-MemTable deletion
    let r3 = WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.flush.d1".to_string(),
        is_aligned: false,
        time: 3000,
        schemas: vec![schema("s1", TSDataType::Int32, TSEncoding::Ts2Diff)],
        values: vec![Some(TsValue::Int32(30))],
        search_index: 4,
    });
    let r4 = WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.flush.d1".to_string(),
        is_aligned: false,
        time: 4000,
        schemas: vec![schema("s1", TSDataType::Int32, TSEncoding::Ts2Diff)],
        values: vec![Some(TsValue::Int32(40))],
        search_index: 5,
    });
    let del = WritePlanNode::DeleteData(DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec!["root.flush.d1.s1".to_string()],
        start_time: 3500,
        end_time: 4500,
        search_index: 6,
    });
    proc.apply_write_plan_node(&r3).unwrap();
    proc.apply_write_plan_node(&r4).unwrap();
    proc.apply_write_plan_node(&del).unwrap();
}

#[test]
fn flush_memtable_to_tsfile_and_resource_roundtrip() {
    let dir = temp_dir("roundtrip");
    let cr = CompressionRatio::open(dir.join("compression_ratio")).unwrap();
    let tsfile_path = dir.join("1700000000000-1-0-0.tsfile");

    let mut proc = TsFileProcessor::new("root.flush", "1", &tsfile_path, true, 1).unwrap();
    populate_sample_processor(&mut proc);
    let res = proc.close(Some(&cr)).unwrap();

    assert!(tsfile_path.exists());
    assert!(res.resource_path().exists());
    assert_eq!(res.min_start_time(), 1000);
    assert_eq!(res.max_end_time(), 3000);

    // Reload resource from disk
    let reloaded = TsFileResource::deserialize_from_file(&res.resource_path(), true).unwrap();
    assert_eq!(reloaded.min_start_time(), 1000);
    assert_eq!(reloaded.max_end_time(), 3000);
    assert_eq!(reloaded.time_index.devices.len(), 2);

    // Read TsFile back with Rust TsFileSequenceReader
    let reader = TsFileSequenceReader::open(&tsfile_path).unwrap();
    let dumped = reader.dump_to_canonical_json().unwrap();
    assert_eq!(dumped["version"], 4);

    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "java-compat")]
#[test]
fn rust_flushed_tsfile_and_resource_verified_by_java_harness() {
    use std::process::Command;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let jar = repo_root.join("rust/compat/java-harness/target/java-harness.jar");
    assert!(jar.exists(), "java-harness.jar not found");

    let dir = temp_dir("java_verify");
    let tsfile_path = dir.join("1700000000000-1-0-0.tsfile");
    let mut proc = TsFileProcessor::new("root.flush", "1", &tsfile_path, true, 1).unwrap();
    populate_sample_processor(&mut proc);
    let res = proc.close(None).unwrap();

    // 1. Verify TsFile via Java dump-tsfile
    let java_tsfile_json = dir.join("java_tsfile.json");
    let out1 = Command::new("java")
        .env("IOTDB_HOME", &dir)
        .args([
            "-jar",
            jar.to_str().unwrap(),
            "dump-tsfile",
            "--in",
            tsfile_path.to_str().unwrap(),
            "--out",
            java_tsfile_json.to_str().unwrap(),
        ])
        .output()
        .expect("invoke java-harness dump-tsfile");
    assert!(
        out1.status.success(),
        "java dump-tsfile failed: {}",
        String::from_utf8_lossy(&out1.stderr)
    );
    let java_ts: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&java_tsfile_json).unwrap()).unwrap();
    let rust_ts = TsFileSequenceReader::open(&tsfile_path)
        .unwrap()
        .dump_to_canonical_json()
        .unwrap();
    assert_eq!(rust_ts, java_ts, "Rust vs Java dump-tsfile mismatch");

    // 2. Verify .resource via Java resource-dump
    let java_res_json = dir.join("java_res.json");
    let out2 = Command::new("java")
        .env("IOTDB_HOME", &dir)
        .args([
            "-jar",
            jar.to_str().unwrap(),
            "resource-dump",
            "--in",
            res.resource_path().to_str().unwrap(),
            "--out",
            java_res_json.to_str().unwrap(),
        ])
        .output()
        .expect("invoke java-harness resource-dump");
    assert!(
        out2.status.success(),
        "java resource-dump failed: {}",
        String::from_utf8_lossy(&out2.stderr)
    );
    let java_res: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&java_res_json).unwrap()).unwrap();
    let rust_res = res.dump_to_canonical_json();
    assert_eq!(rust_res, java_res, "Rust vs Java resource-dump mismatch");

    let _ = std::fs::remove_dir_all(&dir);
}
