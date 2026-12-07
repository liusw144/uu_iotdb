use std::path::PathBuf;

use iotdb_plan_serde::{
    DeleteDataNode, InsertRowNode, InsertRowsNode, InsertTabletNode, RelationalInsertRowNode,
    RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use iotdb_wal::{
    dump_wal_to_json, format_checkpoint_filename, format_wal_filename, parse_checkpoint_filename,
    parse_wal_filename, read_wal_bytes, read_wal_file, WALEntry, WALFileStatus, WALFileVersion,
    WalFileWriter,
};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;
use tsfile::{CompressionType, TSDataType, TSEncoding};

fn schema(name: &str, dt: TSDataType, enc: TSEncoding) -> MeasurementSchema {
    MeasurementSchema::new(name, dt, enc, CompressionType::Lz4, None)
}

fn sample_nodes() -> Vec<(i64, WritePlanNode)> {
    let row = InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.sg.d1".to_string(),
        is_aligned: false,
        time: 1_700_000_000_000,
        schemas: vec![
            schema("s_bool", TSDataType::Boolean, TSEncoding::Rle),
            schema("s_int", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("s_long", TSDataType::Int64, TSEncoding::Ts2Diff),
            schema("s_float", TSDataType::Float, TSEncoding::Gorilla),
            schema("s_double", TSDataType::Double, TSEncoding::Gorilla),
            schema("s_text", TSDataType::Text, TSEncoding::Plain),
        ],
        values: vec![
            Some(TsValue::Boolean(true)),
            Some(TsValue::Int32(42)),
            None,
            Some(TsValue::Float(1.5)),
            Some(TsValue::Double(2.25)),
            Some(TsValue::Text(Binary::from("hello-wal"))),
        ],
        search_index: 10,
    };

    let tablet = InsertTabletNode {
        plan_node_id: String::new(),
        device_path: "root.sg.d2".to_string(),
        is_aligned: true,
        schemas: vec![
            schema("m1", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("m2", TSDataType::String, TSEncoding::Plain),
        ],
        times: vec![100, 200, 300],
        columns: vec![
            vec![Some(TsValue::Int32(1)), None, Some(TsValue::Int32(3))],
            vec![
                Some(TsValue::String(Binary::from("a"))),
                Some(TsValue::String(Binary::from("b"))),
                None,
            ],
        ],
        search_index: 11,
    };

    let rel_row = RelationalInsertRowNode {
        inner: InsertRowNode {
            plan_node_id: String::new(),
            device_path: "t_metrics".to_string(),
            is_aligned: true,
            time: 1_700_000_001_000,
            schemas: vec![
                schema("region", TSDataType::String, TSEncoding::Plain),
                schema("val", TSDataType::Double, TSEncoding::Gorilla),
            ],
            values: vec![
                Some(TsValue::String(Binary::from("us-east"))),
                Some(TsValue::Double(98.6)),
            ],
            search_index: 12,
        },
        column_categories: vec![TsTableColumnCategory::Tag, TsTableColumnCategory::Field],
    };

    let rel_tablet = RelationalInsertTabletNode {
        inner: InsertTabletNode {
            plan_node_id: String::new(),
            device_path: "t_metrics".to_string(),
            is_aligned: true,
            schemas: vec![
                schema("region", TSDataType::String, TSEncoding::Plain),
                schema("val", TSDataType::Int64, TSEncoding::Ts2Diff),
            ],
            times: vec![10, 20],
            columns: vec![
                vec![
                    Some(TsValue::String(Binary::from("eu"))),
                    Some(TsValue::String(Binary::from("eu"))),
                ],
                vec![Some(TsValue::Int64(1000)), None],
            ],
            search_index: 13,
        },
        column_categories: vec![TsTableColumnCategory::Tag, TsTableColumnCategory::Field],
    };

    let mut inner_row = row.clone();
    inner_row.search_index = 0;
    let rows = InsertRowsNode {
        plan_node_id: String::new(),
        rows: vec![inner_row],
        search_index: 14,
    };

    let del = DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec!["root.sg.d1.s_int".to_string()],
        start_time: 0,
        end_time: 1_700_000_000_500,
        search_index: 15,
    };

    vec![
        (1001, WritePlanNode::InsertRow(row)),
        (1001, WritePlanNode::InsertTablet(tablet)),
        (1002, WritePlanNode::RelationalInsertRow(rel_row)),
        (1002, WritePlanNode::RelationalInsertTablet(rel_tablet)),
        (1003, WritePlanNode::InsertRows(rows)),
        (1003, WritePlanNode::DeleteData(del)),
    ]
}

#[test]
fn filename_parsing_and_formatting() {
    assert_eq!(
        parse_wal_filename("_0-0-1.wal"),
        Some((0, 0, WALFileStatus::ContainsNoneSearchIndex))
    );
    assert_eq!(
        parse_wal_filename("_12-987654321-0.wal"),
        Some((12, 987_654_321, WALFileStatus::ContainsSearchIndex))
    );
    assert_eq!(
        format_wal_filename(12, 987_654_321, WALFileStatus::ContainsSearchIndex),
        "_12-987654321-0.wal"
    );
    assert_eq!(parse_wal_filename("12-0-0.wal"), None);
    assert_eq!(parse_wal_filename("_12-0-2.wal"), None);

    assert_eq!(parse_checkpoint_filename("_0.checkpoint"), Some(0));
    assert_eq!(parse_checkpoint_filename("_42.checkpoint"), Some(42));
    assert_eq!(format_checkpoint_filename(42), "_42.checkpoint");
    assert_eq!(parse_checkpoint_filename("42.checkpoint"), None);
}

#[test]
fn wal_v2_and_v3_roundtrip_all_compressions() {
    let items = sample_nodes();
    let cases = [
        (WALFileVersion::V3, CompressionType::Uncompressed),
        (WALFileVersion::V3, CompressionType::Lz4),
        (WALFileVersion::V3, CompressionType::Snappy),
        (WALFileVersion::V3, CompressionType::Zstd),
        (WALFileVersion::V2, CompressionType::Uncompressed),
        (WALFileVersion::V2, CompressionType::Lz4),
    ];

    for (ver, comp) in cases {
        let mut writer = WalFileWriter::new(ver, comp);
        for (mid, node) in &items {
            writer.write_entry(*mid, node).expect("write_entry");
        }
        let bytes = writer.close().expect("close");
        let parsed = read_wal_bytes(&bytes).expect("read_wal_bytes");
        assert_eq!(parsed.version, ver);
        assert!(parsed.sealed, "expected sealed for {ver:?}/{comp:?}");
        let meta = parsed.metadata.as_ref().expect("metadata present");
        assert_eq!(meta.first_search_index, 10);
        assert_eq!(meta.buffers_size.len(), items.len());
        if ver == WALFileVersion::V3 {
            assert_eq!(meta.memtable_ids.len(), 3);
            assert!(meta.memtable_ids.contains(&1001));
            assert!(meta.memtable_ids.contains(&1002));
            assert!(meta.memtable_ids.contains(&1003));
        }
        assert_eq!(parsed.entries.len(), items.len());
        for (entry, (expected_mid, expected_node)) in parsed.entries.iter().zip(items.iter()) {
            match entry {
                WALEntry::Info {
                    memtable_id, node, ..
                } => {
                    assert_eq!(memtable_id, expected_mid);
                    assert_eq!(node, expected_node);
                }
                other => panic!("unexpected non-info entry {other:?}"),
            }
        }
    }
}

#[test]
fn wal_unsealed_and_truncated_crash_recovery() {
    let items = sample_nodes();
    // Measure length of 2-entry sealed file vs 3-entry sealed file to pick a midpoint inside entry 3.
    let mut w2 = WalFileWriter::new(WALFileVersion::V3, CompressionType::Uncompressed);
    w2.write_entry(items[0].0, &items[0].1).unwrap();
    w2.write_entry(items[1].0, &items[1].1).unwrap();
    let sealed_2 = w2.close().unwrap();

    let mut w3 = WalFileWriter::new(WALFileVersion::V3, CompressionType::Uncompressed);
    w3.write_entry(items[0].0, &items[0].1).unwrap();
    w3.write_entry(items[1].0, &items[1].1).unwrap();
    w3.write_entry(items[2].0, &items[2].1).unwrap();
    let full = w3.close().unwrap();

    // Truncate right in the middle of entry 3 (a few bytes past where entry 2's payload ended).
    let truncated_len = sealed_2.len();
    assert!(truncated_len < full.len());
    let parsed = read_wal_bytes(&full[..truncated_len]).expect("truncated WAL should recover");
    assert_eq!(parsed.version, WALFileVersion::V3);
    assert!(!parsed.sealed);
    assert!(parsed.metadata.is_none());
    assert_eq!(parsed.entries.len(), 2);
}

#[test]
fn golden_java_server_wal_matches_java_wal_dump() {
    let golden_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../compat/golden/wal");
    for stem in ["server_sample", "server_aligned"] {
        let wal_path = golden_dir.join(format!("{stem}.wal"));
        let expected_path = golden_dir.join(format!("{stem}.expected.json"));
        assert!(
            wal_path.exists(),
            "Missing golden WAL file at {}",
            wal_path.display()
        );
        let content = read_wal_file(&wal_path).expect("read golden server .wal");
        let actual = dump_wal_to_json(&content);
        let expected: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&expected_path).unwrap()).unwrap();
        assert_eq!(actual, expected, "mismatch on golden WAL {stem}");
    }
}

#[cfg(feature = "java-compat")]
#[test]
fn rust_written_wal_readable_by_java_wal_reader() {
    use std::process::Command;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let jar = repo_root.join("rust/compat/java-harness/target/java-harness.jar");
    assert!(
        jar.exists(),
        "java-harness jar not found at {}",
        jar.display()
    );

    let tmp = std::env::temp_dir().join("iotdb_rust_wal_compat_test");
    std::fs::create_dir_all(&tmp).unwrap();

    let items = sample_nodes();
    for (name, comp) in [
        ("rust_v3_uncompressed.wal", CompressionType::Uncompressed),
        ("rust_v3_lz4.wal", CompressionType::Lz4),
    ] {
        let mut writer = WalFileWriter::new(WALFileVersion::V3, comp);
        for (mid, node) in &items {
            writer.write_entry(*mid, node).unwrap();
        }
        let bytes = writer.close().unwrap();
        let wal_file = tmp.join(name);
        std::fs::write(&wal_file, &bytes).unwrap();

        let rust_json = dump_wal_to_json(&read_wal_bytes(&bytes).unwrap());

        let out_json_path = tmp.join(format!("{name}.java.json"));
        let output = Command::new("java")
            .args([
                "-jar",
                jar.to_str().unwrap(),
                "wal-dump",
                "--in",
                wal_file.to_str().unwrap(),
                "--out",
                out_json_path.to_str().unwrap(),
            ])
            .output()
            .expect("invoke java-harness wal-dump");
        assert!(
            output.status.success(),
            "java-harness wal-dump failed for {name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );

        let java_json: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&out_json_path).unwrap()).unwrap();
        assert_eq!(
            rust_json, java_json,
            "Rust vs Java wal-dump mismatch for {name}"
        );
    }
}
