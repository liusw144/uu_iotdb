// Golden & java-compat tests for T1.15 TsFileIOWriter + MetadataIndexConstructor.

use std::path::PathBuf;

use serde_json::Value;
use tsfile::config::TSFileConfig;
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::enums::{ColumnCategory, CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::{MeasurementSchema, TableSchema};
use tsfile::reader::{DeviceTableModelReader, TsFileSequenceReader, TsValue};
use tsfile::utils::binary::Binary;
use tsfile::writer::{AlignedChunkWriter, ChunkWriter, TsFileIOWriter};

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

fn build_nonaligned_basic_bytes() -> Vec<u8> {
    let mut writer = TsFileIOWriter::in_memory().unwrap();
    let dev = DeviceID::from_path_str("root.sg.d1").unwrap();
    writer.start_chunk_group(dev).unwrap();

    // s_f64: DOUBLE / GORILLA / ZSTD
    let mut cw_f64 = ChunkWriter::new(MeasurementSchema::new(
        "s_f64",
        TSDataType::Double,
        TSEncoding::Gorilla,
        CompressionType::Zstd,
        None,
    ))
    .unwrap();
    cw_f64.write(1, &TsValue::Double(1.5)).unwrap();
    cw_f64.write(3, &TsValue::Double(-0.0)).unwrap();
    cw_f64.write(5, &TsValue::Double(42.25)).unwrap();
    writer
        .write_chunk(&cw_f64.finish_chunk().unwrap().unwrap())
        .unwrap();

    // s_i32: INT32 / RLE / LZ4
    let mut cw_i32 = ChunkWriter::new(MeasurementSchema::new(
        "s_i32",
        TSDataType::Int32,
        TSEncoding::Rle,
        CompressionType::Lz4,
        None,
    ))
    .unwrap();
    cw_i32.write(1, &TsValue::Int32(10)).unwrap();
    cw_i32.write(2, &TsValue::Int32(20)).unwrap();
    cw_i32.write(5, &TsValue::Int32(-5)).unwrap();
    writer
        .write_chunk(&cw_i32.finish_chunk().unwrap().unwrap())
        .unwrap();

    // s_txt: TEXT / PLAIN / SNAPPY
    let mut cw_txt = ChunkWriter::new(MeasurementSchema::new(
        "s_txt",
        TSDataType::Text,
        TSEncoding::Plain,
        CompressionType::Snappy,
        None,
    ))
    .unwrap();
    cw_txt
        .write(1, &TsValue::Text(Binary::from_str_utf8("hello")))
        .unwrap();
    cw_txt
        .write(4, &TsValue::Text(Binary::from_str_utf8("世界")))
        .unwrap();
    writer
        .write_chunk(&cw_txt.finish_chunk().unwrap().unwrap())
        .unwrap();

    writer.end_chunk_group().unwrap();
    writer.end_file().unwrap()
}

fn build_aligned_with_nulls_bytes() -> Vec<u8> {
    let mut writer = TsFileIOWriter::in_memory().unwrap();
    let dev = DeviceID::from_path_str("root.sg.aligned_d1").unwrap();
    writer.start_chunk_group(dev).unwrap();

    let schemas = vec![
        MeasurementSchema::new(
            "note",
            TSDataType::String,
            TSEncoding::Dictionary,
            CompressionType::Zstd,
            None,
        ),
        MeasurementSchema::new(
            "status",
            TSDataType::Boolean,
            TSEncoding::Rle,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "temp",
            TSDataType::Float,
            TSEncoding::Gorilla,
            CompressionType::Lz4,
            None,
        ),
    ];
    let mut acw = AlignedChunkWriter::new(schemas).unwrap();
    let v_ok = TsValue::String(Binary::from_str_utf8("ok"));
    let v_warn = TsValue::String(Binary::from_str_utf8("warn"));
    let v_t = TsValue::Boolean(true);
    let v_f = TsValue::Boolean(false);
    let f1 = TsValue::Float(22.5);
    let f2 = TsValue::Float(23.0);
    let f3 = TsValue::Float(-0.0);

    acw.write_row(10, &[Some(&v_ok), Some(&v_t), Some(&f1)])
        .unwrap();
    acw.write_row(20, &[Some(&v_warn), Some(&v_f), None])
        .unwrap();
    acw.write_row(30, &[Some(&v_ok), None, Some(&f2)]).unwrap();
    acw.write_row(40, &[None, Some(&v_t), Some(&f3)]).unwrap();

    let (tc, vcs) = acw.finish_chunks().unwrap().unwrap();
    writer.write_aligned_chunks(&tc, &vcs).unwrap();
    writer.end_chunk_group().unwrap();
    writer.end_file().unwrap()
}

fn build_table_basic_bytes() -> Vec<u8> {
    let mut writer = TsFileIOWriter::in_memory().unwrap();
    let table_schema = TableSchema::new(
        "env_metrics",
        vec![
            MeasurementSchema::new(
                "region",
                TSDataType::String,
                TSEncoding::Plain,
                CompressionType::Uncompressed,
                None,
            ),
            MeasurementSchema::new(
                "host",
                TSDataType::String,
                TSEncoding::Plain,
                CompressionType::Uncompressed,
                None,
            ),
            MeasurementSchema::new(
                "cpu",
                TSDataType::Double,
                TSEncoding::Gorilla,
                CompressionType::Lz4,
                None,
            ),
            MeasurementSchema::new(
                "mem_used",
                TSDataType::Int64,
                TSEncoding::Ts2Diff,
                CompressionType::Lz4,
                None,
            ),
        ],
        vec![
            ColumnCategory::Tag,
            ColumnCategory::Tag,
            ColumnCategory::Field,
            ColumnCategory::Field,
        ],
    )
    .unwrap();
    writer.add_table_schema(table_schema);

    let field_schemas = vec![
        MeasurementSchema::new(
            "cpu",
            TSDataType::Double,
            TSEncoding::Gorilla,
            CompressionType::Lz4,
            None,
        ),
        MeasurementSchema::new(
            "mem_used",
            TSDataType::Int64,
            TSEncoding::Ts2Diff,
            CompressionType::Lz4,
            None,
        ),
    ];

    // Device 1: env_metrics.cn-east.h2
    let d1 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("env_metrics".into()),
            Some("cn-east".into()),
            Some("h2".into()),
        ])
        .unwrap(),
    );
    writer.start_chunk_group(d1).unwrap();
    let mut acw1 = AlignedChunkWriter::new(field_schemas.clone()).unwrap();
    let c1 = TsValue::Double(0.21);
    let m1 = TsValue::Int64(4096);
    acw1.write_row(150, &[Some(&c1), Some(&m1)]).unwrap();
    let (tc1, vcs1) = acw1.finish_chunks().unwrap().unwrap();
    writer.write_aligned_chunks(&tc1, &vcs1).unwrap();
    writer.end_chunk_group().unwrap();

    // Device 2: env_metrics.cn-north.h1
    let d2 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("env_metrics".into()),
            Some("cn-north".into()),
            Some("h1".into()),
        ])
        .unwrap(),
    );
    writer.start_chunk_group(d2).unwrap();
    let mut acw2 = AlignedChunkWriter::new(field_schemas).unwrap();
    let c2a = TsValue::Double(0.45);
    let m2a = TsValue::Int64(8192);
    let c2b = TsValue::Double(0.62);
    acw2.write_row(100, &[Some(&c2a), Some(&m2a)]).unwrap();
    acw2.write_row(200, &[Some(&c2b), None]).unwrap();
    let (tc2, vcs2) = acw2.finish_chunks().unwrap().unwrap();
    writer.write_aligned_chunks(&tc2, &vcs2).unwrap();
    writer.end_chunk_group().unwrap();

    writer.end_file().unwrap()
}

#[test]
fn tsfile_io_writer_roundtrip_matches_golden_json() {
    let dir = golden_tsfile_dir();

    for (name, bytes) in [
        ("nonaligned_basic", build_nonaligned_basic_bytes()),
        ("aligned_with_nulls", build_aligned_with_nulls_bytes()),
        ("table_basic", build_table_basic_bytes()),
    ] {
        let reader = TsFileSequenceReader::from_bytes(bytes.clone())
            .unwrap_or_else(|e| panic!("Rust reader failed on {name}: {e}"));
        let actual = reader.dump_to_canonical_json().unwrap();
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(format!("{name}.json"))).unwrap(),
        )
        .unwrap();
        assert_eq!(actual, expected, "mismatch on written {name}");

        if name == "table_basic" {
            let tr = DeviceTableModelReader::from_sequence_reader(reader);
            let rs = tr
                .query(
                    "env_metrics",
                    &["region", "host", "cpu", "mem_used"],
                    i64::MIN,
                    i64::MAX,
                )
                .unwrap();
            assert_eq!(rs.len(), 3);
        }
    }
}

#[test]
fn tsfile_io_writer_multi_level_metadata_index_tree() {
    // Force max_degree_of_index_node = 2 with 6 devices x 5 measurements to exercise
    // InternalMeasurement + InternalDevice multi-level trees.
    let cfg = TSFileConfig {
        max_degree_of_index_node: 2,
        ..TSFileConfig::default()
    };
    let mut writer = TsFileIOWriter::with_config(None, cfg).unwrap();

    for d in 0..6 {
        let dev = DeviceID::from_path_str(&format!("root.tree.d{d}")).unwrap();
        writer.start_chunk_group(dev).unwrap();
        for m in 0..5 {
            let mut cw = ChunkWriter::new(MeasurementSchema::new(
                format!("s{m}"),
                TSDataType::Int32,
                TSEncoding::Ts2Diff,
                CompressionType::Uncompressed,
                None,
            ))
            .unwrap();
            cw.write((d * 100 + m) as i64, &TsValue::Int32(d * 10 + m))
                .unwrap();
            writer
                .write_chunk(&cw.finish_chunk().unwrap().unwrap())
                .unwrap();
        }
        writer.end_chunk_group().unwrap();
    }

    let bytes = writer.end_file().unwrap();
    let reader = TsFileSequenceReader::from_bytes(bytes).unwrap();
    let devices = reader.all_devices_with_is_aligned().unwrap();
    assert_eq!(devices.len(), 6);
    let dumped = reader.dump_to_canonical_json().unwrap();
    assert_eq!(dumped["devices"].as_array().unwrap().len(), 6);
    for dev_obj in dumped["devices"].as_array().unwrap() {
        assert_eq!(dev_obj["series"].as_array().unwrap().len(), 5);
    }
}

#[cfg(feature = "java-compat")]
#[test]
fn java_harness_dump_reads_rust_written_tsfiles_and_checks_byte_identity() {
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

    let dir = golden_tsfile_dir();
    for (name, bytes) in [
        ("nonaligned_basic", build_nonaligned_basic_bytes()),
        ("aligned_with_nulls", build_aligned_with_nulls_bytes()),
        ("table_basic", build_table_basic_bytes()),
    ] {
        let tmp_ts = std::env::temp_dir().join(format!("rust_written_{name}.tsfile"));
        let tmp_json = std::env::temp_dir().join(format!("rust_written_{name}.json"));
        std::fs::write(&tmp_ts, &bytes).unwrap();

        let status = Command::new("java")
            .arg("-jar")
            .arg(&jar)
            .arg("dump-tsfile")
            .arg("--in")
            .arg(&tmp_ts)
            .arg("--out")
            .arg(&tmp_json)
            .status()
            .unwrap();
        assert!(status.success(), "java dump-tsfile failed on Rust {name}");

        let java_dumped: Value =
            serde_json::from_str(&std::fs::read_to_string(&tmp_json).unwrap()).unwrap();
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(format!("{name}.json"))).unwrap(),
        )
        .unwrap();
        let _ = std::fs::remove_file(&tmp_ts);
        let _ = std::fs::remove_file(&tmp_json);

        assert_eq!(
            java_dumped, expected,
            "Java dump-tsfile mismatch on Rust-written {name}"
        );
    }

    // Also test byte-for-byte identity against Java gen-tsfile on an UNCOMPRESSED spec!
    let spec_json = serde_json::json!({
        "mode": "tree",
        "devices": [{
            "device": "root.exact.d1",
            "aligned": false,
            "series": [{
                "measurement": "s1",
                "type": "INT32",
                "encoding": "TS_2DIFF",
                "compression": "UNCOMPRESSED",
                "points": [[10, 100], [20, 200], [30, 300]]
            }]
        }]
    });
    let tmp_spec = std::env::temp_dir().join("tsfile_exact_spec.json");
    let tmp_java_ts = std::env::temp_dir().join("tsfile_exact_java.tsfile");
    std::fs::write(&tmp_spec, serde_json::to_string(&spec_json).unwrap()).unwrap();
    let status = Command::new("java")
        .arg("-jar")
        .arg(&jar)
        .arg("gen-tsfile")
        .arg("--spec")
        .arg(&tmp_spec)
        .arg("--out")
        .arg(&tmp_java_ts)
        .status()
        .unwrap();
    assert!(status.success(), "java gen-tsfile failed");
    let java_bytes = std::fs::read(&tmp_java_ts).unwrap();
    let _ = std::fs::remove_file(&tmp_spec);
    let _ = std::fs::remove_file(&tmp_java_ts);

    let mut w = TsFileIOWriter::in_memory().unwrap();
    w.start_chunk_group(DeviceID::from_path_str("root.exact.d1").unwrap())
        .unwrap();
    let mut cw = ChunkWriter::new(MeasurementSchema::new(
        "s1",
        TSDataType::Int32,
        TSEncoding::Ts2Diff,
        CompressionType::Uncompressed,
        None,
    ))
    .unwrap();
    cw.write(10, &TsValue::Int32(100)).unwrap();
    cw.write(20, &TsValue::Int32(200)).unwrap();
    cw.write(30, &TsValue::Int32(300)).unwrap();
    w.write_chunk(&cw.finish_chunk().unwrap().unwrap()).unwrap();
    w.end_chunk_group().unwrap();
    let rust_bytes = w.end_file().unwrap();

    // Total file length and tail (meta_size + "TsFile") are byte-identical;
    // everything before tsFileProperties (header, chunk group, chunk, page, separator,
    // TimeseriesMetadata, MetadataIndexNode tree, BloomFilter) is 100% byte-identical;
    // only tsFileProperties key iteration order differs (Java HashMap vs Rust BTreeMap — see INCOMPATIBLE.md I2).
    assert_eq!(rust_bytes.len(), java_bytes.len());
    let first_diff = rust_bytes
        .iter()
        .zip(java_bytes.iter())
        .position(|(a, b)| a != b);
    if let Some(pos) = first_diff {
        // Confirm diff occurs strictly inside tsFileProperties (after BloomFilter).
        let rust_reader = TsFileSequenceReader::from_bytes(rust_bytes.clone()).unwrap();
        let java_reader = TsFileSequenceReader::from_bytes(java_bytes.clone()).unwrap();
        assert_eq!(rust_reader.file_metadata(), java_reader.file_metadata());
        assert!(
            pos > rust_reader.file_metadata_pos(),
            "unexpected byte diff before TsFileMetadata at offset {pos} (meta starts at {})",
            rust_reader.file_metadata_pos()
        );
        assert_eq!(
            &rust_bytes[rust_bytes.len() - 10..],
            &java_bytes[java_bytes.len() - 10..],
            "footer (meta_size + tail magic) must be byte-identical"
        );
    }
}
