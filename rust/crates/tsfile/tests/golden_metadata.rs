// Ported from:
// - L1 byte-exact golden verification for TsFile Metadata structures against java-harness `serialize --kind Metadata`

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::Value;
use tsfile::metadata::{
    AlignedChunkMetadata, AlignedTimeSeriesMetadata, ChunkMetadata, DeviceMetadataIndexEntry,
    MeasurementMetadataIndexEntry, MeasurementSchema, MetadataIndexEntry, MetadataIndexNode,
    TableSchema, TimeRange, TimeseriesMetadata, TsFileMetadata,
};
use tsfile::{
    BloomFilter, ColumnCategory, CompressionType, DeviceID, MetadataIndexNodeType, Statistics,
    StringArrayDeviceID, TSDataType, TSEncoding,
};

fn golden_metadata_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/metadata")
        .canonicalize()
        .expect("golden/metadata directory must exist")
}

#[test]
fn golden_metadata_byte_exact_with_java() {
    let dir = golden_metadata_dir();
    let expected_bin = std::fs::read(dir.join("metadata.bin")).unwrap();
    let meta: Value =
        serde_json::from_slice(&std::fs::read(dir.join("metadata.json")).unwrap()).unwrap();

    let mut out = Vec::new();

    // 1. MeasurementSchema
    let ms1 = MeasurementSchema::new(
        "temperature",
        TSDataType::Double,
        TSEncoding::Gorilla,
        CompressionType::Lz4,
        None,
    );
    let mut props = BTreeMap::new();
    props.insert("max_point_number".to_string(), "3".to_string());
    props.insert("unit".to_string(), "celsius".to_string());
    let ms2 = MeasurementSchema::new(
        "pressure",
        TSDataType::Float,
        TSEncoding::Rle,
        CompressionType::Snappy,
        Some(props),
    );
    assert_eq!(
        ms1.serialize(&mut out).unwrap(),
        meta["ms1_len"].as_u64().unwrap() as usize
    );
    assert_eq!(
        ms1.serialized_size(),
        meta["ms1_len"].as_u64().unwrap() as usize
    );
    assert_eq!(
        ms2.serialize(&mut out).unwrap(),
        meta["ms2_len"].as_u64().unwrap() as usize
    );
    assert_eq!(
        ms2.serialized_size(),
        meta["ms2_len"].as_u64().unwrap() as usize
    );

    // 2. TableSchema
    let plant_schema = MeasurementSchema::new(
        "plant",
        TSDataType::String,
        TSEncoding::Plain,
        CompressionType::Lz4,
        None,
    );
    let ts = TableSchema::new(
        "Factory_Metrics",
        vec![plant_schema, ms1.clone(), ms2.clone()],
        vec![
            ColumnCategory::Tag,
            ColumnCategory::Field,
            ColumnCategory::Field,
        ],
    )
    .unwrap();
    assert_eq!(ts.table_name, "factory_metrics");
    assert_eq!(ts.tag_column_count(), 1);
    assert_eq!(ts.find_column_index("TEMPERATURE"), Some(1));
    assert_eq!(ts.find_id_column_order("PLANT"), Some(0));
    assert_eq!(ts.find_id_column_order("temperature"), None);
    let ts_len = ts.serialize(&mut out).unwrap();
    assert_eq!(ts_len, meta["table_schema_len"].as_u64().unwrap() as usize);
    assert_eq!(ts.serialized_size(), ts_len);

    // 3. TimeseriesMetadata (single-chunk & multi-chunk)
    let mut st1 = Statistics::new_by_type(TSDataType::Int64).unwrap();
    st1.update_i64(100, 10).unwrap();
    st1.update_i64(200, 50).unwrap();
    let mut cm1 = ChunkMetadata::new(
        "s1",
        TSDataType::Int64,
        Some(TSEncoding::Ts2Diff),
        Some(CompressionType::Lz4),
        128,
        st1,
    );
    let tsm_single = TimeseriesMetadata::from_chunks("s1", vec![cm1.clone()]).unwrap();
    assert_eq!(
        tsm_single.serialize(&mut out).unwrap(),
        meta["tsm_single_len"].as_u64().unwrap() as usize
    );

    let mut st2 = Statistics::new_by_type(TSDataType::Int64).unwrap();
    st2.update_i64(300, -5).unwrap();
    st2.update_i64(400, 99).unwrap();
    let mut cm2 = ChunkMetadata::new(
        "s1",
        TSDataType::Int64,
        Some(TSEncoding::Ts2Diff),
        Some(CompressionType::Lz4),
        4096,
        st2,
    );
    cm1.mask = 0x40;
    cm2.mask = 0x40;
    let tsm_multi = TimeseriesMetadata::from_chunks("s1", vec![cm1, cm2]).unwrap();
    assert_eq!(
        tsm_multi.serialize(&mut out).unwrap(),
        meta["tsm_multi_len"].as_u64().unwrap() as usize
    );

    // 4. MetadataIndexNode (LEAF_MEASUREMENT & LEAF_DEVICE)
    let meas_node = MetadataIndexNode::with_children(
        vec![
            MetadataIndexEntry::Measurement(MeasurementMetadataIndexEntry::new("s1", 512)),
            MetadataIndexEntry::Measurement(MeasurementMetadataIndexEntry::new("s2", 1024)),
        ],
        2048,
        MetadataIndexNodeType::LeafMeasurement,
    );
    assert_eq!(
        meas_node.serialize(&mut out).unwrap(),
        meta["meas_node_len"].as_u64().unwrap() as usize
    );

    let dev_node = MetadataIndexNode::with_children(
        vec![
            MetadataIndexEntry::Device(DeviceMetadataIndexEntry::new(
                DeviceID::from_path_str("root.sg.d1").unwrap(),
                4096,
            )),
            MetadataIndexEntry::Device(DeviceMetadataIndexEntry::new(
                DeviceID::StringArray(
                    StringArrayDeviceID::from_segments(vec![
                        Some("factory_metrics".into()),
                        Some("p1".into()),
                        None,
                    ])
                    .unwrap(),
                ),
                8192,
            )),
        ],
        12288,
        MetadataIndexNodeType::LeafDevice,
    );
    assert_eq!(
        dev_node.serialize(&mut out).unwrap(),
        meta["dev_node_len"].as_u64().unwrap() as usize
    );

    // 5. TsFileMetadata
    let mut file_meta = TsFileMetadata::new();
    file_meta
        .table_metadata_index_node_map
        .insert("factory_metrics".into(), dev_node.clone());
    file_meta
        .table_schema_map
        .insert("factory_metrics".into(), ts.clone());
    file_meta.meta_offset = 65536;
    let mut bf = BloomFilter::get_empty_bloom_filter(0.05, 20);
    bf.add_str("root.sg.d1.s1");
    bf.add_str("factory_metrics.p1.temperature");
    file_meta.bloom_filter = Some(bf.clone());
    file_meta
        .ts_file_properties
        .insert("customKey".into(), Some(vec![0x01, 0x02, 0xFF]));
    assert_eq!(
        file_meta.serialize(&mut out).unwrap(),
        meta["tsfile_meta_len"].as_u64().unwrap() as usize
    );

    assert_eq!(
        out, expected_bin,
        "Rust Metadata bytes != Java golden metadata.bin"
    );

    // 6. Deserialize roundtrip over Java golden stream
    let mut buf = expected_bin.as_slice();
    assert_eq!(MeasurementSchema::deserialize_slice(&mut buf).unwrap(), ms1);
    assert_eq!(MeasurementSchema::deserialize_slice(&mut buf).unwrap(), ms2);

    let mut dec_ts = TableSchema::deserialize_slice(&mut buf).unwrap();
    dec_ts.set_table_name("factory_metrics");
    assert_eq!(dec_ts, ts);

    let dec_single = TimeseriesMetadata::deserialize_slice(&mut buf, true).unwrap();
    assert_eq!(dec_single.measurement_id, "s1");
    assert_eq!(dec_single.chunk_metadata_list.len(), 1);
    assert_eq!(
        dec_single.chunk_metadata_list[0].offset_of_chunk_header,
        128
    );
    assert_eq!(
        dec_single.chunk_metadata_list[0].statistics,
        dec_single.statistics
    );

    let dec_multi = TimeseriesMetadata::deserialize_slice(&mut buf, true).unwrap();
    assert_eq!(dec_multi.time_series_metadata_type, 0x41);
    assert_eq!(dec_multi.chunk_metadata_list.len(), 2);
    assert_eq!(dec_multi.chunk_metadata_list[0].offset_of_chunk_header, 128);
    assert_eq!(
        dec_multi.chunk_metadata_list[1].offset_of_chunk_header,
        4096
    );

    assert_eq!(
        MetadataIndexNode::deserialize_slice(&mut buf, false, 4).unwrap(),
        meas_node
    );
    assert_eq!(
        MetadataIndexNode::deserialize_slice(&mut buf, true, 4).unwrap(),
        dev_node
    );

    let dec_file_meta = TsFileMetadata::deserialize_slice(&mut buf, 4, true).unwrap();
    assert!(buf.is_empty());
    assert_eq!(dec_file_meta.meta_offset, 65536);
    assert_eq!(dec_file_meta.bloom_filter.as_ref(), Some(&bf));
    assert_eq!(
        dec_file_meta.table_schema_map.get("factory_metrics"),
        Some(&ts)
    );
    assert_eq!(
        dec_file_meta
            .ts_file_properties
            .get("customKey")
            .and_then(|v| v.as_deref()),
        Some(&[0x01u8, 0x02, 0xFF][..])
    );
    assert_eq!(
        dec_file_meta
            .ts_file_properties
            .get("encryptLevel")
            .and_then(|v| v.as_deref()),
        Some(&b"0"[..])
    );
}

#[test]
fn metadata_index_search_deletions_and_aligned_helpers() {
    // Binary search exact vs range
    let meas_node = MetadataIndexNode::with_children(
        vec![
            MetadataIndexEntry::Measurement(MeasurementMetadataIndexEntry::new("a", 100)),
            MetadataIndexEntry::Measurement(MeasurementMetadataIndexEntry::new("m", 200)),
            MetadataIndexEntry::Measurement(MeasurementMetadataIndexEntry::new("z", 300)),
        ],
        400,
        MetadataIndexNodeType::LeafMeasurement,
    );
    let (e, end) = meas_node.get_measurement_child_entry("m", true).unwrap();
    assert_eq!((e.offset(), end), (200, 300));
    assert!(meas_node.get_measurement_child_entry("p", true).is_none());
    let (e2, end2) = meas_node.get_measurement_child_entry("p", false).unwrap();
    assert_eq!((e2.offset(), end2), (200, 300));
    let (e3, end3) = meas_node.get_measurement_child_entry("z", false).unwrap();
    assert_eq!((e3.offset(), end3), (300, 400));

    // Sorted deletion interval merging
    let mut st = Statistics::new_by_type(TSDataType::Int32).unwrap();
    st.update_i32(1, 10).unwrap();
    let mut cm = ChunkMetadata::new("s1", TSDataType::Int32, None, None, 0, st.clone());
    cm.insert_into_sorted_deletions(TimeRange::new(10, 20));
    cm.insert_into_sorted_deletions(TimeRange::new(30, 40));
    cm.insert_into_sorted_deletions(TimeRange::new(15, 35));
    assert_eq!(cm.delete_intervals, vec![TimeRange::new(10, 40)]);

    // AlignedChunkMetadata & AlignedTimeSeriesMetadata
    let mut t_st = Statistics::new_by_type(TSDataType::Vector).unwrap();
    t_st.update_time(1);
    t_st.update_time(2);
    let mut v_st = Statistics::new_by_type(TSDataType::Int32).unwrap();
    v_st.update_i32(1, 5).unwrap();
    let t_cm = ChunkMetadata::new("", TSDataType::Vector, None, None, 0, t_st);
    let v_cm = ChunkMetadata::new("s1", TSDataType::Int32, None, None, 64, v_st);
    let aligned_cm = AlignedChunkMetadata::new(t_cm.clone(), vec![Some(v_cm.clone()), None]);
    assert!(aligned_cm.has_null_value(0)); // 1 != 2
    assert!(aligned_cm.has_null_value(1));
    assert!(!aligned_cm.time_all_selected());

    let t_tsm = TimeseriesMetadata::from_chunks("", vec![t_cm]).unwrap();
    let v_tsm = TimeseriesMetadata::from_chunks("s1", vec![v_cm]).unwrap();
    let aligned_tsm = AlignedTimeSeriesMetadata::new(t_tsm, vec![Some(v_tsm)]);
    assert!(aligned_tsm.has_null_value(0));
    assert!(!aligned_tsm.time_all_selected());

    // Duplicate column name rejected in TableSchema
    let dup = TableSchema::new(
        "t",
        vec![
            MeasurementSchema::with_defaults("A", TSDataType::Int32),
            MeasurementSchema::with_defaults("a", TSDataType::Int32),
        ],
        vec![ColumnCategory::Field, ColumnCategory::Field],
    );
    assert!(dup.is_err());
}
