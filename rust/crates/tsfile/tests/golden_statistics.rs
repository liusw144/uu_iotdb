// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/test/java/org/apache/tsfile/file/metadata/statistics/StatisticsTest.java
// - rust/third_party/tsfile/java/tsfile/src/test/java/org/apache/tsfile/file/metadata/statistics/LongStatisticsTest.java
// - rust/third_party/tsfile/java/tsfile/src/test/java/org/apache/tsfile/file/metadata/statistics/StringStatisticsTest.java
// - L1 byte-exact golden verification against java-harness `serialize --kind Statistics`

use std::collections::HashSet;
use std::io::Cursor;
use std::path::PathBuf;

use serde_json::Value;
use tsfile::statistics::{
    BinaryStatistics, BlobStatistics, BooleanStatistics, DateStatistics, DoubleStatistics,
    FloatStatistics, IntegerStatistics, LongStatistics, ObjectStatistics, Statistics,
    StringStatistics, TimeStatistics, TimestampStatistics,
};
use tsfile::utils::binary::Binary;
use tsfile::TSDataType;

fn golden_statistics_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/statistics")
        .canonicalize()
        .expect("golden/statistics directory must exist")
}

fn parse_dt(name: &str) -> TSDataType {
    match name {
        "BOOLEAN" => TSDataType::Boolean,
        "INT32" => TSDataType::Int32,
        "INT64" => TSDataType::Int64,
        "FLOAT" => TSDataType::Float,
        "DOUBLE" => TSDataType::Double,
        "TEXT" => TSDataType::Text,
        "VECTOR" => TSDataType::Vector,
        "UNKNOWN" => TSDataType::Unknown,
        "TIMESTAMP" => TSDataType::Timestamp,
        "DATE" => TSDataType::Date,
        "BLOB" => TSDataType::Blob,
        "STRING" => TSDataType::String,
        "OBJECT" => TSDataType::Object,
        other => panic!("unexpected TSDataType name: {other}"),
    }
}

#[test]
fn golden_statistics_byte_exact_and_can_merge_matrix_with_java() {
    let dir = golden_statistics_dir();
    let expected_bin = std::fs::read(dir.join("statistics.bin")).unwrap();
    let meta: Value =
        serde_json::from_slice(&std::fs::read(dir.join("statistics.json")).unwrap()).unwrap();

    // Build identical 12 Statistics instances in Rust
    let mut rust_list: Vec<(&str, Statistics)> = Vec::new();

    // 1. BooleanStatistics
    let mut bool_stats = Statistics::new_by_type(TSDataType::Boolean).unwrap();
    bool_stats.update_bool(100, true).unwrap();
    bool_stats.update_bool(200, false).unwrap();
    bool_stats.update_bool(300, true).unwrap();
    rust_list.push(("boolean_basic", bool_stats));

    // 2. IntegerStatistics
    let mut int_stats = Statistics::new_by_type(TSDataType::Int32).unwrap();
    for i in 0..150i32 {
        let t = 1000 + (i as i64) * 10;
        let v = if i % 2 == 0 { i * 100 } else { -i * 50 };
        int_stats.update_i32(t, v).unwrap();
    }
    int_stats.update_i32(500, i32::MIN).unwrap();
    int_stats.update_i32(5000, i32::MAX).unwrap();
    rust_list.push(("int32_large_count_and_extremes", int_stats));

    // 3. DateStatistics
    let mut date_stats = Statistics::new_by_type(TSDataType::Date).unwrap();
    date_stats.update_i32(10, 20260101).unwrap();
    date_stats.update_i32(30, 19700101).unwrap();
    date_stats.update_i32(20, 20991231).unwrap();
    rust_list.push(("date_basic", date_stats));

    // 4. LongStatistics
    let mut long_stats = Statistics::new_by_type(TSDataType::Int64).unwrap();
    long_stats.update_i64(100, -120_985_402_913_209).unwrap();
    long_stats.update_i64(200, 1_251_465_332_132_513).unwrap();
    long_stats.update_i64(150, 0).unwrap();
    rust_list.push(("int64_basic", long_stats));

    // 5. TimestampStatistics
    let mut ts_stats = Statistics::new_by_type(TSDataType::Timestamp).unwrap();
    ts_stats.update_i64(1, 1_700_000_000_000).unwrap();
    ts_stats.update_i64(2, 1_700_000_060_000).unwrap();
    ts_stats.update_i64(3, 1_699_999_999_000).unwrap();
    rust_list.push(("timestamp_basic", ts_stats));

    // 6. FloatStatistics
    let mut float_stats = Statistics::new_by_type(TSDataType::Float).unwrap();
    float_stats.update_f32(10, -0.0f32).unwrap();
    float_stats.update_f32(20, 3.25f32).unwrap();
    float_stats.update_f32(30, -128.5f32).unwrap();
    rust_list.push(("float_basic", float_stats));

    // 7. DoubleStatistics (with cross-type merges)
    let mut double_stats = Statistics::new_by_type(TSDataType::Double).unwrap();
    double_stats.update_f64(50, 12.5).unwrap();
    double_stats.update_f64(60, -99.75).unwrap();
    let mut merge_int = Statistics::new_by_type(TSDataType::Int32).unwrap();
    merge_int.update_i32(10, 7).unwrap();
    merge_int.update_i32(20, -3).unwrap();
    let mut merge_float = Statistics::new_by_type(TSDataType::Float).unwrap();
    merge_float.update_f32(70, 2.5f32).unwrap();
    double_stats.merge_statistics(&merge_int).unwrap();
    double_stats.merge_statistics(&merge_float).unwrap();
    rust_list.push(("double_merged_cross_type", double_stats));

    // 8. BinaryStatistics (TEXT)
    let mut text_stats = Statistics::new_by_type(TSDataType::Text).unwrap();
    text_stats
        .update_binary(10, &Binary::from_str_utf8("first_你好"))
        .unwrap();
    text_stats
        .update_binary(20, &Binary::from_str_utf8("mid"))
        .unwrap();
    let mut text_unseq = Statistics::new_by_type(TSDataType::Text).unwrap();
    text_unseq
        .update_binary(5, &Binary::from_str_utf8("unseq_early_🚀"))
        .unwrap();
    text_unseq
        .update_binary(15, &Binary::from_str_utf8("unseq_inner"))
        .unwrap();
    text_stats.merge_statistics(&text_unseq).unwrap();
    rust_list.push(("text_unseq_merged", text_stats));

    // 9. StringStatistics (STRING)
    let mut str_stats = Statistics::new_by_type(TSDataType::String).unwrap();
    str_stats
        .update_binary(10, &Binary::new(vec![0x7F]))
        .unwrap();
    str_stats
        .update_binary(20, &Binary::new(vec![0x80]))
        .unwrap();
    str_stats
        .update_binary(30, &Binary::new(vec![0xFF, 0x01]))
        .unwrap();
    str_stats
        .update_binary(40, &Binary::from_str_utf8("beta"))
        .unwrap();
    rust_list.push(("string_unsigned_lex_order", str_stats));

    // 10. BlobStatistics
    let mut blob_stats = Statistics::new_by_type(TSDataType::Blob).unwrap();
    blob_stats
        .update_binary(100, &Binary::new(vec![0x00, 0x01, 0x02]))
        .unwrap();
    blob_stats
        .update_binary(250, &Binary::new(vec![0xFE, 0xFF]))
        .unwrap();
    rust_list.push(("blob_basic", blob_stats));

    // 11. ObjectStatistics
    let mut obj_stats = Statistics::new_by_type(TSDataType::Object).unwrap();
    obj_stats
        .update_binary(42, &Binary::from_str_utf8("obj_payload"))
        .unwrap();
    rust_list.push(("object_basic", obj_stats));

    // 12. TimeStatistics (VECTOR)
    let mut time_stats = Statistics::new_by_type(TSDataType::Vector).unwrap();
    time_stats.update_time(1000);
    time_stats.update_time(3000);
    time_stats.update_time(2000);
    rust_list.push(("time_vector_basic", time_stats));

    // Verify metadata fields & byte-for-byte serialization
    let entries = meta["entries"].as_array().unwrap();
    assert_eq!(entries.len(), rust_list.len());

    let mut rust_bin = Vec::new();
    for (idx, (name, st)) in rust_list.iter().enumerate() {
        let entry = &entries[idx];
        assert_eq!(entry["name"].as_str().unwrap(), *name);
        let expected_dt = parse_dt(entry["type"].as_str().unwrap());
        assert_eq!(st.data_type(), expected_dt);
        assert_eq!(
            st.count(),
            entry["count"].as_i64().unwrap() as i32,
            "{name}"
        );
        assert_eq!(
            st.start_time(),
            entry["startTime"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(st.end_time(), entry["endTime"].as_i64().unwrap(), "{name}");
        assert_eq!(
            st.stats_size(),
            entry["statsSize"].as_u64().unwrap() as usize,
            "{name}"
        );
        assert_eq!(
            st.serialized_size(),
            entry["serializedSize"].as_u64().unwrap() as usize,
            "{name}"
        );

        let before = rust_bin.len();
        let written = st.serialize(&mut rust_bin).unwrap();
        assert_eq!(written, st.serialized_size(), "{name}");
        assert_eq!(rust_bin.len() - before, written, "{name}");
    }

    assert_eq!(
        rust_bin, expected_bin,
        "Rust Statistics serialized bytes != Java golden statistics.bin"
    );

    // Verify both slice & reader deserialization roundtrip
    let mut slice = expected_bin.as_slice();
    let mut cursor = Cursor::new(&expected_bin);
    for (name, expected_st) in &rust_list {
        let dt = expected_st.data_type();
        let dec_slice = Statistics::deserialize_slice(&mut slice, dt)
            .unwrap_or_else(|e| panic!("deserialize_slice {name}: {e}"));
        let dec_reader = Statistics::deserialize_reader(&mut cursor, dt)
            .unwrap_or_else(|e| panic!("deserialize_reader {name}: {e}"));
        assert_eq!(
            &dec_slice, expected_st,
            "slice roundtrip mismatch on {name}"
        );
        assert_eq!(
            &dec_reader, expected_st,
            "reader roundtrip mismatch on {name}"
        );
    }
    assert!(slice.is_empty());
    assert_eq!(cursor.position() as usize, expected_bin.len());

    // Verify full 13x13 Statistics::can_merge matrix against Java
    let mut java_pairs = HashSet::new();
    for pair in meta["can_merge_pairs"].as_array().unwrap() {
        let from = parse_dt(pair["from"].as_str().unwrap());
        let to = parse_dt(pair["to"].as_str().unwrap());
        java_pairs.insert((from, to));
    }

    let all_types = [
        TSDataType::Boolean,
        TSDataType::Int32,
        TSDataType::Int64,
        TSDataType::Float,
        TSDataType::Double,
        TSDataType::Text,
        TSDataType::Vector,
        TSDataType::Unknown,
        TSDataType::Timestamp,
        TSDataType::Date,
        TSDataType::Blob,
        TSDataType::String,
        TSDataType::Object,
    ];
    for from in all_types {
        for to in all_types {
            assert_eq!(
                Statistics::can_merge(from, to),
                java_pairs.contains(&(from, to)),
                "can_merge({from:?}, {to:?}) mismatch with Java"
            );
        }
    }
}

#[test]
fn cross_type_merge_and_unseq_semantics_match_java_unit_tests() {
    // 1. Port of StatisticsTest.testCrossTypeMerge across all 11 value types
    let value_types = [
        TSDataType::Boolean,
        TSDataType::Int32,
        TSDataType::Int64,
        TSDataType::Float,
        TSDataType::Double,
        TSDataType::Text,
        TSDataType::Timestamp,
        TSDataType::Date,
        TSDataType::Blob,
        TSDataType::String,
        TSDataType::Object,
    ];

    let gen_stats = |dt: TSDataType, val: i32| -> Statistics {
        let mut s = match dt {
            TSDataType::Boolean => {
                let mut x = BooleanStatistics::new();
                let b = val % 2 == 1;
                x.initialize_stats(b, b, if b { 1 } else { 0 });
                Statistics::Boolean(x)
            }
            TSDataType::Int32 => {
                let mut x = IntegerStatistics::new();
                x.initialize_stats(val, val, val, val, val as i64);
                Statistics::Int32(x)
            }
            TSDataType::Date => {
                let mut x = DateStatistics::new();
                x.initialize_stats(val, val, val, val, val as i64);
                Statistics::Date(x)
            }
            TSDataType::Int64 => {
                let mut x = LongStatistics::new();
                x.initialize_stats(val as i64, val as i64, val as i64, val as i64, val as f64);
                Statistics::Int64(x)
            }
            TSDataType::Timestamp => {
                let mut x = TimestampStatistics::new();
                x.initialize_stats(val as i64, val as i64, val as i64, val as i64, val as f64);
                Statistics::Timestamp(x)
            }
            TSDataType::Float => {
                let mut x = FloatStatistics::new();
                x.initialize_stats(val as f32, val as f32, val as f32, val as f32, val as f64);
                Statistics::Float(x)
            }
            TSDataType::Double => {
                let mut x = DoubleStatistics::new();
                x.initialize_stats(val as f64, val as f64, val as f64, val as f64, val as f64);
                Statistics::Double(x)
            }
            TSDataType::Text => {
                let mut x = BinaryStatistics::new();
                let b = Binary::from_str_utf8(&val.to_string());
                x.initialize_stats(b.clone(), b);
                Statistics::Text(x)
            }
            TSDataType::String => {
                let mut x = StringStatistics::new();
                let b = Binary::from_str_utf8(&val.to_string());
                x.initialize_stats(b.clone(), b.clone(), b.clone(), b);
                Statistics::String(x)
            }
            TSDataType::Blob => Statistics::Blob(BlobStatistics::new()),
            TSDataType::Object => Statistics::Object(ObjectStatistics::new()),
            _ => unreachable!(),
        };
        s.set_start_time(val as i64);
        s.set_end_time(val as i64);
        s.set_count(1);
        s.set_empty(false);
        s
    };

    for from in value_types {
        for to in value_types {
            let from_st = gen_stats(from, 0);
            let mut to_st = gen_stats(to, 1);
            if Statistics::can_merge(from, to) {
                to_st.merge_statistics(&from_st).unwrap();
                assert_eq!(to_st.start_time(), 0);
                assert_eq!(to_st.end_time(), 1);
                assert_eq!(to_st.count(), 2);
                match &to_st {
                    Statistics::Boolean(s) => {
                        assert!(!s.first_value());
                        assert!(s.last_value());
                        assert_eq!(s.sum_long_value(), 1);
                    }
                    Statistics::Int32(s) => {
                        assert_eq!(
                            (
                                s.min_value(),
                                s.max_value(),
                                s.first_value(),
                                s.last_value()
                            ),
                            (0, 1, 0, 1)
                        );
                        assert_eq!(s.sum_long_value(), 1);
                    }
                    Statistics::Date(s) => {
                        assert_eq!(
                            (
                                s.min_value(),
                                s.max_value(),
                                s.first_value(),
                                s.last_value()
                            ),
                            (0, 1, 0, 1)
                        );
                    }
                    Statistics::Int64(s) => {
                        assert_eq!(
                            (
                                s.min_value(),
                                s.max_value(),
                                s.first_value(),
                                s.last_value()
                            ),
                            (0, 1, 0, 1)
                        );
                        assert!((s.sum_double_value() - 1.0).abs() < 1e-9);
                    }
                    Statistics::Timestamp(s) => {
                        assert_eq!(
                            (
                                s.min_value(),
                                s.max_value(),
                                s.first_value(),
                                s.last_value()
                            ),
                            (0, 1, 0, 1)
                        );
                    }
                    Statistics::Float(s) => {
                        assert_eq!(
                            (
                                s.min_value(),
                                s.max_value(),
                                s.first_value(),
                                s.last_value()
                            ),
                            (0.0, 1.0, 0.0, 1.0)
                        );
                        assert!((s.sum_double_value() - 1.0).abs() < 1e-9);
                    }
                    Statistics::Double(s) => {
                        assert_eq!(
                            (
                                s.min_value(),
                                s.max_value(),
                                s.first_value(),
                                s.last_value()
                            ),
                            (0.0, 1.0, 0.0, 1.0)
                        );
                        assert!((s.sum_double_value() - 1.0).abs() < 1e-9);
                    }
                    Statistics::Text(s) => {
                        assert_eq!(s.first_value(), &Binary::from_str_utf8("0"));
                        assert_eq!(s.last_value(), &Binary::from_str_utf8("1"));
                    }
                    Statistics::String(s) => {
                        assert_eq!(s.min_value(), &Binary::from_str_utf8("0"));
                        assert_eq!(s.max_value(), &Binary::from_str_utf8("1"));
                        assert_eq!(s.first_value(), &Binary::from_str_utf8("0"));
                        assert_eq!(s.last_value(), &Binary::from_str_utf8("1"));
                    }
                    Statistics::Blob(_) | Statistics::Object(_) => {}
                    Statistics::Time(_) => unreachable!(),
                }
            } else {
                assert!(to_st.merge_statistics(&from_st).is_err());
                // Ensure failed merge did not mutate destination
                assert_eq!(to_st.start_time(), 1);
                assert_eq!(to_st.end_time(), 1);
            }
        }
    }

    // 2. Port of LongStatisticsTest.testMerge (seq + unseq boundary <= / >= behavior)
    let mut l1 = LongStatistics::new();
    l1.header.start_time = 0;
    l1.header.end_time = 2;
    l1.update_stats(1);
    l1.update_stats(100_000_000_000);
    let mut l2 = LongStatistics::new();
    l2.header.start_time = 3;
    l2.header.end_time = 5;
    l2.update_stats(200_000_000_000);

    let mut l3 = Statistics::Int64(LongStatistics::new());
    l3.merge_statistics(&Statistics::Int64(l1)).unwrap();
    l3.merge_statistics(&Statistics::Int64(l2)).unwrap();

    let mut l4 = LongStatistics::new();
    l4.header.start_time = 0;
    l4.header.end_time = 5;
    l4.update_stats(111);
    l4.update_stats(114);

    let mut l5 = LongStatistics::new();
    l5.header.start_time = 1;
    l5.header.end_time = 4;
    l5.update_stats(116);

    l3.merge_statistics(&Statistics::Int64(l4)).unwrap();
    if let Statistics::Int64(s) = &l3 {
        assert_eq!(s.first_value(), 111);
        assert_eq!(s.last_value(), 114);
    }
    l3.merge_statistics(&Statistics::Int64(l5)).unwrap();
    if let Statistics::Int64(s) = &l3 {
        assert_eq!(s.first_value(), 111);
        assert_eq!(s.last_value(), 114);
    }

    // 3. Batch updates, TimeStatistics getters, has_null_value, and unsupported errors
    let mut ts = TimeStatistics::new();
    ts.update_batch(&[10, 20, 30]);
    assert!(!ts.header.is_empty);
    assert_eq!(
        (
            ts.min_value(),
            ts.max_value(),
            ts.first_value(),
            ts.last_value()
        ),
        (10, 30, 10, 30)
    );
    let poly_ts = Statistics::Time(ts);
    assert!(poly_ts.sum_double_value().is_err());
    assert!(poly_ts.sum_long_value().is_err());
    assert!(!poly_ts.has_null_value(3));
    assert!(poly_ts.has_null_value(4));
    assert!(Statistics::new_by_type(TSDataType::Unknown).is_err());
}
