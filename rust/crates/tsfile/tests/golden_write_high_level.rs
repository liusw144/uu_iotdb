// High-level TsFileWriter / TsFileTableWriter tests covering ALL 6 golden TsFile specs.
// Verifies Rust write -> Rust read AND (with `java-compat`) Rust write -> Java `dump-tsfile`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde_json::Value;
use tsfile::config::TSFileConfig;
use tsfile::enums::{ColumnCategory, CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::{MeasurementSchema, TableSchema};
use tsfile::reader::{TsFileSequenceReader, TsValue};
use tsfile::utils::binary::Binary;
use tsfile::utils::date::parse_date_expression_to_int;
use tsfile::writer::{Tablet, TsFileTableWriter, TsFileWriter, TsRecord};

const ALL_SIX_GOLDENS: &[&str] = &[
    "nonaligned_basic",
    "multi_page_large",
    "multi_device_mixed",
    "aligned_with_nulls",
    "all_data_types",
    "table_basic",
];

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

fn parse_dt(s: &str) -> TSDataType {
    match s {
        "BOOLEAN" => TSDataType::Boolean,
        "INT32" => TSDataType::Int32,
        "INT64" => TSDataType::Int64,
        "FLOAT" => TSDataType::Float,
        "DOUBLE" => TSDataType::Double,
        "TEXT" => TSDataType::Text,
        "STRING" => TSDataType::String,
        "BLOB" => TSDataType::Blob,
        "TIMESTAMP" => TSDataType::Timestamp,
        "DATE" => TSDataType::Date,
        other => panic!("unknown TSDataType: {other}"),
    }
}

fn parse_enc(s: &str) -> TSEncoding {
    match s {
        "PLAIN" => TSEncoding::Plain,
        "RLE" => TSEncoding::Rle,
        "TS_2DIFF" => TSEncoding::Ts2Diff,
        "GORILLA" => TSEncoding::Gorilla,
        "DICTIONARY" => TSEncoding::Dictionary,
        "ZIGZAG" => TSEncoding::Zigzag,
        "SPRINTZ" => TSEncoding::Sprintz,
        "RLBE" => TSEncoding::Rlbe,
        "CHIMP" => TSEncoding::Chimp,
        other => panic!("unknown TSEncoding: {other}"),
    }
}

fn parse_comp(s: &str) -> CompressionType {
    match s {
        "UNCOMPRESSED" => CompressionType::Uncompressed,
        "SNAPPY" => CompressionType::Snappy,
        "GZIP" => CompressionType::Gzip,
        "LZ4" => CompressionType::Lz4,
        "ZSTD" => CompressionType::Zstd,
        "LZMA2" => CompressionType::Lzma2,
        other => panic!("unknown CompressionType: {other}"),
    }
}

fn parse_canonical_val(dt: TSDataType, v: &Value) -> Option<TsValue> {
    if v.is_null() {
        return None;
    }
    Some(match dt {
        TSDataType::Boolean => TsValue::Boolean(v.as_bool().unwrap()),
        TSDataType::Int32 => TsValue::Int32(v.as_i64().unwrap() as i32),
        TSDataType::Date => {
            TsValue::Date(parse_date_expression_to_int(v.as_str().unwrap()).unwrap())
        }
        TSDataType::Int64 => TsValue::Int64(v.as_i64().unwrap()),
        TSDataType::Timestamp => TsValue::Timestamp(v.as_i64().unwrap()),
        TSDataType::Float => TsValue::Float(v.as_str().unwrap().parse::<f32>().unwrap()),
        TSDataType::Double => TsValue::Double(v.as_str().unwrap().parse::<f64>().unwrap()),
        TSDataType::Text => TsValue::Text(Binary::from_str_utf8(v.as_str().unwrap())),
        TSDataType::String => TsValue::String(Binary::from_str_utf8(v.as_str().unwrap())),
        TSDataType::Blob => {
            let hex = v.as_str().unwrap().strip_prefix("0x").unwrap();
            let mut bytes = Vec::with_capacity(hex.len() / 2);
            for i in (0..hex.len()).step_by(2) {
                bytes.push(u8::from_str_radix(&hex[i..i + 2], 16).unwrap());
            }
            TsValue::Blob(Binary::new(bytes))
        }
        other => panic!("unsupported data type: {other:?}"),
    })
}

/// Rebuilds a TsFile from its canonical golden JSON using high-level `TsFileWriter` / `TsFileTableWriter`.
fn write_tsfile_from_golden_json(name: &str, golden: &Value) -> Vec<u8> {
    let tables = golden["tables"].as_array().unwrap();
    let devices = golden["devices"].as_array().unwrap();

    if !tables.is_empty() {
        // Table model via TsFileTableWriter + Tablet::new_table
        let t0 = &tables[0];
        let table_name = t0["name"].as_str().unwrap();
        let cols = t0["columns"].as_array().unwrap();

        // Collect encoding/compression per field from the devices array so output metadata matches 100%.
        let mut field_codec: BTreeMap<String, (TSEncoding, CompressionType)> = BTreeMap::new();
        for d in devices {
            for s in d["series"].as_array().unwrap() {
                field_codec.insert(
                    s["measurement"].as_str().unwrap().to_string(),
                    (
                        parse_enc(s["encoding"].as_str().unwrap()),
                        parse_comp(s["compression"].as_str().unwrap()),
                    ),
                );
            }
        }

        let mut col_schemas = Vec::new();
        let mut col_cats = Vec::new();
        for c in cols {
            let cname = c["name"].as_str().unwrap();
            let dt = parse_dt(c["type"].as_str().unwrap());
            let cat = match c["category"].as_str().unwrap() {
                "TAG" => ColumnCategory::Tag,
                _ => ColumnCategory::Field,
            };
            let (enc, comp) = field_codec
                .get(cname)
                .copied()
                .unwrap_or((TSEncoding::Plain, CompressionType::Uncompressed));
            col_schemas.push(MeasurementSchema::new(cname, dt, enc, comp, None));
            col_cats.push(cat);
        }

        let table_schema = TableSchema::new(table_name, col_schemas, col_cats).unwrap();
        let mut tablet = Tablet::new_table(&table_schema);

        let tag_count = table_schema
            .column_categories
            .iter()
            .filter(|&&c| c == ColumnCategory::Tag)
            .count();

        for d in devices {
            let dev_str = d["device"].as_str().unwrap();
            let parts: Vec<&str> = dev_str.split('.').collect();
            let series = d["series"].as_array().unwrap();
            // Gather rows keyed by timestamp across series
            let mut rows_by_time: BTreeMap<i64, BTreeMap<String, Option<TsValue>>> =
                BTreeMap::new();
            for s in series {
                let m = s["measurement"].as_str().unwrap().to_string();
                let dt = parse_dt(s["type"].as_str().unwrap());
                for pt in s["points"].as_array().unwrap() {
                    let t = pt[0].as_i64().unwrap();
                    let v = parse_canonical_val(dt, &pt[1]);
                    rows_by_time.entry(t).or_default().insert(m.clone(), v);
                }
            }
            for (t, field_map) in rows_by_time {
                let mut row_vals = Vec::with_capacity(table_schema.column_schemas.len());
                for ti in 0..tag_count {
                    let seg = parts
                        .get(1 + ti)
                        .map(|s| TsValue::String(Binary::from_str_utf8(s)));
                    row_vals.push(seg);
                }
                for (i, cs) in table_schema.column_schemas.iter().enumerate() {
                    if table_schema.column_categories[i] == ColumnCategory::Field {
                        row_vals.push(field_map.get(&cs.measurement_name).cloned().flatten());
                    }
                }
                tablet.add_row(t, row_vals).unwrap();
            }
        }

        let mut writer = TsFileTableWriter::in_memory(table_schema).unwrap();
        writer.write(&tablet).unwrap();
        return writer.close().unwrap();
    }

    // Tree model via TsFileWriter
    let cfg = if name == "multi_page_large" {
        TSFileConfig {
            max_number_of_points_in_page: 25,
            ..TSFileConfig::default()
        }
    } else {
        TSFileConfig::default()
    };
    let mut writer = TsFileWriter::with_config(None, cfg).unwrap();

    for d in devices {
        let dev_str = d["device"].as_str().unwrap();
        let aligned = d["aligned"].as_bool().unwrap();
        let series = d["series"].as_array().unwrap();

        let schemas: Vec<MeasurementSchema> = series
            .iter()
            .map(|s| {
                MeasurementSchema::new(
                    s["measurement"].as_str().unwrap(),
                    parse_dt(s["type"].as_str().unwrap()),
                    parse_enc(s["encoding"].as_str().unwrap()),
                    parse_comp(s["compression"].as_str().unwrap()),
                    None,
                )
            })
            .collect();

        if aligned {
            writer
                .register_aligned_timeseries(dev_str, schemas.clone())
                .unwrap();
            let mut tablet = Tablet::new_tree(dev_str, schemas);
            let mut rows_by_time: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
            let col_cnt = series.len();
            for (c, s) in series.iter().enumerate() {
                let dt = parse_dt(s["type"].as_str().unwrap());
                for pt in s["points"].as_array().unwrap() {
                    let t = pt[0].as_i64().unwrap();
                    let v = parse_canonical_val(dt, &pt[1]);
                    let entry = rows_by_time.entry(t).or_insert_with(|| vec![None; col_cnt]);
                    entry[c] = v;
                }
            }
            for (t, vals) in rows_by_time {
                tablet.add_row(t, vals).unwrap();
            }
            writer.write_tree(&tablet).unwrap();
        } else {
            for sc in &schemas {
                writer.register_timeseries(dev_str, sc.clone()).unwrap();
            }
            // Exercise TsRecord API on nonaligned_basic and Tablet API on the others!
            if name == "nonaligned_basic" {
                let mut rows_by_time: BTreeMap<i64, Vec<(String, TsValue)>> = BTreeMap::new();
                for s in series {
                    let m = s["measurement"].as_str().unwrap().to_string();
                    let dt = parse_dt(s["type"].as_str().unwrap());
                    for pt in s["points"].as_array().unwrap() {
                        let t = pt[0].as_i64().unwrap();
                        if let Some(v) = parse_canonical_val(dt, &pt[1]) {
                            rows_by_time.entry(t).or_default().push((m.clone(), v));
                        }
                    }
                }
                for (t, pts) in rows_by_time {
                    let mut rec = TsRecord::new(t, dev_str);
                    for (m, v) in pts {
                        rec.push_point(m, v);
                    }
                    writer.write_record(&rec).unwrap();
                }
            } else {
                let mut tablet = Tablet::new_tree(dev_str, schemas);
                let mut rows_by_time: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
                let col_cnt = series.len();
                for (c, s) in series.iter().enumerate() {
                    let dt = parse_dt(s["type"].as_str().unwrap());
                    for pt in s["points"].as_array().unwrap() {
                        let t = pt[0].as_i64().unwrap();
                        let v = parse_canonical_val(dt, &pt[1]);
                        let entry = rows_by_time.entry(t).or_insert_with(|| vec![None; col_cnt]);
                        entry[c] = v;
                    }
                }
                for (t, vals) in rows_by_time {
                    tablet.add_row(t, vals).unwrap();
                }
                writer.write_tree(&tablet).unwrap();
            }
        }
    }

    writer.close().unwrap()
}

#[test]
fn high_level_writers_cover_all_6_golden_specs_rust_roundtrip() {
    let dir = golden_tsfile_dir();
    for &name in ALL_SIX_GOLDENS {
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(format!("{name}.json"))).unwrap(),
        )
        .unwrap();
        let bytes = write_tsfile_from_golden_json(name, &expected);
        let reader = TsFileSequenceReader::from_bytes(bytes)
            .unwrap_or_else(|e| panic!("Rust reader failed on {name}: {e}"));
        let actual = reader.dump_to_canonical_json().unwrap();
        assert_eq!(actual, expected, "Rust roundtrip mismatch on {name}");
    }
}

#[cfg(feature = "java-compat")]
#[test]
fn high_level_writers_cover_all_6_golden_specs_java_dump() {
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
    for &name in ALL_SIX_GOLDENS {
        let expected: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(format!("{name}.json"))).unwrap(),
        )
        .unwrap();
        let bytes = write_tsfile_from_golden_json(name, &expected);
        let tmp_ts = std::env::temp_dir().join(format!("rust_hl_{name}.tsfile"));
        let tmp_json = std::env::temp_dir().join(format!("rust_hl_{name}.json"));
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
        assert!(status.success(), "Java dump-tsfile failed on Rust {name}");

        let java_dumped: Value =
            serde_json::from_str(&std::fs::read_to_string(&tmp_json).unwrap()).unwrap();
        let _ = std::fs::remove_file(&tmp_ts);
        let _ = std::fs::remove_file(&tmp_json);

        assert_eq!(
            java_dumped, expected,
            "Java dump-tsfile mismatch on high-level Rust-written {name}"
        );
    }
}
