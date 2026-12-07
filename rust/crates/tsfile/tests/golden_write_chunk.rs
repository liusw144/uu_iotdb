// Byte-exact golden tests for T1.14 PageWriter / ChunkWriter / AlignedChunkWriter against Java.

use std::path::PathBuf;

use serde_json::Value;
use tsfile::config::TSFileConfig;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{AlignedChunkReader, Chunk, ChunkReader, TsValue};
use tsfile::utils::binary::Binary;
use tsfile::writer::{AlignedChunkWriter, ChunkWriter};

fn chunk_golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("chunk")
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
        other => panic!("unknown data type: {other}"),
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
        other => panic!("unknown encoding: {other}"),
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
        other => panic!("unknown compression: {other}"),
    }
}

fn parse_val(dt: TSDataType, v: &Value) -> TsValue {
    match dt {
        TSDataType::Boolean => TsValue::Boolean(v.as_bool().unwrap()),
        TSDataType::Int32 => TsValue::Int32(v.as_i64().unwrap() as i32),
        TSDataType::Int64 => TsValue::Int64(v.as_i64().unwrap()),
        TSDataType::Float => TsValue::Float(
            v.as_str()
                .map(|s| s.parse::<f32>().unwrap())
                .unwrap_or_else(|| v.as_f64().unwrap() as f32),
        ),
        TSDataType::Double => TsValue::Double(
            v.as_str()
                .map(|s| s.parse::<f64>().unwrap())
                .unwrap_or_else(|| v.as_f64().unwrap()),
        ),
        TSDataType::Text => TsValue::Text(Binary::from_str_utf8(v.as_str().unwrap())),
        TSDataType::String => TsValue::String(Binary::from_str_utf8(v.as_str().unwrap())),
        other => panic!("unsupported val type in test: {other:?}"),
    }
}

fn build_rust_chunk_bytes(spec: &Value) -> Vec<u8> {
    let aligned = spec["aligned"].as_bool().unwrap_or(false);
    let max_pts = spec["max_points_in_page"].as_u64().unwrap_or(1_000_000) as usize;
    let cfg = TSFileConfig {
        max_number_of_points_in_page: max_pts,
        ..TSFileConfig::default()
    };

    if !aligned {
        let dt = parse_dt(spec["type"].as_str().unwrap());
        let schema = MeasurementSchema::new(
            spec["measurement"].as_str().unwrap(),
            dt,
            parse_enc(spec["encoding"].as_str().unwrap()),
            parse_comp(spec["compression"].as_str().unwrap()),
            None,
        );
        let mut cw = ChunkWriter::with_config(schema, &cfg).unwrap();
        for (idx, pt) in spec["points"].as_array().unwrap().iter().enumerate() {
            let t = pt[0].as_i64().unwrap();
            let v = parse_val(dt, &pt[1]);
            cw.write(t, &v).unwrap();
            if max_pts > 0 && (idx + 1) % max_pts == 0 {
                cw.seal_current_page().unwrap();
            }
        }
        let sc = cw.finish_chunk().unwrap().expect("non-empty chunk");
        // Also verify Rust ChunkReader can read back every point!
        let ch = Chunk {
            header: sc.header.clone(),
            data: sc.data.clone(),
            statistics: sc.statistics.clone(),
            delete_intervals: Vec::new(),
        };
        let mut cr = ChunkReader::new(&ch).unwrap();
        let mut read_back = Vec::new();
        while let Some(bd) = cr.next_page_data().unwrap() {
            read_back.extend(bd.times.into_iter().zip(bd.values));
        }
        assert_eq!(read_back.len(), spec["points"].as_array().unwrap().len());
        sc.to_bytes()
    } else {
        let schemas: Vec<MeasurementSchema> = spec["schemas"]
            .as_array()
            .unwrap()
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
        let dts: Vec<TSDataType> = schemas.iter().map(|s| s.data_type).collect();
        let mut acw = AlignedChunkWriter::with_config(schemas, &cfg).unwrap();
        for (idx, row) in spec["rows"].as_array().unwrap().iter().enumerate() {
            let t = row[0].as_i64().unwrap();
            let vals_json = row[1].as_array().unwrap();
            let parsed: Vec<Option<TsValue>> = vals_json
                .iter()
                .enumerate()
                .map(|(c, v)| {
                    if v.is_null() {
                        None
                    } else {
                        Some(parse_val(dts[c], v))
                    }
                })
                .collect();
            let refs: Vec<Option<&TsValue>> = parsed.iter().map(|o| o.as_ref()).collect();
            acw.write_row(t, &refs).unwrap();
            if max_pts > 0 && (idx + 1) % max_pts == 0 {
                acw.seal_current_page().unwrap();
            }
        }
        let (tc, vcs) = acw.finish_chunks().unwrap().expect("non-empty aligned");
        // Verify Rust AlignedChunkReader reads back all rows!
        let time_ch = Chunk {
            header: tc.header.clone(),
            data: tc.data.clone(),
            statistics: tc.statistics.clone(),
            delete_intervals: Vec::new(),
        };
        let val_chs: Vec<Option<Chunk>> = vcs
            .iter()
            .map(|vc| {
                if vc.statistics.count() == 0 {
                    None
                } else {
                    Some(Chunk {
                        header: vc.header.clone(),
                        data: vc.data.clone(),
                        statistics: vc.statistics.clone(),
                        delete_intervals: Vec::new(),
                    })
                }
            })
            .collect();
        let mut acr = AlignedChunkReader::new(&time_ch, &val_chs).unwrap();
        let mut row_cnt = 0;
        while let Some(bd) = acr.next_page_data().unwrap() {
            row_cnt += bd.len();
        }
        assert_eq!(row_cnt, spec["rows"].as_array().unwrap().len());

        let mut out = tc.to_bytes();
        for vc in vcs {
            out.extend_from_slice(&vc.to_bytes());
        }
        out
    }
}

#[test]
fn golden_chunk_writers_byte_exact_with_java() {
    let dir = chunk_golden_dir();
    for name in [
        "nonaligned_single_page",
        "nonaligned_multi_page",
        "aligned_single_page_nulls",
        "aligned_multi_page_empty_page",
    ] {
        let spec: Value = serde_json::from_str(
            &std::fs::read_to_string(dir.join(format!("{name}.json"))).unwrap(),
        )
        .unwrap();
        let expected = std::fs::read(dir.join(format!("{name}.bin"))).unwrap();
        let actual = build_rust_chunk_bytes(&spec);
        assert_eq!(
            actual,
            expected,
            "byte mismatch on chunk golden '{name}' (actual len={}, expected len={})",
            actual.len(),
            expected.len()
        );
    }
}
