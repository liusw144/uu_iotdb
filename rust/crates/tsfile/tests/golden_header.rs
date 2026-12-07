// L1 byte-exact golden verification for PageHeader / ChunkHeader / ChunkGroupHeader
// against java-harness `serialize --kind Header`.

use std::path::PathBuf;

use serde_json::Value;
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::header::{ChunkGroupHeader, ChunkHeader, PageHeader};
use tsfile::utils::binary::Binary;
use tsfile::{CompressionType, Statistics, TSDataType, TSEncoding};

fn dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/header")
        .canonicalize()
        .expect("golden/header must exist")
}

fn dt(s: &str) -> TSDataType {
    match s {
        "BOOLEAN" => TSDataType::Boolean,
        "INT32" => TSDataType::Int32,
        "DOUBLE" => TSDataType::Double,
        "TEXT" => TSDataType::Text,
        "VECTOR" => TSDataType::Vector,
        o => panic!("dt {o}"),
    }
}

fn comp(s: &str) -> CompressionType {
    match s {
        "UNCOMPRESSED" => CompressionType::Uncompressed,
        "SNAPPY" => CompressionType::Snappy,
        "GZIP" => CompressionType::Gzip,
        "LZ4" => CompressionType::Lz4,
        "ZSTD" => CompressionType::Zstd,
        o => panic!("comp {o}"),
    }
}

fn enc(s: &str) -> TSEncoding {
    match s {
        "PLAIN" => TSEncoding::Plain,
        "RLE" => TSEncoding::Rle,
        "TS_2DIFF" => TSEncoding::Ts2Diff,
        "GORILLA" => TSEncoding::Gorilla,
        "DICTIONARY" => TSEncoding::Dictionary,
        o => panic!("enc {o}"),
    }
}

#[test]
fn golden_headers_byte_exact_with_java() {
    let d = dir();
    let expected = std::fs::read(d.join("header.bin")).unwrap();
    let meta: Value =
        serde_json::from_slice(&std::fs::read(d.join("header.json")).unwrap()).unwrap();

    let mut out = Vec::new();

    // Page headers
    let mut s1 = Statistics::new_by_type(TSDataType::Int64).unwrap();
    for i in 0..5i64 {
        s1.update_i64(1000 + i, i * 7 - 10).unwrap();
    }
    let mut s2 = Statistics::new_by_type(TSDataType::Text).unwrap();
    s2.update_binary(5, &Binary::from_str_utf8("a")).unwrap();
    s2.update_binary(9, &Binary::from_str_utf8("zz")).unwrap();
    let mut s3 = Statistics::new_by_type(TSDataType::Double).unwrap();
    s3.update_f64(1, 1.5).unwrap();
    let pages = [
        PageHeader::new(300, 120, Some(s1)),
        PageHeader::new(200000, 90000, Some(s2)),
        PageHeader::new(8, 8, Some(s3)),
        PageHeader::new(0, 0, None),
    ];
    let page_types = [
        TSDataType::Int64,
        TSDataType::Text,
        TSDataType::Double,
        TSDataType::Int64,
    ];
    for (i, p) in pages.iter().enumerate() {
        let m = &meta["page_headers"][i];
        let n = p.serialize(&mut out).unwrap();
        assert_eq!(n, m["written"].as_u64().unwrap() as usize);
        assert_eq!(
            p.serialized_size(),
            m["serializedSize"].as_u64().unwrap() as usize
        );
        assert_eq!(
            p.serialized_page_size(),
            m["serializedPageSize"].as_u64().unwrap() as usize
        );
    }

    // Chunk headers
    let chunks = meta["chunk_headers"].as_array().unwrap();
    let mut chunk_hs = Vec::new();
    for m in chunks {
        let h = ChunkHeader::new(
            m["measurementID"].as_str().unwrap(),
            m["dataSize"].as_i64().unwrap() as i32,
            dt(m["dataType"].as_str().unwrap()),
            comp(m["compression"].as_str().unwrap()),
            enc(m["encoding"].as_str().unwrap()),
            m["numOfPages"].as_i64().unwrap() as i32,
            m["mask"].as_u64().unwrap() as u8,
        );
        assert_eq!(h.chunk_type as u64, m["chunkType"].as_u64().unwrap());
        assert_eq!(
            h.serialized_size(),
            m["serializedSize"].as_u64().unwrap() as usize
        );
        let before = out.len();
        let n = h.serialize(&mut out).unwrap();
        assert_eq!(n, out.len() - before);
        assert_eq!(n, h.serialized_size());
        chunk_hs.push(h);
    }

    // Chunk group headers
    let groups = meta["chunk_group_headers"].as_array().unwrap();
    let devices: Vec<DeviceID> = vec![
        DeviceID::from_path_str("root.sg.d1").unwrap(),
        DeviceID::from_path_str("root.`a.b`.\u{4e2d}\u{6587}").unwrap(),
        DeviceID::StringArray(
            StringArrayDeviceID::from_segments(vec![Some("t1".into()), Some("d1".into()), None])
                .unwrap(),
        ),
        DeviceID::StringArray(
            StringArrayDeviceID::from_segments(vec![Some("t1|x".into()), Some("d1".into()), None])
                .unwrap(),
        ),
    ];
    let mut group_hs = Vec::new();
    for (i, dev) in devices.into_iter().enumerate() {
        let g = ChunkGroupHeader::new(dev).unwrap();
        let before = out.len();
        let n = g.serialize(&mut out).unwrap();
        assert_eq!(n, out.len() - before);
        assert_eq!(n, groups[i]["written"].as_u64().unwrap() as usize);
        assert_eq!(
            g.serialized_size(),
            groups[i]["serializedSize"].as_u64().unwrap() as usize
        );
        group_hs.push(g);
    }

    assert_eq!(out, expected, "Rust header bytes != Java golden");

    // Deserialize round trip over the golden bytes.
    let mut buf = expected.as_slice();
    for (p, t) in pages.iter().zip(page_types) {
        let got = PageHeader::deserialize(&mut buf, t, true).unwrap();
        assert_eq!(&got, p);
    }
    for h in &chunk_hs {
        let got = ChunkHeader::deserialize_with_marker(&mut buf).unwrap();
        assert_eq!(&got.measurement_id, &h.measurement_id);
        assert_eq!(got.chunk_type, h.chunk_type);
        assert_eq!(got.data_size, h.data_size);
        assert_eq!(got.data_type, h.data_type);
        assert_eq!(got.compression_type, h.compression_type);
        assert_eq!(got.encoding_type, h.encoding_type);
        assert_eq!(got.serialized_size(), h.serialized_size());
    }
    for g in &group_hs {
        let got = ChunkGroupHeader::deserialize(&mut buf, false, 4).unwrap();
        assert_eq!(got.device_id(), g.device_id());
    }
    assert!(buf.is_empty());

    // Page header without statistics (aligned value pages) and shared chunk stats.
    let mut tmp = Vec::new();
    let mut st = Statistics::new_by_type(TSDataType::Int32).unwrap();
    st.update_i32(1, 5).unwrap();
    PageHeader::new(10, 6, Some(st.clone()))
        .serialize(&mut tmp)
        .unwrap();
    let mut b = tmp.as_slice();
    let p = PageHeader::deserialize_with_chunk_statistics(&mut b, &st).unwrap();
    assert_eq!(p.uncompressed_size, 10);
    assert_eq!(p.compressed_size, 6);
    assert_eq!(p.statistics.as_ref(), Some(&st));
    let mut b2 = tmp.as_slice();
    let p2 = PageHeader::deserialize(&mut b2, TSDataType::Int32, false).unwrap();
    assert!(p2.statistics.is_none());

    // Marker mismatch / truncated input are errors.
    let mut bad: &[u8] = &[1u8, 0];
    assert!(ChunkGroupHeader::deserialize(&mut bad, false, 4).is_err());
    let mut trunc: &[u8] = &expected[..3];
    assert!(PageHeader::deserialize(&mut trunc, TSDataType::Int64, true).is_err());

    // compression/encoding-only reader
    let mut cb = Vec::new();
    chunk_hs[0].serialize(&mut cb).unwrap();
    let mut s = &cb[1..];
    // skip measurement id
    let _ = tsfile::utils::io::read_var_opt_string_slice(&mut s).unwrap();
    let (c, e) = ChunkHeader::deserialize_compression_type_and_encoding(&mut s).unwrap();
    assert_eq!((c, e), (CompressionType::Lz4, TSEncoding::Ts2Diff));
}
