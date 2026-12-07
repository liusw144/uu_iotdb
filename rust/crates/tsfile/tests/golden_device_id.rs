// Ported from: TsFile 2.5.0 StringArrayDeviceID / PlainDeviceID / Path cross-language L1 tests

use std::io::Cursor;
use std::path::PathBuf;

use serde_json::Value;
use tsfile::device_id::{DeviceID, PlainDeviceID, StringArrayDeviceID};
use tsfile::path::{split_path_to_nodes, Path};
use tsfile::utils::io::read_u8_slice;

fn golden_io_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("io")
}

#[test]
fn golden_device_id_and_path_byte_exact_with_java() {
    let dir = golden_io_dir();
    let expected_bytes = std::fs::read(dir.join("device_id.bin")).expect("read device_id.bin");
    let meta: Value =
        serde_json::from_slice(&std::fs::read(dir.join("device_id.json")).expect("read json"))
            .expect("parse json");

    let mut actual_bytes: Vec<u8> = Vec::with_capacity(expected_bytes.len());
    let mut read_cursor: &[u8] = &expected_bytes;
    let mut sa_devices: Vec<StringArrayDeviceID> = Vec::new();

    // 1. Path-constructed StringArrayDeviceIDs
    for entry in meta["path_devices"].as_array().unwrap() {
        let input = entry["input"].as_str().unwrap();
        let dev = StringArrayDeviceID::from_path_str(input)
            .unwrap_or_else(|e| panic!("from_path_str failed for {input:?}: {e}"));

        let expected_segs: Vec<Option<String>> = entry["segments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().map(ToOwned::to_owned))
            .collect();
        assert_eq!(
            dev.segments(),
            expected_segs.as_slice(),
            "segments for {input:?}"
        );
        assert_eq!(dev.to_string(), entry["toString"].as_str().unwrap());
        assert_eq!(dev.table_name(), entry["tableName"].as_str().unwrap());
        assert_eq!(
            dev.is_table_model(),
            entry["isTableModel"].as_bool().unwrap()
        );
        assert_eq!(
            dev.java_hash_code(),
            entry["hashCode"].as_i64().unwrap() as i32,
            "hashCode for {input:?}"
        );
        assert_eq!(
            dev.serialized_size(),
            entry["serializedSize"].as_u64().unwrap() as usize
        );

        let written = dev.serialize(&mut actual_bytes).unwrap();
        assert_eq!(written, dev.serialized_size());

        let mut buf_check = Vec::new();
        assert_eq!(dev.put_to_buf(&mut buf_check), written);

        let decoded = StringArrayDeviceID::deserialize_slice(&mut read_cursor).unwrap();
        assert_eq!(decoded, dev);

        let mut reader = Cursor::new(dev.to_bytes());
        let decoded_reader = StringArrayDeviceID::deserialize_reader(&mut reader).unwrap();
        assert_eq!(decoded_reader, dev);

        let poly = DeviceID::StringArray(dev.clone());
        assert_eq!(poly.table_name(), dev.table_name());
        assert_eq!(poly.is_table_model(), dev.is_table_model());
        assert_eq!(poly.java_hash_code(), dev.java_hash_code());
        assert_eq!(poly.to_string(), dev.to_string());

        sa_devices.push(dev);
    }

    // 2. Table-model StringArrayDeviceIDs (with interior & trailing nulls)
    for entry in meta["table_devices"].as_array().unwrap() {
        let in_segs: Vec<Option<String>> = entry["input_segments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().map(ToOwned::to_owned))
            .collect();
        let dev = StringArrayDeviceID::from_segments(in_segs).unwrap();

        let expected_segs: Vec<Option<String>> = entry["segments"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().map(ToOwned::to_owned))
            .collect();
        assert_eq!(dev.segments(), expected_segs.as_slice());
        assert_eq!(dev.to_string(), entry["toString"].as_str().unwrap());
        assert_eq!(dev.table_name(), entry["tableName"].as_str().unwrap());
        assert_eq!(
            dev.is_table_model(),
            entry["isTableModel"].as_bool().unwrap()
        );
        assert_eq!(
            dev.java_hash_code(),
            entry["hashCode"].as_i64().unwrap() as i32
        );
        assert_eq!(
            dev.serialized_size(),
            entry["serializedSize"].as_u64().unwrap() as usize
        );

        let written = dev.serialize(&mut actual_bytes).unwrap();
        assert_eq!(written, dev.serialized_size());

        let decoded = StringArrayDeviceID::deserialize_slice(&mut read_cursor).unwrap();
        assert_eq!(decoded, dev);
        sa_devices.push(dev);
    }

    // Verify compareTo order (including UTF-16 surrogate vs \uFFFD and null < non-null)
    let expected_sorted: Vec<usize> = meta["sorted_sa_indices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap() as usize)
        .collect();
    let mut rust_indices: Vec<usize> = (0..sa_devices.len()).collect();
    rust_indices.sort_by(|&i, &j| sa_devices[i].cmp(&sa_devices[j]));
    assert_eq!(
        rust_indices, expected_sorted,
        "StringArrayDeviceID compareTo order"
    );

    // 3. Prefix checks
    let sample_dev = StringArrayDeviceID::from_path_str("root.a.b.c.d").unwrap();
    for entry in meta["prefix_checks"].as_array().unwrap() {
        let prefix = entry["prefix"].as_str().unwrap();
        let entire = entry["entire"].as_bool().unwrap();
        let expected = entry["result"].as_bool().unwrap();
        assert_eq!(
            sample_dev.starts_with_prefix(prefix, entire),
            expected,
            "starts_with_prefix({prefix:?}, {entire})"
        );
    }

    // 4. PlainDeviceID checks
    let mut plain_devices = Vec::new();
    for entry in meta["plain_devices"].as_array().unwrap() {
        let input = entry["input"].as_str().unwrap();
        let pd = PlainDeviceID::new(input);
        assert_eq!(pd.table_name(), entry["tableName"].as_str().unwrap());
        assert_eq!(
            pd.java_hash_code(),
            entry["hashCode"].as_i64().unwrap() as i32
        );
        assert!(!pd.is_table_model());
        pd.serialize(&mut actual_bytes).unwrap();

        let decoded = PlainDeviceID::deserialize_slice(&mut read_cursor).unwrap();
        assert_eq!(decoded, pd);
        plain_devices.push(pd);
    }
    let expected_plain_sorted: Vec<usize> = meta["sorted_plain_indices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_u64().unwrap() as usize)
        .collect();
    let mut rust_plain_indices: Vec<usize> = (0..plain_devices.len()).collect();
    rust_plain_indices.sort_by(|&i, &j| plain_devices[i].cmp(&plain_devices[j]));
    assert_eq!(
        rust_plain_indices, expected_plain_sorted,
        "PlainDeviceID compareTo order"
    );

    // 5. Path checks
    for entry in meta["paths"].as_array().unwrap() {
        let input = entry["input"].as_str().unwrap();
        let need_split = entry["needSplit"].as_bool().unwrap();
        let path = Path::new(input, need_split).unwrap();
        assert_eq!(path.full_path(), entry["fullPath"].as_str().unwrap());
        assert_eq!(path.measurement(), entry["measurement"].as_str());
        assert_eq!(
            path.device().unwrap().to_string(),
            entry["deviceStr"].as_str().unwrap()
        );
        assert_eq!(
            path.java_hash_code(),
            entry["hashCode"].as_i64().unwrap() as i32
        );

        path.serialize(&mut actual_bytes).unwrap();

        let ty = read_u8_slice(&mut read_cursor).unwrap();
        assert_eq!(ty, 3);
        let decoded = Path::deserialize_without_type_slice(&mut read_cursor).unwrap();
        assert_eq!(decoded, path);
    }

    assert!(
        read_cursor.is_empty(),
        "device_id.bin must be fully consumed"
    );
    assert_eq!(
        actual_bytes, expected_bytes,
        "Rust serialized DeviceID/Path bytes must match Java byte-for-byte"
    );
}

#[test]
fn path_split_edge_cases() {
    assert_eq!(
        split_path_to_nodes("root.sg.`d.1`.`s``1`").unwrap(),
        vec!["root", "sg", "`d.1`", "`s``1`"]
    );
    assert!(split_path_to_nodes("root..d1").is_err());
    assert!(split_path_to_nodes("root.d1.").is_err());
    assert!(split_path_to_nodes("root.`unclosed").is_err());
    assert!(split_path_to_nodes("root.sg.🚀").is_err());
    assert!(split_path_to_nodes("root.123").is_err());
    assert!(split_path_to_nodes("root.time").is_err());
    assert!(StringArrayDeviceID::from_segments(vec![None, None]).is_err());
}
