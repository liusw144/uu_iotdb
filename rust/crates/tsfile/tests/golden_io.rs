// Ported from: TsFile 2.5.0 IOUtils / VarInt / BytesUtils / Binary / BitMap / DateUtils cross-language L1 tests

use std::path::PathBuf;

use serde_json::Value;
use tsfile::utils::binary::Binary;
use tsfile::utils::bitmap::BitMap;
use tsfile::utils::bytes::{
    bytes_to_int_bit_width, bytes_to_long_bit_width, get_byte_n, get_int_n, get_long_n,
    int_to_bytes_bit_width, long_to_bytes_bit_width, set_byte_n, set_int_n, set_long_n,
};
use tsfile::utils::date::{format_date, parse_date_expression_to_int, parse_int_to_ymd};
use tsfile::utils::io::{
    read_binary_slice, read_f32_slice, read_f64_slice, read_i16_slice, read_i32_slice,
    read_i64_slice, read_opt_bool_slice, read_opt_string_slice, read_var_opt_string_slice,
    write_binary, write_f32, write_f64, write_i16, write_i32, write_i64, write_opt_bool,
    write_opt_string, write_var_opt_string,
};
use tsfile::utils::varint::{
    read_int_little_endian_padded_on_bit_width, read_long_little_endian_padded_on_bit_width,
    read_unsigned_var_int_slice, read_var_int_slice, var_int_size,
    write_int_little_endian_padded_on_bit_width, write_long_little_endian_padded_on_bit_width,
    write_unsigned_var_int, write_var_int,
};

fn golden_io_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("io")
}

fn decode_hex(hex: &str) -> Vec<u8> {
    assert_eq!(hex.len() % 2, 0);
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn golden_ioutils_byte_exact_with_java() {
    let dir = golden_io_dir();
    let java_bytes = std::fs::read(dir.join("ioutils.bin")).expect("read ioutils.bin");
    let meta: Value = serde_json::from_slice(
        &std::fs::read(dir.join("ioutils.json")).expect("read ioutils.json"),
    )
    .expect("parse ioutils.json");

    let mut rust_bytes = Vec::with_capacity(java_bytes.len());

    // 1. Unsigned VarInt
    let uvars: Vec<i32> = meta["uvarints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap() as i32)
        .collect();
    for &v in &uvars {
        write_unsigned_var_int(v as u32, &mut rust_bytes).unwrap();
    }

    // 2. Signed ZigZag VarInt
    let svars: Vec<i32> = meta["varints"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap() as i32)
        .collect();
    for &v in &svars {
        let written = write_var_int(v, &mut rust_bytes).unwrap();
        assert_eq!(written, var_int_size(v));
    }

    // 3. Strings (int32 length + varInt length)
    let strs: Vec<Option<String>> = meta["strings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().map(ToOwned::to_owned))
        .collect();
    for s in &strs {
        write_opt_string(s.as_deref(), &mut rust_bytes).unwrap();
    }
    for s in &strs {
        write_var_opt_string(s.as_deref(), &mut rust_bytes).unwrap();
    }

    // 4. Primitives & nullable Boolean & Binary
    write_opt_bool(None, &mut rust_bytes).unwrap();
    write_opt_bool(Some(true), &mut rust_bytes).unwrap();
    write_opt_bool(Some(false), &mut rust_bytes).unwrap();
    write_i16(-32100, &mut rust_bytes).unwrap();
    write_i32(0x1234_5678, &mut rust_bytes).unwrap();
    write_i64(0x0102_0304_0506_0708, &mut rust_bytes).unwrap();
    write_f32(-0.0f32, &mut rust_bytes).unwrap();
    write_f32(f32::NAN, &mut rust_bytes).unwrap();
    write_f64(-0.0f64, &mut rust_bytes).unwrap();
    write_f64(f64::NAN, &mut rust_bytes).unwrap();
    write_binary(&Binary::new(vec![0x00, 0x80, 0xFF]), &mut rust_bytes).unwrap();

    // 5. Padded bit-width ints & longs
    write_int_little_endian_padded_on_bit_width(0x05, &mut rust_bytes, 3).unwrap();
    write_int_little_endian_padded_on_bit_width(0x0102, &mut rust_bytes, 9).unwrap();
    write_int_little_endian_padded_on_bit_width(0x0102_0304, &mut rust_bytes, 32).unwrap();

    write_long_little_endian_padded_on_bit_width(0x07, &mut rust_bytes, 4).unwrap();
    write_long_little_endian_padded_on_bit_width(0x01_0203, &mut rust_bytes, 19).unwrap();
    write_long_little_endian_padded_on_bit_width(0x0102_0304_0506_0708, &mut rust_bytes, 64)
        .unwrap();

    // 6. Bit-packed BytesUtils.intToBytes & longToBytes
    let mut bit_pack_int = [0u8; 8];
    int_to_bytes_bit_width(0b101, &mut bit_pack_int, 0, 3);
    int_to_bytes_bit_width(0b11_0011_0011, &mut bit_pack_int, 3, 10);
    int_to_bytes_bit_width(0x7ABCD, &mut bit_pack_int, 13, 19);
    rust_bytes.extend_from_slice(&bit_pack_int);

    let mut bit_pack_long = [0u8; 12];
    long_to_bytes_bit_width(0b11010, &mut bit_pack_long, 0, 5);
    long_to_bytes_bit_width(0x12_3456_789A, &mut bit_pack_long, 5, 37);
    rust_bytes.extend_from_slice(&bit_pack_long);

    // L1 assertion: entire serialized stream matches Java byte-for-byte!
    assert_eq!(rust_bytes, java_bytes);

    // Now decode Java's stream back and verify every value
    let mut cursor: &[u8] = &java_bytes;
    for &expected in &uvars {
        assert_eq!(
            read_unsigned_var_int_slice(&mut cursor).unwrap(),
            expected as u32
        );
    }
    for &expected in &svars {
        assert_eq!(read_var_int_slice(&mut cursor).unwrap(), expected);
    }
    for expected in &strs {
        assert_eq!(&read_opt_string_slice(&mut cursor).unwrap(), expected);
    }
    for expected in &strs {
        assert_eq!(&read_var_opt_string_slice(&mut cursor).unwrap(), expected);
    }

    assert_eq!(read_opt_bool_slice(&mut cursor).unwrap(), None);
    assert_eq!(read_opt_bool_slice(&mut cursor).unwrap(), Some(true));
    assert_eq!(read_opt_bool_slice(&mut cursor).unwrap(), Some(false));
    assert_eq!(read_i16_slice(&mut cursor).unwrap(), -32100);
    assert_eq!(read_i32_slice(&mut cursor).unwrap(), 0x1234_5678);
    assert_eq!(read_i64_slice(&mut cursor).unwrap(), 0x0102_0304_0506_0708);

    let f_neg_zero = read_f32_slice(&mut cursor).unwrap();
    assert_eq!(f_neg_zero.to_bits(), (-0.0f32).to_bits());
    assert!(read_f32_slice(&mut cursor).unwrap().is_nan());

    let d_neg_zero = read_f64_slice(&mut cursor).unwrap();
    assert_eq!(d_neg_zero.to_bits(), (-0.0f64).to_bits());
    assert!(read_f64_slice(&mut cursor).unwrap().is_nan());

    assert_eq!(
        read_binary_slice(&mut cursor).unwrap(),
        Binary::new(vec![0x00, 0x80, 0xFF])
    );

    assert_eq!(
        read_int_little_endian_padded_on_bit_width(&mut cursor, 3).unwrap(),
        0x05
    );
    assert_eq!(
        read_int_little_endian_padded_on_bit_width(&mut cursor, 9).unwrap(),
        0x0102
    );
    assert_eq!(
        read_int_little_endian_padded_on_bit_width(&mut cursor, 32).unwrap(),
        0x0102_0304
    );

    assert_eq!(
        read_long_little_endian_padded_on_bit_width(&mut cursor, 4).unwrap(),
        0x07
    );
    assert_eq!(
        read_long_little_endian_padded_on_bit_width(&mut cursor, 19).unwrap(),
        0x01_0203
    );
    assert_eq!(
        read_long_little_endian_padded_on_bit_width(&mut cursor, 64).unwrap(),
        0x0102_0304_0506_0708
    );

    let packed_i = &cursor[..8];
    cursor = &cursor[8..];
    assert_eq!(bytes_to_int_bit_width(packed_i, 0, 3), 0b101);
    assert_eq!(bytes_to_int_bit_width(packed_i, 3, 10), 0b11_0011_0011);
    assert_eq!(bytes_to_int_bit_width(packed_i, 13, 19), 0x7ABCD);

    let packed_l = &cursor[..12];
    cursor = &cursor[12..];
    assert_eq!(bytes_to_long_bit_width(packed_l, 0, 5), 0b11010);
    assert_eq!(bytes_to_long_bit_width(packed_l, 5, 37), 0x12_3456_789A);
    assert!(cursor.is_empty());

    // 7. BitMap byte-for-byte verification
    for bm_item in meta["bitmaps"].as_array().unwrap() {
        let sz = bm_item["size"].as_u64().unwrap() as usize;
        let expected_bytes = decode_hex(bm_item["hex"].as_str().unwrap());
        let mut bm = BitMap::new(sz);
        if sz >= 1 {
            bm.mark(0);
        }
        if sz >= 8 {
            bm.mark(7);
        }
        if sz >= 9 {
            bm.mark(8);
        }
        if sz >= 65 {
            bm.mark_range(5, 22).unwrap();
            bm.unmark_range(10, 6).unwrap();
            bm.mark(64);
        }
        assert_eq!(bm.byte_array(), expected_bytes.as_slice(), "size={sz}");
    }

    // 8. Binary hashCode & unsigned compareTo
    for b_item in meta["binaries"].as_array().unwrap() {
        let raw = decode_hex(b_item["hex"].as_str().unwrap());
        let expected_hash = b_item["hashCode"].as_i64().unwrap() as i32;
        let bin = Binary::new(raw);
        assert_eq!(bin.java_hash_code(), expected_hash);
    }
    assert_eq!(meta["cmp_7f_vs_80"].as_i64().unwrap(), -1);
    assert!(Binary::new(vec![0x7F]) < Binary::new(vec![0x80]));

    // 9. DateUtils checks
    for d_item in meta["dates"].as_array().unwrap() {
        let s = d_item["str"].as_str().unwrap();
        let expected_int = d_item["int"].as_i64().unwrap() as i32;
        let formatted = d_item["formatted"].as_str().unwrap();
        let parsed = parse_date_expression_to_int(s).unwrap();
        assert_eq!(parsed, expected_int);
        assert_eq!(format_date(parsed), formatted);
        let _ = parse_int_to_ymd(parsed).unwrap();
    }
    assert!(parse_date_expression_to_int("2023-02-29").is_err());
    assert!(parse_date_expression_to_int("0999-12-31").is_err());
}

#[test]
fn single_bit_helpers_match_java_conventions() {
    let mut b = 0u8;
    b = set_byte_n(b, 0, 1);
    assert_eq!(b, 0x80);
    assert_eq!(get_byte_n(b, 0), 1);
    assert_eq!(get_byte_n(b, 7), 0);

    let mut x = 1000i32;
    x = set_int_n(x, 4, 1);
    assert_eq!(x, 1016);
    assert_eq!(get_int_n(x, 4), 1);

    let mut l = 0i64;
    l = set_long_n(l, 63, 1);
    assert_eq!(l, i64::MIN);
    assert_eq!(get_long_n(l, 63), 1);
}
