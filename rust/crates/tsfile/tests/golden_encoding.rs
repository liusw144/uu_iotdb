// Ported from: TsFile 2.5.0 Encoder / Decoder cross-language golden & 1000-group Java proptest suite

use std::path::PathBuf;

use serde_json::Value;
use tsfile::encoding::{
    CamelDecoder, CamelEncoder, Decoder, DictionaryDecoder, DictionaryEncoder,
    DoublePrecisionChimpDecoder, DoublePrecisionChimpEncoder, DoublePrecisionDecoderV1,
    DoublePrecisionDecoderV2, DoublePrecisionEncoderV1, DoublePrecisionEncoderV2,
    DoubleRlbeDecoder, DoubleRlbeEncoder, DoubleRleDecoder, DoubleRleEncoder, DoubleSprintzDecoder,
    DoubleSprintzEncoder, DoubleTs2DiffDecoder, DoubleTs2DiffEncoder, Encoder, FloatRlbeDecoder,
    FloatRlbeEncoder, FloatRleDecoder, FloatRleEncoder, FloatSprintzDecoder, FloatSprintzEncoder,
    FloatTs2DiffDecoder, FloatTs2DiffEncoder, IntChimpDecoder, IntChimpEncoder, IntDeltaDecoder,
    IntDeltaEncoder, IntGorillaDecoder, IntGorillaEncoder, IntPacker, IntRegularDecoder,
    IntRegularEncoder, IntRlbeDecoder, IntRlbeEncoder, IntRleDecoder, IntRleEncoder,
    IntSprintzDecoder, IntSprintzEncoder, IntZigzagDecoder, IntZigzagEncoder, LongChimpDecoder,
    LongChimpEncoder, LongDeltaDecoder, LongDeltaEncoder, LongGorillaDecoder, LongGorillaEncoder,
    LongPacker, LongRegularDecoder, LongRegularEncoder, LongRlbeDecoder, LongRlbeEncoder,
    LongRleDecoder, LongRleEncoder, LongSprintzDecoder, LongSprintzEncoder, LongZigzagDecoder,
    LongZigzagEncoder, PlainDecoder, PlainEncoder, SinglePrecisionChimpDecoder,
    SinglePrecisionChimpEncoder, SinglePrecisionDecoderV1, SinglePrecisionDecoderV2,
    SinglePrecisionEncoderV1, SinglePrecisionEncoderV2, SprintzPredictScheme,
};
use tsfile::utils::binary::Binary;
use tsfile::utils::date::{format_date, parse_date_expression_to_int};
use tsfile::TSDataType;

const ALL_VALUE_TYPES: [(&str, TSDataType); 10] = [
    ("BOOLEAN", TSDataType::Boolean),
    ("INT32", TSDataType::Int32),
    ("DATE", TSDataType::Date),
    ("INT64", TSDataType::Int64),
    ("TIMESTAMP", TSDataType::Timestamp),
    ("FLOAT", TSDataType::Float),
    ("DOUBLE", TSDataType::Double),
    ("TEXT", TSDataType::Text),
    ("STRING", TSDataType::String),
    ("BLOB", TSDataType::Blob),
];

const CASES: [&str; 5] = ["empty", "single", "sorted", "random", "boundary"];

#[derive(Debug, Clone)]
enum TypedValues {
    Boolean(Vec<bool>),
    Int32(Vec<i32>),
    Date(Vec<i32>),
    Int64(Vec<i64>),
    Float(Vec<f32>),
    Double(Vec<f64>),
    Binary(Vec<Binary>),
}

impl TypedValues {
    fn len(&self) -> usize {
        match self {
            Self::Boolean(v) => v.len(),
            Self::Int32(v) | Self::Date(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float(v) => v.len(),
            Self::Double(v) => v.len(),
            Self::Binary(v) => v.len(),
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

fn canonical_f32_bits(v: f32) -> u32 {
    if v.is_nan() {
        0x7fc0_0000
    } else {
        v.to_bits()
    }
}

fn canonical_f64_bits(v: f64) -> u64 {
    if v.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        v.to_bits()
    }
}

fn parse_f32_json(node: &Value) -> f32 {
    if let Some(s) = node.as_str() {
        match s {
            "NaN" => f32::NAN,
            "Infinity" => f32::INFINITY,
            "-Infinity" => f32::NEG_INFINITY,
            "-0.0" => -0.0f32,
            _ => s.parse::<f32>().unwrap(),
        }
    } else {
        node.as_f64().unwrap() as f32
    }
}

fn parse_f64_json(node: &Value) -> f64 {
    if let Some(s) = node.as_str() {
        match s {
            "NaN" => f64::NAN,
            "Infinity" => f64::INFINITY,
            "-Infinity" => f64::NEG_INFINITY,
            "-0.0" => -0.0f64,
            _ => s.parse::<f64>().unwrap(),
        }
    } else {
        node.as_f64().unwrap()
    }
}

fn decode_hex_prefixed(s: &str) -> Vec<u8> {
    let hex = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .unwrap_or(s);
    assert_eq!(hex.len() % 2, 0);
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
        .collect()
}

#[cfg(feature = "java-compat")]
fn encode_hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn parse_typed_json(dt: TSDataType, arr: &[Value]) -> TypedValues {
    match dt {
        TSDataType::Boolean => TypedValues::Boolean(
            arr.iter()
                .map(|v| {
                    v.as_bool()
                        .unwrap_or_else(|| v.as_str().unwrap().parse().unwrap())
                })
                .collect(),
        ),
        TSDataType::Int32 => {
            TypedValues::Int32(arr.iter().map(|v| v.as_i64().unwrap() as i32).collect())
        }
        TSDataType::Date => TypedValues::Date(
            arr.iter()
                .map(|v| parse_date_expression_to_int(v.as_str().unwrap()).unwrap())
                .collect(),
        ),
        TSDataType::Int64 | TSDataType::Timestamp => {
            TypedValues::Int64(arr.iter().map(|v| v.as_i64().unwrap()).collect())
        }
        TSDataType::Float => TypedValues::Float(arr.iter().map(parse_f32_json).collect()),
        TSDataType::Double => TypedValues::Double(arr.iter().map(parse_f64_json).collect()),
        TSDataType::Text | TSDataType::String => TypedValues::Binary(
            arr.iter()
                .map(|v| Binary::from_str_utf8(v.as_str().unwrap()))
                .collect(),
        ),
        TSDataType::Blob => TypedValues::Binary(
            arr.iter()
                .map(|v| Binary::new(decode_hex_prefixed(v.as_str().unwrap())))
                .collect(),
        ),
        other => panic!("unsupported value type in test: {other:?}"),
    }
}

fn encode_values(enc: &mut dyn Encoder, values: &TypedValues) -> Vec<u8> {
    let mut out = Vec::new();
    match values {
        TypedValues::Boolean(vs) => {
            for &v in vs {
                enc.encode_bool(v, &mut out).unwrap();
            }
        }
        TypedValues::Int32(vs) | TypedValues::Date(vs) => {
            for &v in vs {
                enc.encode_i32(v, &mut out).unwrap();
            }
        }
        TypedValues::Int64(vs) => {
            for &v in vs {
                enc.encode_i64(v, &mut out).unwrap();
            }
        }
        TypedValues::Float(vs) => {
            for &v in vs {
                enc.encode_f32(v, &mut out).unwrap();
            }
        }
        TypedValues::Double(vs) => {
            for &v in vs {
                enc.encode_f64(v, &mut out).unwrap();
            }
        }
        TypedValues::Binary(vs) => {
            for v in vs {
                enc.encode_binary(v, &mut out).unwrap();
            }
        }
    }
    if !values.is_empty() {
        enc.flush(&mut out).unwrap();
    }
    out
}

fn decode_values(
    dt: TSDataType,
    dec: &mut dyn Decoder,
    bytes: &[u8],
    expected_count: usize,
) -> TypedValues {
    decode_values_with_limit(dt, dec, bytes, expected_count, true)
}

fn decode_values_with_limit(
    dt: TSDataType,
    dec: &mut dyn Decoder,
    bytes: &[u8],
    expected_count: usize,
    assert_eof: bool,
) -> TypedValues {
    let mut cursor = bytes;
    let out = match dt {
        TSDataType::Boolean => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                v.push(dec.read_bool(&mut cursor).unwrap());
            }
            TypedValues::Boolean(v)
        }
        TSDataType::Int32 => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                v.push(dec.read_i32(&mut cursor).unwrap());
            }
            TypedValues::Int32(v)
        }
        TSDataType::Date => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                let d = dec.read_i32(&mut cursor).unwrap();
                let formatted = format_date(d);
                assert_eq!(parse_date_expression_to_int(&formatted).unwrap(), d);
                v.push(d);
            }
            TypedValues::Date(v)
        }
        TSDataType::Int64 | TSDataType::Timestamp => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                v.push(dec.read_i64(&mut cursor).unwrap());
            }
            TypedValues::Int64(v)
        }
        TSDataType::Float => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                v.push(dec.read_f32(&mut cursor).unwrap());
            }
            TypedValues::Float(v)
        }
        TSDataType::Double => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                v.push(dec.read_f64(&mut cursor).unwrap());
            }
            TypedValues::Double(v)
        }
        TSDataType::Text | TSDataType::String | TSDataType::Blob => {
            let mut v = Vec::with_capacity(expected_count);
            while v.len() < expected_count && dec.has_next(&mut cursor).unwrap() {
                v.push(dec.read_binary(&mut cursor).unwrap());
            }
            TypedValues::Binary(v)
        }
        other => panic!("unsupported value type: {other:?}"),
    };
    if assert_eof {
        assert!(
            cursor.is_empty(),
            "unconsumed trailing bytes ({}) for {dt:?}",
            cursor.len()
        );
    }
    out
}

fn assert_typed_values_eq(actual: &TypedValues, expected: &TypedValues, ctx: &str) {
    match (actual, expected) {
        (TypedValues::Boolean(a), TypedValues::Boolean(b)) => assert_eq!(a, b, "{ctx}"),
        (TypedValues::Int32(a), TypedValues::Int32(b)) => assert_eq!(a, b, "{ctx}"),
        (TypedValues::Date(a), TypedValues::Date(b)) => assert_eq!(a, b, "{ctx}"),
        (TypedValues::Int64(a), TypedValues::Int64(b)) => assert_eq!(a, b, "{ctx}"),
        (TypedValues::Float(a), TypedValues::Float(b)) => {
            let ab: Vec<u32> = a.iter().copied().map(canonical_f32_bits).collect();
            let bb: Vec<u32> = b.iter().copied().map(canonical_f32_bits).collect();
            assert_eq!(ab, bb, "{ctx}");
        }
        (TypedValues::Double(a), TypedValues::Double(b)) => {
            let ab: Vec<u64> = a.iter().copied().map(canonical_f64_bits).collect();
            let bb: Vec<u64> = b.iter().copied().map(canonical_f64_bits).collect();
            assert_eq!(ab, bb, "{ctx}");
        }
        (TypedValues::Binary(a), TypedValues::Binary(b)) => assert_eq!(a, b, "{ctx}"),
        _ => panic!("mismatched TypedValues variants in {ctx}"),
    }
}

fn golden_encoding_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("encoding")
}

fn extract_golden_arrays(root: &Value) -> (&[Value], &[Value]) {
    if let Some(arr) = root.as_array() {
        (arr.as_slice(), arr.as_slice())
    } else {
        let vals = root["values"]
            .as_array()
            .expect("golden object missing 'values' array");
        let dec = root
            .get("decoded")
            .and_then(Value::as_array)
            .unwrap_or(vals);
        (vals.as_slice(), dec.as_slice())
    }
}

#[test]
fn golden_plain_bidirectional_all_types() {
    let dir = golden_encoding_dir();
    let mut verified = 0usize;

    for (type_name, dt) in ALL_VALUE_TYPES {
        for case_name in CASES {
            let stem = format!("{type_name}_PLAIN_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            // 1. Rust encode == Java .bin byte-for-byte
            let mut enc = PlainEncoder::for_type(dt);
            let rust_bytes = encode_values(&mut enc, &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust PlainEncoder bytes != Java .bin for {stem}"
            );

            // 2. Rust decode(.bin) == .json
            let mut dec = PlainDecoder::new();
            let decoded = decode_values(dt, &mut dec, &bin_bytes, expected_decoded.len());
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }
    assert_eq!(verified, 50);
}

#[test]
fn plain_short_and_corrupted_edge_cases() {
    let mut enc = PlainEncoder::for_type(TSDataType::Int32);
    let mut out = Vec::new();
    enc.encode_i16(-12345, &mut out).unwrap();
    let mut dec = PlainDecoder::new();
    let mut slice = out.as_slice();
    assert_eq!(dec.read_i16(&mut slice).unwrap(), -12345);
    assert!(slice.is_empty());

    // Negative varInt length (-1 -> ZigZag 0x01) must return Corrupted error
    let bad_bin = [0x01u8];
    let mut bad_slice = bad_bin.as_slice();
    assert!(dec.read_binary(&mut bad_slice).is_err());
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_plain_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();

    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(1000));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(1000));

    // 100 proptest cases per TSDataType × 10 TSDataTypes = 1000 random groups
    let make_runner = || {
        TestRunner::new(Config {
            cases: 100,
            failure_persistence: None,
            ..Config::default()
        })
    };

    let push_case = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = PlainEncoder::for_type(dt);
        let bytes = encode_values(&mut enc, &vals);
        let mut dec = PlainDecoder::new();
        let rust_rt = decode_values(dt, &mut dec, &bytes, vals.len());
        assert_typed_values_eq(&rust_rt, &vals, "rust self-roundtrip");

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "PLAIN",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, vals));
    };

    make_runner()
        .run(&vec(any::<bool>(), 0..48), |v| {
            push_case("BOOLEAN", TSDataType::Boolean, TypedValues::Boolean(v));
            Ok(())
        })
        .unwrap();

    make_runner()
        .run(&vec(any::<i32>(), 0..48), |v| {
            push_case("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    let date_strat = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner()
        .run(&vec(date_strat, 0..32), |v| {
            push_case("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    make_runner()
        .run(&vec(any::<i64>(), 0..48), |v| {
            push_case("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner()
        .run(&vec(any::<i64>(), 0..48), |v| {
            push_case("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    let f32_strat = prop_oneof![
        8 => any::<f32>(),
        1 => Just(0.0f32),
        1 => Just(-0.0f32),
        1 => Just(f32::NAN),
        1 => Just(f32::INFINITY),
        1 => Just(f32::NEG_INFINITY),
    ];
    make_runner()
        .run(&vec(f32_strat, 0..48), |v| {
            push_case("FLOAT", TSDataType::Float, TypedValues::Float(v));
            Ok(())
        })
        .unwrap();

    let f64_strat = prop_oneof![
        8 => any::<f64>(),
        1 => Just(0.0f64),
        1 => Just(-0.0f64),
        1 => Just(f64::NAN),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner()
        .run(&vec(f64_strat, 0..48), |v| {
            push_case("DOUBLE", TSDataType::Double, TypedValues::Double(v));
            Ok(())
        })
        .unwrap();

    make_runner()
        .run(&vec("[a-zA-Z0-9_中文🚀]{0,24}", 0..24), |v| {
            let bins = v.into_iter().map(|s| Binary::from_str_utf8(&s)).collect();
            push_case("TEXT", TSDataType::Text, TypedValues::Binary(bins));
            Ok(())
        })
        .unwrap();

    make_runner()
        .run(&vec("[a-zA-Z0-9_中文🚀]{0,24}", 0..24), |v| {
            let bins = v.into_iter().map(|s| Binary::from_str_utf8(&s)).collect();
            push_case("STRING", TSDataType::String, TypedValues::Binary(bins));
            Ok(())
        })
        .unwrap();

    make_runner()
        .run(&vec(vec(any::<u8>(), 0..32), 0..24), |v| {
            let bins = v.into_iter().map(Binary::new).collect();
            push_case("BLOB", TSDataType::Blob, TypedValues::Binary(bins));
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 1000);
    run_java_decode_batch(&jar_path, "plain", &batch, &expected);
}

#[cfg(feature = "java-compat")]
fn java_harness_jar_path() -> PathBuf {
    let jar_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("rust")
        .join("compat")
        .join("java-harness")
        .join("target")
        .join("java-harness.jar");
    assert!(
        jar_path.exists(),
        "java-harness.jar missing at {}",
        jar_path.display()
    );
    jar_path
}

#[cfg(feature = "java-compat")]
fn run_java_decode_batch(
    jar_path: &std::path::Path,
    tag: &str,
    batch: &[Value],
    expected: &[(TSDataType, TypedValues)],
) {
    use std::process::Command;

    assert_eq!(batch.len(), expected.len());
    let tmp = tempfile::tempdir().expect("tempdir");
    let in_json = tmp.path().join(format!("{tag}_batch_in.json"));
    let out_json = tmp.path().join(format!("{tag}_batch_out.json"));
    std::fs::write(&in_json, serde_json::to_vec(batch).unwrap()).unwrap();

    let status = Command::new("java")
        .args([
            "-jar",
            jar_path.to_str().unwrap(),
            "decode-batch",
            "--in",
            in_json.to_str().unwrap(),
            "--out",
            out_json.to_str().unwrap(),
        ])
        .status()
        .expect("spawn java-harness decode-batch");
    assert!(status.success(), "java-harness decode-batch ({tag}) failed");

    let decoded_root: Value = serde_json::from_slice(&std::fs::read(&out_json).unwrap()).unwrap();
    let decoded_arrays = decoded_root.as_array().unwrap();
    assert_eq!(decoded_arrays.len(), expected.len());

    for (idx, ((dt, exp_vals), java_arr)) in expected.iter().zip(decoded_arrays.iter()).enumerate()
    {
        let java_vals = parse_typed_json(*dt, java_arr.as_array().unwrap());
        assert_typed_values_eq(
            &java_vals,
            exp_vals,
            &format!("{tag} proptest case #{idx} ({dt:?})"),
        );
    }
}

fn make_rle_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Boolean | TSDataType::Int32 | TSDataType::Date => {
            Box::new(IntRleEncoder::new())
        }
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongRleEncoder::new()),
        TSDataType::Float => Box::new(FloatRleEncoder::with_default_precision()),
        TSDataType::Double => Box::new(DoubleRleEncoder::with_default_precision()),
        other => panic!("RLE does not support {other:?}"),
    }
}

fn make_rle_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Boolean | TSDataType::Int32 | TSDataType::Date => {
            Box::new(IntRleDecoder::new())
        }
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongRleDecoder::new()),
        TSDataType::Float => Box::new(FloatRleDecoder::new_rle()),
        TSDataType::Double => Box::new(DoubleRleDecoder::new_rle()),
        other => panic!("RLE does not support {other:?}"),
    }
}

#[test]
fn golden_rle_bidirectional_all_supported_types() {
    const RLE_TYPES: [(&str, TSDataType); 7] = [
        ("BOOLEAN", TSDataType::Boolean),
        ("INT32", TSDataType::Int32),
        ("DATE", TSDataType::Date),
        ("INT64", TSDataType::Int64),
        ("TIMESTAMP", TSDataType::Timestamp),
        ("FLOAT", TSDataType::Float),
        ("DOUBLE", TSDataType::Double),
    ];

    let dir = golden_encoding_dir();
    let mut verified = 0usize;

    for (type_name, dt) in RLE_TYPES {
        for case_name in CASES {
            let stem = format!("{type_name}_RLE_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            // 1. Rust encode == Java .bin byte-for-byte
            let mut enc = make_rle_encoder(dt);
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust RleEncoder bytes != Java .bin for {stem}"
            );

            // 2. Rust decode(.bin) == .json
            let mut dec = make_rle_decoder(dt);
            let decoded = decode_values(dt, dec.as_mut(), &bin_bytes, expected_decoded.len());
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }
    assert_eq!(verified, 35);
}

#[test]
fn bitpacker_all_widths_and_rle_overflow_edge_cases() {
    // 1. IntPacker all widths 1..=32
    for width in 1..=32usize {
        let mask: u32 = if width == 32 {
            u32::MAX
        } else {
            (1u32 << width) - 1
        };
        let mut vals = [0i32; 8];
        for (i, slot) in vals.iter_mut().enumerate() {
            *slot = ((0x9E37_79B9u32.wrapping_mul((i as u32) + 1)) & mask) as i32;
        }
        let packer = IntPacker::new(width);
        let mut buf = vec![0u8; width];
        packer.pack_8_values(&vals, 0, &mut buf);
        let mut out = [0i32; 8];
        packer.unpack_8_values(&buf, 0, &mut out);
        assert_eq!(out, vals, "IntPacker width {width}");
    }

    // 2. LongPacker all widths 1..=64
    for width in 1..=64usize {
        let mask: u64 = if width == 64 {
            u64::MAX
        } else {
            (1u64 << width) - 1
        };
        let mut vals = [0i64; 8];
        for (i, slot) in vals.iter_mut().enumerate() {
            *slot = ((0x9E37_79B9_7F4A_7C15u64.wrapping_mul((i as u64) + 1)) & mask) as i64;
        }
        let packer = LongPacker::new(width);
        let mut buf = vec![0u8; width];
        packer.pack_8_values(&vals, 0, &mut buf);
        let mut out = [0i64; 8];
        packer.unpack_8_values(&buf, 0, &mut out);
        assert_eq!(out, vals, "LongPacker width {width}");
    }

    // 3. Long RLE run > RLE_MAX_REPEATED_NUM (32767) + >63 bit-packed groups
    let mut big_seq: Vec<i32> = vec![42; 33_000];
    for i in 0..600 {
        big_seq.push(i * 3 + 1);
    }
    let tv = TypedValues::Int32(big_seq);
    let mut enc = IntRleEncoder::new();
    let bytes = encode_values(&mut enc, &tv);
    let mut dec = IntRleDecoder::new();
    let rt = decode_values(TSDataType::Int32, &mut dec, &bytes, tv.len());
    assert_typed_values_eq(&rt, &tv, "RLE >32767 run & >63 bitpack groups");

    // 4. FloatEncoder overflow bitmaps (scaled overflow + NaN / Inf / >i32::MAX)
    let tricky_floats = TypedValues::Float(vec![
        -0.5,
        0.5,
        1.234,
        50_000_000.0, // * 100 > i32::MAX -> underflow flag Some(false)
        f32::MAX,     // > i32::MAX -> None (raw bits)
        f32::NAN,     // None (raw bits)
        f32::INFINITY,
        f32::NEG_INFINITY,
    ]);
    let mut fenc = FloatRleEncoder::with_default_precision();
    let fbytes = encode_values(&mut fenc, &tricky_floats);
    let mut fdec = FloatRleDecoder::new_rle();
    let frt = decode_values(TSDataType::Float, &mut fdec, &fbytes, tricky_floats.len());
    if let TypedValues::Float(got) = frt {
        assert_eq!(got[0], -0.5);
        assert_eq!(got[3], 50_000_000.0);
        assert_eq!(got[4], f32::MAX);
        assert!(got[5].is_nan());
        assert_eq!(got[6], f32::INFINITY);
        assert_eq!(got[7], f32::NEG_INFINITY);
    } else {
        panic!("expected Float");
    }
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_rle_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(1005));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(1005));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };

    let push_case = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = make_rle_encoder(dt);
        let bytes = encode_values(enc.as_mut(), &vals);
        let mut dec = make_rle_decoder(dt);
        let rust_decoded = decode_values(dt, dec.as_mut(), &bytes, vals.len());
        if !matches!(dt, TSDataType::Float | TSDataType::Double) {
            assert_typed_values_eq(&rust_decoded, &vals, "rle lossless self-roundtrip");
        }

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "RLE",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, rust_decoded));
    };

    // 145 × 5 + 140 × 2 = 1005 random groups across all 7 RLE-supported TSDataTypes
    make_runner(145)
        .run(&vec(any::<bool>(), 0..96), |v| {
            push_case("BOOLEAN", TSDataType::Boolean, TypedValues::Boolean(v));
            Ok(())
        })
        .unwrap();

    let i32_rle_strat = prop_oneof![
        4 => vec(any::<i32>(), 0..64),
        2 => (any::<i32>(), 8..40usize).prop_map(|(x, n)| vec![x; n]),
        2 => vec(-16i32..=16i32, 0..96),
    ];
    make_runner(145)
        .run(&i32_rle_strat, |v| {
            push_case("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    let date_strat = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner(140)
        .run(&vec(date_strat, 0..48), |v| {
            push_case("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    let i64_rle_strat = prop_oneof![
        4 => vec(any::<i64>(), 0..64),
        2 => (any::<i64>(), 8..40usize).prop_map(|(x, n)| vec![x; n]),
        2 => vec(-32i64..=32i64, 0..96),
    ];
    make_runner(145)
        .run(&i64_rle_strat, |v| {
            push_case("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner(140)
        .run(&vec(any::<i64>(), 0..48), |v| {
            push_case("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    let f32_strat = prop_oneof![
        5 => -1_000_000.0f32..1_000_000.0f32,
        2 => any::<f32>(),
        1 => Just(-0.005f32),
        1 => Just(50_000_000.0f32),
        1 => Just(f32::NAN),
        1 => Just(f32::INFINITY),
        1 => Just(f32::NEG_INFINITY),
    ];
    make_runner(145)
        .run(&vec(f32_strat, 0..48), |v| {
            push_case("FLOAT", TSDataType::Float, TypedValues::Float(v));
            Ok(())
        })
        .unwrap();

    let f64_strat = prop_oneof![
        5 => -1_000_000.0f64..1_000_000.0f64,
        2 => any::<f64>(),
        1 => Just(-0.005f64),
        1 => Just(1.0e18f64),
        1 => Just(f64::NAN),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner(145)
        .run(&vec(f64_strat, 0..48), |v| {
            push_case("DOUBLE", TSDataType::Double, TypedValues::Double(v));
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 1005);
    run_java_decode_batch(&jar_path, "rle", &batch, &expected);
}

fn make_ts2diff_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntDeltaEncoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongDeltaEncoder::new()),
        TSDataType::Float => Box::new(FloatTs2DiffEncoder::new_default()),
        TSDataType::Double => Box::new(DoubleTs2DiffEncoder::new_default()),
        other => panic!("TS_2DIFF does not support {other:?}"),
    }
}

fn make_ts2diff_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntDeltaDecoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongDeltaDecoder::new()),
        TSDataType::Float => Box::new(FloatTs2DiffDecoder::new_ts2diff()),
        TSDataType::Double => Box::new(DoubleTs2DiffDecoder::new_ts2diff()),
        other => panic!("TS_2DIFF does not support {other:?}"),
    }
}

#[test]
fn golden_ts2diff_bidirectional_all_supported_types() {
    const TS2DIFF_TYPES: [(&str, TSDataType); 6] = [
        ("INT32", TSDataType::Int32),
        ("DATE", TSDataType::Date),
        ("INT64", TSDataType::Int64),
        ("TIMESTAMP", TSDataType::Timestamp),
        ("FLOAT", TSDataType::Float),
        ("DOUBLE", TSDataType::Double),
    ];

    let dir = golden_encoding_dir();
    let mut verified = 0usize;

    for (type_name, dt) in TS2DIFF_TYPES {
        for case_name in CASES {
            let stem = format!("{type_name}_TS_2DIFF_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            // 1. Rust encode == Java .bin byte-for-byte
            let mut enc = make_ts2diff_encoder(dt);
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust Ts2DiffEncoder bytes != Java .bin for {stem}"
            );

            // 2. Rust decode(.bin) == .json
            let mut dec = make_ts2diff_decoder(dt);
            let decoded = decode_values(dt, dec.as_mut(), &bin_bytes, expected_decoded.len());
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }
    assert_eq!(verified, 30);
}

#[test]
fn ts2diff_multiblock_and_full_range_wrapping_overflow() {
    // 1. Multi-block (> 258 items = 3 blocks) + extreme signed overflow i32::MIN <-> i32::MAX
    let mut i32_vals = vec![i32::MIN, i32::MAX, 0, -1, 1, i32::MAX, i32::MIN];
    for i in 0..320 {
        i32_vals.push((i * 17) - 5000);
    }
    let tv32 = TypedValues::Int32(i32_vals);
    let mut enc32 = IntDeltaEncoder::new();
    let b32 = encode_values(&mut enc32, &tv32);
    let mut dec32 = IntDeltaDecoder::new();
    let rt32 = decode_values(TSDataType::Int32, &mut dec32, &b32, tv32.len());
    assert_typed_values_eq(&rt32, &tv32, "IntDelta multi-block & i32::MIN/MAX");

    // 2. Multi-block + extreme signed overflow i64::MIN <-> i64::MAX
    let mut i64_vals = vec![i64::MIN, i64::MAX, 0, -1, 1, i64::MAX, i64::MIN];
    for i in 0..320i64 {
        i64_vals.push(1_700_000_000_000 + i * 1000);
    }
    let tv64 = TypedValues::Int64(i64_vals);
    let mut enc64 = LongDeltaEncoder::new();
    let b64 = encode_values(&mut enc64, &tv64);
    let mut dec64 = LongDeltaDecoder::new();
    let rt64 = decode_values(TSDataType::Int64, &mut dec64, &b64, tv64.len());
    assert_typed_values_eq(&rt64, &tv64, "LongDelta multi-block & i64::MIN/MAX");

    // 3. Explicit precision FloatTs2DiffEncoder (e.g. max_point_number = 2)
    let fvals = TypedValues::Float(vec![12.34, 12.35, 12.36, -0.5, f32::NAN, f32::INFINITY]);
    let mut fenc = FloatTs2DiffEncoder::with_precision(2);
    let fb = encode_values(&mut fenc, &fvals);
    let mut fdec = FloatTs2DiffDecoder::new_ts2diff();
    let frt = decode_values(TSDataType::Float, &mut fdec, &fb, fvals.len());
    assert_typed_values_eq(&frt, &fvals, "FloatTs2Diff with precision=2");
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_ts2diff_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(1002));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(1002));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };

    let push_case = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = make_ts2diff_encoder(dt);
        let bytes = encode_values(enc.as_mut(), &vals);
        let mut dec = make_ts2diff_decoder(dt);
        let rust_decoded = decode_values(dt, dec.as_mut(), &bytes, vals.len());
        if !matches!(dt, TSDataType::Float | TSDataType::Double) {
            assert_typed_values_eq(&rust_decoded, &vals, "ts2diff lossless self-roundtrip");
        }

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "TS_2DIFF",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, rust_decoded));
    };

    // 167 × 6 = 1002 random groups across all 6 TS_2DIFF-supported TSDataTypes (including >258 multi-block!)
    let i32_strat = prop_oneof![
        4 => vec(-1_000_000i32..=1_000_000i32, 0..180),
        2 => vec(any::<i32>(), 0..300),
        1 => (-10_000i32..10_000i32, -50i32..50i32, 0..200usize)
            .prop_map(|(base, step, n)| (0..n).map(|i| base + (i as i32) * step).collect()),
    ];
    make_runner(167)
        .run(&i32_strat, |v| {
            push_case("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    let date_strat = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner(167)
        .run(&vec(date_strat, 0..160), |v| {
            push_case("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    let i64_strat = prop_oneof![
        4 => vec(-10_000_000_000i64..=10_000_000_000i64, 0..180),
        2 => vec(any::<i64>(), 0..300),
        1 => (1_700_000_000_000i64..1_700_001_000_000i64, 1i64..5000i64, 0..200usize)
            .prop_map(|(base, step, n)| (0..n).map(|i| base + (i as i64) * step).collect()),
    ];
    make_runner(167)
        .run(&i64_strat, |v| {
            push_case("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner(167)
        .run(&i64_strat, |v| {
            push_case("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    let f32_strat = prop_oneof![
        5 => -1_000_000.0f32..1_000_000.0f32,
        2 => any::<f32>(),
        1 => Just(-0.5f32),
        1 => Just(50_000_000.0f32),
        1 => Just(f32::NAN),
        1 => Just(f32::INFINITY),
        1 => Just(f32::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f32_strat, 0..160), |v| {
            push_case("FLOAT", TSDataType::Float, TypedValues::Float(v));
            Ok(())
        })
        .unwrap();

    let f64_strat = prop_oneof![
        5 => -1_000_000.0f64..1_000_000.0f64,
        2 => any::<f64>(),
        1 => Just(-0.5f64),
        1 => Just(1.0e18f64),
        1 => Just(f64::NAN),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f64_strat, 0..160), |v| {
            push_case("DOUBLE", TSDataType::Double, TypedValues::Double(v));
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 1002);
    run_java_decode_batch(&jar_path, "ts2diff", &batch, &expected);
}

fn make_gorilla_v2_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntGorillaEncoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongGorillaEncoder::new()),
        TSDataType::Float => Box::new(SinglePrecisionEncoderV2::new()),
        TSDataType::Double => Box::new(DoublePrecisionEncoderV2::new()),
        other => panic!("GORILLA V2 does not support {other:?}"),
    }
}

fn make_gorilla_v2_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntGorillaDecoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongGorillaDecoder::new()),
        TSDataType::Float => Box::new(SinglePrecisionDecoderV2::new()),
        TSDataType::Double => Box::new(DoublePrecisionDecoderV2::new()),
        other => panic!("GORILLA V2 does not support {other:?}"),
    }
}

#[test]
fn golden_gorilla_v2_and_v1_bidirectional_all_supported_types() {
    const GORILLA_V2_TYPES: [(&str, TSDataType); 6] = [
        ("INT32", TSDataType::Int32),
        ("DATE", TSDataType::Date),
        ("INT64", TSDataType::Int64),
        ("TIMESTAMP", TSDataType::Timestamp),
        ("FLOAT", TSDataType::Float),
        ("DOUBLE", TSDataType::Double),
    ];

    let dir = golden_encoding_dir();
    let mut verified = 0usize;

    for (type_name, dt) in GORILLA_V2_TYPES {
        for case_name in CASES {
            let stem = format!("{type_name}_GORILLA_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            // 1. Rust encode == Java .bin byte-for-byte
            let mut enc = make_gorilla_v2_encoder(dt);
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust GorillaV2 Encoder bytes != Java .bin for {stem}"
            );

            // 2. Rust decode(.bin) == .json (note in-band sentinel in boundary cases truncates early)
            let mut dec = make_gorilla_v2_decoder(dt);
            let no_inband_sentinel = expected_decoded.len() == input_values.len();
            let decoded = decode_values_with_limit(
                dt,
                dec.as_mut(),
                &bin_bytes,
                input_values.len(),
                no_inband_sentinel,
            );
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }

    // Also verify all 10 GORILLA_V1 golden files (FLOAT & DOUBLE)
    for (type_name, dt) in [("FLOAT", TSDataType::Float), ("DOUBLE", TSDataType::Double)] {
        for case_name in CASES {
            let stem = format!("{type_name}_GORILLA_V1_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            let mut enc: Box<dyn Encoder> = match dt {
                TSDataType::Float => Box::new(SinglePrecisionEncoderV1::new()),
                TSDataType::Double => Box::new(DoublePrecisionEncoderV1::new()),
                _ => unreachable!(),
            };
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust GorillaV1 Encoder bytes != Java .bin for {stem}"
            );

            let mut dec: Box<dyn Decoder> = match dt {
                TSDataType::Float => Box::new(SinglePrecisionDecoderV1::new()),
                TSDataType::Double => Box::new(DoublePrecisionDecoderV1::new()),
                _ => unreachable!(),
            };
            let is_clean = case_name != "boundary";
            let decoded = decode_values_with_limit(
                dt,
                dec.as_mut(),
                &bin_bytes,
                input_values.len(),
                is_clean,
            );
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }

    assert_eq!(verified, 40);
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_gorilla_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(1402));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(1402));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };

    let push_v2_case = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = make_gorilla_v2_encoder(dt);
        let bytes = encode_values(enc.as_mut(), &vals);
        let mut dec = make_gorilla_v2_decoder(dt);
        let rust_decoded = decode_values(dt, dec.as_mut(), &bytes, vals.len());
        assert_typed_values_eq(&rust_decoded, &vals, "gorilla v2 lossless self-roundtrip");

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "GORILLA",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, vals));
    };

    // Exclude Gorilla ending sentinels (i32::MIN, i64::MIN, NaN) from mid-stream random values
    let i32_strat = any::<i32>().prop_map(|v| if v == i32::MIN { i32::MIN + 1 } else { v });
    make_runner(167)
        .run(&vec(i32_strat, 0..96), |v| {
            push_v2_case("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    let date_strat = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner(167)
        .run(&vec(date_strat, 0..64), |v| {
            push_v2_case("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    let i64_strat = any::<i64>().prop_map(|v| if v == i64::MIN { i64::MIN + 1 } else { v });
    make_runner(167)
        .run(&vec(i64_strat.clone(), 0..96), |v| {
            push_v2_case("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner(167)
        .run(&vec(i64_strat, 0..96), |v| {
            push_v2_case("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    let f32_non_nan = prop_oneof![
        8 => any::<f32>().prop_filter("non-NaN", |x| !x.is_nan()),
        1 => Just(0.0f32),
        1 => Just(-0.0f32),
        1 => Just(f32::INFINITY),
        1 => Just(f32::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f32_non_nan.clone(), 0..96), |v| {
            push_v2_case("FLOAT", TSDataType::Float, TypedValues::Float(v));
            Ok(())
        })
        .unwrap();

    let f64_non_nan = prop_oneof![
        8 => any::<f64>().prop_filter("non-NaN", |x| !x.is_nan()),
        1 => Just(0.0f64),
        1 => Just(-0.0f64),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f64_non_nan.clone(), 0..96), |v| {
            push_v2_case("DOUBLE", TSDataType::Double, TypedValues::Double(v));
            Ok(())
        })
        .unwrap();

    // Also run 400 Gorilla V1 cases (200 FLOAT + 200 DOUBLE) through Java
    make_runner(200)
        .run(&vec(f32_non_nan, 0..64), |v| {
            let vals = TypedValues::Float(v);
            let mut enc = SinglePrecisionEncoderV1::new();
            let bytes = encode_values(&mut enc, &vals);
            let mut dec = SinglePrecisionDecoderV1::new();
            let rust_rt = decode_values(TSDataType::Float, &mut dec, &bytes, vals.len());
            assert_typed_values_eq(&rust_rt, &vals, "gorilla v1 f32 self-roundtrip");
            batch_items.borrow_mut().push(json!({
                "type": "FLOAT",
                "encoding": "GORILLA_V1",
                "count": vals.len(),
                "hex": encode_hex(&bytes),
            }));
            expected_list.borrow_mut().push((TSDataType::Float, vals));
            Ok(())
        })
        .unwrap();

    make_runner(200)
        .run(&vec(f64_non_nan, 0..64), |v| {
            let vals = TypedValues::Double(v);
            let mut enc = DoublePrecisionEncoderV1::new();
            let bytes = encode_values(&mut enc, &vals);
            let mut dec = DoublePrecisionDecoderV1::new();
            let rust_rt = decode_values(TSDataType::Double, &mut dec, &bytes, vals.len());
            assert_typed_values_eq(&rust_rt, &vals, "gorilla v1 f64 self-roundtrip");
            batch_items.borrow_mut().push(json!({
                "type": "DOUBLE",
                "encoding": "GORILLA_V1",
                "count": vals.len(),
                "hex": encode_hex(&bytes),
            }));
            expected_list.borrow_mut().push((TSDataType::Double, vals));
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 1402);
    run_java_decode_batch(&jar_path, "gorilla", &batch, &expected);
}

fn make_zigzag_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntZigzagEncoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongZigzagEncoder::new()),
        other => panic!("ZIGZAG does not support {other:?}"),
    }
}

fn make_zigzag_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntZigzagDecoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongZigzagDecoder::new()),
        other => panic!("ZIGZAG does not support {other:?}"),
    }
}

fn make_chimp_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntChimpEncoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongChimpEncoder::new()),
        TSDataType::Float => Box::new(SinglePrecisionChimpEncoder::new()),
        TSDataType::Double => Box::new(DoublePrecisionChimpEncoder::new()),
        other => panic!("CHIMP does not support {other:?}"),
    }
}

fn make_chimp_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntChimpDecoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongChimpDecoder::new()),
        TSDataType::Float => Box::new(SinglePrecisionChimpDecoder::new()),
        TSDataType::Double => Box::new(DoublePrecisionChimpDecoder::new()),
        other => panic!("CHIMP does not support {other:?}"),
    }
}

#[test]
fn golden_zigzag_and_chimp_bidirectional_all_supported_types() {
    const ZIGZAG_TYPES: [(&str, TSDataType); 4] = [
        ("INT32", TSDataType::Int32),
        ("DATE", TSDataType::Date),
        ("INT64", TSDataType::Int64),
        ("TIMESTAMP", TSDataType::Timestamp),
    ];
    const CHIMP_TYPES: [(&str, TSDataType); 6] = [
        ("INT32", TSDataType::Int32),
        ("DATE", TSDataType::Date),
        ("INT64", TSDataType::Int64),
        ("TIMESTAMP", TSDataType::Timestamp),
        ("FLOAT", TSDataType::Float),
        ("DOUBLE", TSDataType::Double),
    ];

    let dir = golden_encoding_dir();
    let mut verified = 0usize;

    for (type_name, dt) in ZIGZAG_TYPES {
        for case_name in CASES {
            let stem = format!("{type_name}_ZIGZAG_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            let mut enc = make_zigzag_encoder(dt);
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust ZigzagEncoder bytes != Java .bin for {stem}"
            );

            let mut dec = make_zigzag_decoder(dt);
            let decoded = decode_values(dt, dec.as_mut(), &bin_bytes, expected_decoded.len());
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }

    for (type_name, dt) in CHIMP_TYPES {
        for case_name in CASES {
            let stem = format!("{type_name}_CHIMP_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            let mut enc = make_chimp_encoder(dt);
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust ChimpEncoder bytes != Java .bin for {stem}"
            );

            let mut dec = make_chimp_decoder(dt);
            let no_inband_sentinel = expected_decoded.len() == input_values.len();
            let decoded = decode_values_with_limit(
                dt,
                dec.as_mut(),
                &bin_bytes,
                input_values.len(),
                no_inband_sentinel,
            );
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }

    assert_eq!(verified, 50);
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_zigzag_and_chimp_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(2002));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(2002));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };

    // 1. ZIGZAG: 250 × 4 = 1000 random groups (full i32/i64 range including MIN/MAX)
    let push_zigzag = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = make_zigzag_encoder(dt);
        let bytes = encode_values(enc.as_mut(), &vals);
        let mut dec = make_zigzag_decoder(dt);
        let rust_rt = decode_values(dt, dec.as_mut(), &bytes, vals.len());
        assert_typed_values_eq(&rust_rt, &vals, "zigzag lossless self-roundtrip");

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "ZIGZAG",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, vals));
    };

    make_runner(250)
        .run(&vec(any::<i32>(), 0..96), |v| {
            push_zigzag("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    let date_strat = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner(250)
        .run(&vec(date_strat.clone(), 0..64), |v| {
            push_zigzag("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    make_runner(250)
        .run(&vec(any::<i64>(), 0..96), |v| {
            push_zigzag("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner(250)
        .run(&vec(any::<i64>(), 0..96), |v| {
            push_zigzag("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    // 2. CHIMP: 167 × 6 = 1002 random groups (including >128 ring-buffer wraparound)
    let push_chimp = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = make_chimp_encoder(dt);
        let bytes = encode_values(enc.as_mut(), &vals);
        let mut dec = make_chimp_decoder(dt);
        let rust_rt = decode_values(dt, dec.as_mut(), &bytes, vals.len());
        assert_typed_values_eq(&rust_rt, &vals, "chimp lossless self-roundtrip");

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "CHIMP",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, vals));
    };

    let i32_non_min = any::<i32>().prop_map(|v| if v == i32::MIN { i32::MIN + 1 } else { v });
    make_runner(167)
        .run(&vec(i32_non_min, 0..200), |v| {
            push_chimp("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    make_runner(167)
        .run(&vec(date_strat, 0..160), |v| {
            push_chimp("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    let i64_non_min = any::<i64>().prop_map(|v| if v == i64::MIN { i64::MIN + 1 } else { v });
    make_runner(167)
        .run(&vec(i64_non_min.clone(), 0..200), |v| {
            push_chimp("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner(167)
        .run(&vec(i64_non_min, 0..200), |v| {
            push_chimp("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    let f32_non_nan = prop_oneof![
        8 => any::<f32>().prop_filter("non-NaN", |x| !x.is_nan()),
        2 => (-1000i32..1000i32).prop_map(|k| (k as f32) * 0.25),
        1 => Just(0.0f32),
        1 => Just(-0.0f32),
        1 => Just(f32::INFINITY),
        1 => Just(f32::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f32_non_nan, 0..200), |v| {
            push_chimp("FLOAT", TSDataType::Float, TypedValues::Float(v));
            Ok(())
        })
        .unwrap();

    let f64_non_nan = prop_oneof![
        8 => any::<f64>().prop_filter("non-NaN", |x| !x.is_nan()),
        2 => (-1000i32..1000i32).prop_map(|k| (k as f64) * 0.1),
        1 => Just(0.0f64),
        1 => Just(-0.0f64),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f64_non_nan, 0..200), |v| {
            push_chimp("DOUBLE", TSDataType::Double, TypedValues::Double(v));
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 2002);
    run_java_decode_batch(&jar_path, "zigzag_chimp", &batch, &expected);
}

fn make_sprintz_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntSprintzEncoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongSprintzEncoder::new()),
        TSDataType::Float => Box::new(FloatSprintzEncoder::new()),
        TSDataType::Double => Box::new(DoubleSprintzEncoder::new()),
        other => panic!("SPRINTZ does not support {other:?}"),
    }
}

fn make_sprintz_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntSprintzDecoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongSprintzDecoder::new()),
        TSDataType::Float => Box::new(FloatSprintzDecoder::new()),
        TSDataType::Double => Box::new(DoubleSprintzDecoder::new()),
        other => panic!("SPRINTZ does not support {other:?}"),
    }
}

fn make_rlbe_encoder(dt: TSDataType) -> Box<dyn Encoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntRlbeEncoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongRlbeEncoder::new()),
        TSDataType::Float => Box::new(FloatRlbeEncoder::new()),
        TSDataType::Double => Box::new(DoubleRlbeEncoder::new()),
        other => panic!("RLBE does not support {other:?}"),
    }
}

fn make_rlbe_decoder(dt: TSDataType) -> Box<dyn Decoder> {
    match dt {
        TSDataType::Int32 | TSDataType::Date => Box::new(IntRlbeDecoder::new()),
        TSDataType::Int64 | TSDataType::Timestamp => Box::new(LongRlbeDecoder::new()),
        TSDataType::Float => Box::new(FloatRlbeDecoder::new()),
        TSDataType::Double => Box::new(DoubleRlbeDecoder::new()),
        other => panic!("RLBE does not support {other:?}"),
    }
}

#[test]
fn golden_sprintz_and_rlbe_bidirectional_all_supported_types() {
    const TYPES: [(&str, TSDataType); 6] = [
        ("INT32", TSDataType::Int32),
        ("DATE", TSDataType::Date),
        ("INT64", TSDataType::Int64),
        ("TIMESTAMP", TSDataType::Timestamp),
        ("FLOAT", TSDataType::Float),
        ("DOUBLE", TSDataType::Double),
    ];

    let dir = golden_encoding_dir();
    let mut verified = 0usize;

    for (type_name, dt) in TYPES {
        for case_name in CASES {
            // 1. SPRINTZ
            let stem = format!("{type_name}_SPRINTZ_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            let mut enc = make_sprintz_encoder(dt);
            let rust_bytes = encode_values(enc.as_mut(), &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust SprintzEncoder bytes != Java .bin for {stem}"
            );

            let mut dec = make_sprintz_decoder(dt);
            let decoded = decode_values(dt, dec.as_mut(), &bin_bytes, expected_decoded.len());
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;

            // 2. RLBE
            let rlbe_stem = format!("{type_name}_RLBE_{case_name}");
            let rlbe_bin = std::fs::read(dir.join(format!("{rlbe_stem}.bin")))
                .unwrap_or_else(|e| panic!("read {rlbe_stem}.bin: {e}"));
            let rlbe_json: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{rlbe_stem}.json")))
                    .unwrap_or_else(|e| panic!("read {rlbe_stem}.json: {e}")),
            )
            .unwrap();
            let (rin_arr, rdec_arr) = extract_golden_arrays(&rlbe_json);
            let rinput = parse_typed_json(dt, rin_arr);
            let rexpected = parse_typed_json(dt, rdec_arr);

            let mut renc = make_rlbe_encoder(dt);
            let rrust_bytes = encode_values(renc.as_mut(), &rinput);
            assert_eq!(
                rrust_bytes, rlbe_bin,
                "Rust RlbeEncoder bytes != Java .bin for {rlbe_stem}"
            );

            let mut rdec = make_rlbe_decoder(dt);
            let rdecoded = decode_values(dt, rdec.as_mut(), &rlbe_bin, rexpected.len());
            assert_typed_values_eq(&rdecoded, &rexpected, &rlbe_stem);
            verified += 1;
        }
    }

    assert_eq!(verified, 60);
}

#[test]
fn sprintz_and_rlbe_multiblock_edge_cases() {
    // 1. Sprintz exact multiples of 9 (9, 18) + >16 groups (150 items) + Delta scheme
    for len in [9usize, 18, 150] {
        let seq: Vec<i32> = (0..len).map(|i| 1000 + (i as i32) * 7).collect();
        let tv = TypedValues::Int32(seq);
        for scheme in [SprintzPredictScheme::Fire, SprintzPredictScheme::Delta] {
            let mut enc = IntSprintzEncoder::with_scheme(scheme);
            let bytes = encode_values(&mut enc, &tv);
            let mut dec = IntSprintzDecoder::with_scheme(scheme);
            let rt = decode_values(TSDataType::Int32, &mut dec, &bytes, len);
            assert_typed_values_eq(&rt, &tv, "IntSprintz exact/multi-group");
        }
    }

    // 2. RLBE multi-block (> 10_000 items) + extreme i32::MIN/MAX and i64::MIN/MAX
    let mut rlbe_i32 = vec![i32::MIN, i32::MAX, 0, -1, 1, i32::MIN];
    for i in 0..10_050i32 {
        rlbe_i32.push(i * 3 - 5000);
    }
    let tv_rlbe32 = TypedValues::Int32(rlbe_i32);
    let mut renc32 = IntRlbeEncoder::new();
    let rb32 = encode_values(&mut renc32, &tv_rlbe32);
    let mut rdec32 = IntRlbeDecoder::new();
    let rrt32 = decode_values(TSDataType::Int32, &mut rdec32, &rb32, tv_rlbe32.len());
    assert_typed_values_eq(&rrt32, &tv_rlbe32, "IntRlbe >10000 multi-block & MIN/MAX");

    let rlbe_i64 = TypedValues::Int64(vec![i64::MIN, i64::MAX, 0, -1, 1, i64::MAX, i64::MIN]);
    let mut renc64 = LongRlbeEncoder::new();
    let rb64 = encode_values(&mut renc64, &rlbe_i64);
    let mut rdec64 = LongRlbeDecoder::new();
    let rrt64 = decode_values(TSDataType::Int64, &mut rdec64, &rb64, rlbe_i64.len());
    assert_typed_values_eq(&rrt64, &rlbe_i64, "LongRlbe MIN/MAX");
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_sprintz_and_rlbe_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(2004));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(2004));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };

    // Helper ensuring non-empty Sprintz length is not an exact multiple of 9 (avoids Java SprintzDecoder.hasNext < 8 bug)
    let non_mult9_len =
        |max_len: usize| (0..max_len).prop_map(|n| if n > 0 && n % 9 == 0 { n + 1 } else { n });

    let push_sprintz =
        |type_name: &str, dt: TSDataType, vals: TypedValues, check_lossless: bool| {
            let mut enc = make_sprintz_encoder(dt);
            let bytes = encode_values(enc.as_mut(), &vals);
            let mut dec = make_sprintz_decoder(dt);
            let rust_decoded = decode_values(dt, dec.as_mut(), &bytes, vals.len());
            if check_lossless {
                assert_typed_values_eq(&rust_decoded, &vals, "sprintz lossless domain");
            }

            batch_items.borrow_mut().push(json!({
                "type": type_name,
                "encoding": "SPRINTZ",
                "count": vals.len(),
                "hex": encode_hex(&bytes),
            }));
            expected_list.borrow_mut().push((dt, rust_decoded));
        };

    // 1. SPRINTZ: 167 × 6 = 1002 random groups
    make_runner(167)
        .run(
            &non_mult9_len(160).prop_flat_map(|n| vec(-50_000_000i32..=50_000_000i32, n)),
            |v| {
                push_sprintz("INT32", TSDataType::Int32, TypedValues::Int32(v), true);
                Ok(())
            },
        )
        .unwrap();

    let date_strat = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner(167)
        .run(
            &non_mult9_len(80).prop_flat_map(move |n| vec(date_strat.clone(), n)),
            |v| {
                push_sprintz("DATE", TSDataType::Date, TypedValues::Date(v), true);
                Ok(())
            },
        )
        .unwrap();

    make_runner(167)
        .run(
            &non_mult9_len(160)
                .prop_flat_map(|n| vec(-1_000_000_000_000i64..=1_000_000_000_000i64, n)),
            |v| {
                push_sprintz("INT64", TSDataType::Int64, TypedValues::Int64(v), true);
                Ok(())
            },
        )
        .unwrap();

    make_runner(167)
        .run(
            &non_mult9_len(160)
                .prop_flat_map(|n| vec(1_600_000_000_000i64..=1_800_000_000_000i64, n)),
            |v| {
                push_sprintz(
                    "TIMESTAMP",
                    TSDataType::Timestamp,
                    TypedValues::Int64(v),
                    true,
                );
                Ok(())
            },
        )
        .unwrap();

    make_runner(167)
        .run(
            &non_mult9_len(80).prop_flat_map(|n| vec(0.001f32..100_000.0f32, n)),
            |v| {
                push_sprintz("FLOAT", TSDataType::Float, TypedValues::Float(v), false);
                Ok(())
            },
        )
        .unwrap();

    make_runner(167)
        .run(
            &non_mult9_len(80).prop_flat_map(|n| vec(0.001f64..100_000.0f64, n)),
            |v| {
                push_sprintz("DOUBLE", TSDataType::Double, TypedValues::Double(v), false);
                Ok(())
            },
        )
        .unwrap();

    // 2. RLBE: 167 × 6 = 1002 random groups (full lossless range including MIN/MAX/NaN/Inf!)
    let push_rlbe = |type_name: &str, dt: TSDataType, vals: TypedValues| {
        let mut enc = make_rlbe_encoder(dt);
        let bytes = encode_values(enc.as_mut(), &vals);
        let mut dec = make_rlbe_decoder(dt);
        let rust_rt = decode_values(dt, dec.as_mut(), &bytes, vals.len());
        assert_typed_values_eq(&rust_rt, &vals, "rlbe lossless self-roundtrip");

        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "RLBE",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, vals));
    };

    make_runner(167)
        .run(&vec(any::<i32>(), 0..96), |v| {
            push_rlbe("INT32", TSDataType::Int32, TypedValues::Int32(v));
            Ok(())
        })
        .unwrap();

    let date_strat2 = (1000i32..=9999i32, 1i32..=12i32, 1i32..=28i32)
        .prop_map(|(y, m, d)| y * 10000 + m * 100 + d);
    make_runner(167)
        .run(&vec(date_strat2, 0..64), |v| {
            push_rlbe("DATE", TSDataType::Date, TypedValues::Date(v));
            Ok(())
        })
        .unwrap();

    make_runner(167)
        .run(&vec(any::<i64>(), 0..96), |v| {
            push_rlbe("INT64", TSDataType::Int64, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    make_runner(167)
        .run(&vec(any::<i64>(), 0..96), |v| {
            push_rlbe("TIMESTAMP", TSDataType::Timestamp, TypedValues::Int64(v));
            Ok(())
        })
        .unwrap();

    let f32_all = prop_oneof![
        8 => any::<f32>(),
        1 => Just(0.0f32),
        1 => Just(-0.0f32),
        1 => Just(f32::NAN),
        1 => Just(f32::INFINITY),
        1 => Just(f32::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f32_all, 0..96), |v| {
            push_rlbe("FLOAT", TSDataType::Float, TypedValues::Float(v));
            Ok(())
        })
        .unwrap();

    let f64_all = prop_oneof![
        8 => any::<f64>(),
        1 => Just(0.0f64),
        1 => Just(-0.0f64),
        1 => Just(f64::NAN),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner(167)
        .run(&vec(f64_all, 0..96), |v| {
            push_rlbe("DOUBLE", TSDataType::Double, TypedValues::Double(v));
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 2004);
    run_java_decode_batch(&jar_path, "sprintz_rlbe", &batch, &expected);
}

#[test]
fn golden_dictionary_bidirectional_text_and_string() {
    let dir = golden_encoding_dir();
    let mut verified = 0usize;
    for (type_name, dt) in [("TEXT", TSDataType::Text), ("STRING", TSDataType::String)] {
        for case_name in CASES {
            let stem = format!("{type_name}_DICTIONARY_{case_name}");
            let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
                .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
            let json_val: Value = serde_json::from_slice(
                &std::fs::read(dir.join(format!("{stem}.json")))
                    .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
            )
            .unwrap();
            let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
            let input_values = parse_typed_json(dt, in_arr);
            let expected_decoded = parse_typed_json(dt, dec_arr);

            let mut enc = DictionaryEncoder::new();
            let rust_bytes = encode_values(&mut enc, &input_values);
            assert_eq!(
                rust_bytes, bin_bytes,
                "Rust DictionaryEncoder bytes != Java .bin for {stem}"
            );

            let mut dec = DictionaryDecoder::new();
            let decoded = decode_values(dt, &mut dec, &bin_bytes, expected_decoded.len());
            assert_typed_values_eq(&decoded, &expected_decoded, &stem);
            verified += 1;
        }
    }
    assert_eq!(verified, 10);
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_dictionary_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(1000));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(1000));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };
    let push = |type_name: &str, dt: TSDataType, strs: Vec<String>| {
        let vals = TypedValues::Binary(strs.iter().map(|s| Binary::from_str_utf8(s)).collect());
        let mut enc = DictionaryEncoder::new();
        let bytes = encode_values(&mut enc, &vals);
        let mut dec = DictionaryDecoder::new();
        let rt = decode_values(dt, &mut dec, &bytes, vals.len());
        assert_typed_values_eq(&rt, &vals, "dictionary self-roundtrip");
        batch_items.borrow_mut().push(json!({
            "type": type_name,
            "encoding": "DICTIONARY",
            "count": vals.len(),
            "hex": encode_hex(&bytes),
        }));
        expected_list.borrow_mut().push((dt, vals));
    };

    let str_strat = prop_oneof![
        6 => prop::sample::select(vec![
            "dev_01".to_string(), "dev_02".to_string(), "".to_string(),
            "sensor_temp".to_string(), "中文标签".to_string()
        ]),
        3 => "[a-zA-Z0-9_中文🚀]{0,24}",
    ];
    make_runner(500)
        .run(&vec(str_strat.clone(), 0..120), |v| {
            push("TEXT", TSDataType::Text, v);
            Ok(())
        })
        .unwrap();
    make_runner(500)
        .run(&vec(str_strat, 0..120), |v| {
            push("STRING", TSDataType::String, v);
            Ok(())
        })
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 1000);
    run_java_decode_batch(&jar_path, "dictionary", &batch, &expected);
}

#[test]
fn golden_camel_bidirectional_double() {
    let dir = golden_encoding_dir();
    let dt = TSDataType::Double;
    let mut verified = 0usize;

    for case_name in CASES {
        let stem = format!("DOUBLE_CAMEL_{case_name}");
        let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin")))
            .unwrap_or_else(|e| panic!("read {stem}.bin: {e}"));
        let json_val: Value = serde_json::from_slice(
            &std::fs::read(dir.join(format!("{stem}.json")))
                .unwrap_or_else(|e| panic!("read {stem}.json: {e}")),
        )
        .unwrap();
        let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
        let input_values = parse_typed_json(dt, in_arr);
        let expected_decoded = parse_typed_json(dt, dec_arr);

        let mut enc = CamelEncoder::new();
        let rust_bytes = encode_values(&mut enc, &input_values);
        assert_eq!(
            rust_bytes, bin_bytes,
            "Rust CamelEncoder bytes != Java .bin for {stem}"
        );

        let mut dec = CamelDecoder::new();
        let decoded = decode_values(dt, &mut dec, &bin_bytes, expected_decoded.len());
        assert_typed_values_eq(&decoded, &expected_decoded, &stem);
        verified += 1;
    }

    assert_eq!(verified, 5);
}

#[test]
fn regular_encoder_decoder_roundtrip_and_missing_points() {
    // 1. IntRegular: empty, single, regular step, missing points, multi-block (>128)
    let int_cases: Vec<Vec<i32>> = vec![
        vec![],
        vec![42],
        (0..20).map(|i| 100 + i * 5).collect(),
        vec![10, 20, 30, 50, 60, 90, 100], // step=10 with missing points at 40, 70, 80
        (0..300)
            .filter(|i| i % 7 != 3 && i % 11 != 5)
            .map(|i| -1000 + i * 3)
            .collect(),
    ];
    for (idx, seq) in int_cases.into_iter().enumerate() {
        let vals = TypedValues::Int32(seq);
        let mut enc = IntRegularEncoder::new();
        let bytes = encode_values(&mut enc, &vals);
        let mut dec = IntRegularDecoder::new();
        let rt = decode_values(TSDataType::Int32, &mut dec, &bytes, vals.len());
        assert_typed_values_eq(&rt, &vals, &format!("IntRegular case {idx}"));
    }

    // 2. LongRegular: empty, single, regular step, missing points, multi-block (>128)
    let long_cases: Vec<Vec<i64>> = vec![
        vec![],
        vec![1_700_000_000_000],
        (0..50).map(|i| 1_700_000_000_000 + i * 1000).collect(),
        vec![1000, 2000, 4000, 5000, 8000, 9000],
        (0..280)
            .filter(|i| i % 9 != 4)
            .map(|i| 1_600_000_000_000 + i * 500)
            .collect(),
    ];
    for (idx, seq) in long_cases.into_iter().enumerate() {
        let vals = TypedValues::Int64(seq);
        let mut enc = LongRegularEncoder::new();
        let bytes = encode_values(&mut enc, &vals);
        let mut dec = LongRegularDecoder::new();
        let rt = decode_values(TSDataType::Int64, &mut dec, &bytes, vals.len());
        assert_typed_values_eq(&rt, &vals, &format!("LongRegular case {idx}"));
    }

    // 3. Duplicate non-constant values with missing=true must return Encoding error instead of panicking on /0
    let mut bad_enc = IntRegularEncoder::new();
    let mut out = Vec::new();
    bad_enc.encode_i32(10, &mut out).unwrap();
    bad_enc.encode_i32(20, &mut out).unwrap();
    bad_enc.encode_i32(20, &mut out).unwrap();
    assert!(bad_enc.flush(&mut out).is_err());
}

#[cfg(feature = "java-compat")]
#[test]
fn proptest_1000_groups_camel_and_regular_decoded_by_java() {
    use std::cell::RefCell;

    use proptest::collection::vec;
    use proptest::prelude::*;
    use proptest::test_runner::{Config, TestRunner};
    use serde_json::json;

    let jar_path = java_harness_jar_path();
    let batch_items: RefCell<Vec<Value>> = RefCell::new(Vec::with_capacity(1400));
    let expected_list: RefCell<Vec<(TSDataType, TypedValues)>> =
        RefCell::new(Vec::with_capacity(1400));

    let make_runner = |cases: u32| {
        TestRunner::new(Config {
            cases,
            failure_persistence: None,
            ..Config::default()
        })
    };

    // 1. CAMEL: 1000 random DOUBLE groups (500 lossless decimal/boundary + 500 arbitrary non-NaN f64)
    let decimal_f64 = prop_oneof![
        5 => (-1_000_000i64..1_000_000i64, 0u32..=4u32)
            .prop_map(|(m, s)| (m as f64) / 10f64.powi(s as i32)),
        2 => (-10_000i32..10_000i32).prop_map(|k| (k as f64) * 0.125),
        1 => Just(0.0f64),
        1 => Just(-0.0f64),
        1 => Just(f64::INFINITY),
        1 => Just(f64::NEG_INFINITY),
    ];
    make_runner(500)
        .run(&vec(decimal_f64, 0..120), |v| {
            let vals = TypedValues::Double(v);
            let mut enc = CamelEncoder::new();
            let bytes = encode_values(&mut enc, &vals);
            let mut dec = CamelDecoder::new();
            let rt = decode_values(TSDataType::Double, &mut dec, &bytes, vals.len());
            assert_typed_values_eq(&rt, &vals, "camel decimal lossless self-roundtrip");
            batch_items.borrow_mut().push(json!({
                "type": "DOUBLE",
                "encoding": "CAMEL",
                "count": vals.len(),
                "hex": encode_hex(&bytes),
            }));
            expected_list.borrow_mut().push((TSDataType::Double, rt));
            Ok(())
        })
        .unwrap();

    let arb_f64 = any::<f64>().prop_filter("non-NaN", |x| !x.is_nan());
    make_runner(500)
        .run(&vec(arb_f64, 0..120), |v| {
            let vals = TypedValues::Double(v);
            let mut enc = CamelEncoder::new();
            let bytes = encode_values(&mut enc, &vals);
            let mut dec = CamelDecoder::new();
            let rt = decode_values(TSDataType::Double, &mut dec, &bytes, vals.len());
            batch_items.borrow_mut().push(json!({
                "type": "DOUBLE",
                "encoding": "CAMEL",
                "count": rt.len(),
                "hex": encode_hex(&bytes),
            }));
            expected_list.borrow_mut().push((TSDataType::Double, rt));
            Ok(())
        })
        .unwrap();

    // 2. REGULAR: 4 × 100 = 400 random monotonic grid groups (with missing grid points & >128 multi-block)
    // Note: To ensure minDelta equals the true grid step in every 128-element block, keep consecutive
    // gap multiplier == 1 at least once per block by inserting pairs of adjacent grid points.
    let regular_grid_offsets = vec(1u8..=3u8, 0..180).prop_map(|gaps| {
        let mut offsets = Vec::with_capacity(gaps.len() + 2);
        let mut cur = 0i64;
        for (idx, g) in gaps.into_iter().enumerate() {
            offsets.push(cur);
            // Force unit step at block starts so every 128-point block observes the true unit delta
            let step = if idx % 64 == 0 { 1 } else { g as i64 };
            cur += step;
        }
        offsets
    });

    make_runner(100)
        .run(
            &(
                -100_000i32..100_000i32,
                1i32..500i32,
                regular_grid_offsets.clone(),
            ),
            |(base, step, offs)| {
                let seq: Vec<i32> = offs.iter().map(|&o| base + (o as i32) * step).collect();
                let vals = TypedValues::Int32(seq);
                let mut enc = IntRegularEncoder::new();
                let bytes = encode_values(&mut enc, &vals);
                let mut dec = IntRegularDecoder::new();
                let rt = decode_values(TSDataType::Int32, &mut dec, &bytes, vals.len());
                assert_typed_values_eq(&rt, &vals, "IntRegular self-roundtrip");
                batch_items.borrow_mut().push(json!({
                    "type": "INT32",
                    "encoding": "REGULAR",
                    "count": vals.len(),
                    "hex": encode_hex(&bytes),
                }));
                expected_list.borrow_mut().push((TSDataType::Int32, vals));
                Ok(())
            },
        )
        .unwrap();

    // Valid YYYYMMDD dates on fixed 1-day step within a single 28-day month or synthetic valid dates?
    // Note TSDataType::Date in DecodeBatchCmd formats ints via DateUtils.parseIntToLocalDate!
    // Wait: let's check how DecodeBatchCmd formats DATE! If DATE requires valid YYYYMMDD ints,
    // a fixed integer step of 1 inside days 1..=28 of a single month (up to 28 items) is always valid YYYYMMDD!
    let date_grid = (
        1970i32..=2099i32,
        1i32..=12i32,
        vec(prop::bool::weighted(0.8), 0..26),
    )
        .prop_map(|(y, m, mask)| {
            let mut days = Vec::new();
            // Always include day 1 and day 2 when non-empty so min_delta == 1
            if !mask.is_empty() {
                days.push(y * 10000 + m * 100 + 1);
                if mask.len() >= 2 {
                    days.push(y * 10000 + m * 100 + 2);
                }
                for (i, &keep) in mask.iter().enumerate().skip(2) {
                    if keep {
                        days.push(y * 10000 + m * 100 + (i as i32) + 1);
                    }
                }
            }
            days
        });
    make_runner(100)
        .run(&date_grid, |seq| {
            let vals = TypedValues::Date(seq);
            let mut enc = IntRegularEncoder::new();
            let bytes = encode_values(&mut enc, &vals);
            let mut dec = IntRegularDecoder::new();
            let rt = decode_values(TSDataType::Date, &mut dec, &bytes, vals.len());
            assert_typed_values_eq(&rt, &vals, "Date Regular self-roundtrip");
            batch_items.borrow_mut().push(json!({
                "type": "DATE",
                "encoding": "REGULAR",
                "count": vals.len(),
                "hex": encode_hex(&bytes),
            }));
            expected_list.borrow_mut().push((TSDataType::Date, vals));
            Ok(())
        })
        .unwrap();

    make_runner(100)
        .run(
            &(
                -1_000_000_000i64..1_000_000_000i64,
                1i64..10_000i64,
                regular_grid_offsets.clone(),
            ),
            |(base, step, offs)| {
                let seq: Vec<i64> = offs.iter().map(|&o| base + o * step).collect();
                let vals = TypedValues::Int64(seq);
                let mut enc = LongRegularEncoder::new();
                let bytes = encode_values(&mut enc, &vals);
                let mut dec = LongRegularDecoder::new();
                let rt = decode_values(TSDataType::Int64, &mut dec, &bytes, vals.len());
                assert_typed_values_eq(&rt, &vals, "LongRegular self-roundtrip");
                batch_items.borrow_mut().push(json!({
                    "type": "INT64",
                    "encoding": "REGULAR",
                    "count": vals.len(),
                    "hex": encode_hex(&bytes),
                }));
                expected_list.borrow_mut().push((TSDataType::Int64, vals));
                Ok(())
            },
        )
        .unwrap();

    make_runner(100)
        .run(
            &(
                1_600_000_000_000i64..1_800_000_000_000i64,
                100i64..60_000i64,
                regular_grid_offsets,
            ),
            |(base, step, offs)| {
                let seq: Vec<i64> = offs.iter().map(|&o| base + o * step).collect();
                let vals = TypedValues::Int64(seq);
                let mut enc = LongRegularEncoder::new();
                let bytes = encode_values(&mut enc, &vals);
                let mut dec = LongRegularDecoder::new();
                let rt = decode_values(TSDataType::Timestamp, &mut dec, &bytes, vals.len());
                assert_typed_values_eq(&rt, &vals, "Timestamp Regular self-roundtrip");
                batch_items.borrow_mut().push(json!({
                    "type": "TIMESTAMP",
                    "encoding": "REGULAR",
                    "count": vals.len(),
                    "hex": encode_hex(&bytes),
                }));
                expected_list
                    .borrow_mut()
                    .push((TSDataType::Timestamp, vals));
                Ok(())
            },
        )
        .unwrap();

    let batch = batch_items.into_inner();
    let expected = expected_list.into_inner();
    assert_eq!(batch.len(), 1400);
    run_java_decode_batch(&jar_path, "camel_regular", &batch, &expected);
}

#[test]
fn factory_verifies_all_280_golden_pairs_and_props_and_errors() {
    use std::collections::HashMap;
    use tsfile::encoding::{
        get_decoder_by_type, get_encoder, TSEncodingBuilder, MAX_POINT_NUMBER, MAX_STRING_LENGTH,
    };
    use tsfile::TSEncoding;

    let parse_dt = |s: &str| -> TSDataType {
        match s {
            "BOOLEAN" => TSDataType::Boolean,
            "INT32" => TSDataType::Int32,
            "DATE" => TSDataType::Date,
            "INT64" => TSDataType::Int64,
            "TIMESTAMP" => TSDataType::Timestamp,
            "FLOAT" => TSDataType::Float,
            "DOUBLE" => TSDataType::Double,
            "TEXT" => TSDataType::Text,
            "STRING" => TSDataType::String,
            "BLOB" => TSDataType::Blob,
            other => panic!("unexpected golden data type: {other}"),
        }
    };

    let parse_enc = |s: &str| -> TSEncoding {
        match s {
            "PLAIN" => TSEncoding::Plain,
            "RLE" => TSEncoding::Rle,
            "TS_2DIFF" => TSEncoding::Ts2Diff,
            "GORILLA_V1" => TSEncoding::GorillaV1,
            "GORILLA" => TSEncoding::Gorilla,
            "DICTIONARY" => TSEncoding::Dictionary,
            "ZIGZAG" => TSEncoding::Zigzag,
            "CHIMP" => TSEncoding::Chimp,
            "SPRINTZ" => TSEncoding::Sprintz,
            "RLBE" => TSEncoding::Rlbe,
            "CAMEL" => TSEncoding::Camel,
            "REGULAR" => TSEncoding::Regular,
            other => panic!("unexpected golden encoding: {other}"),
        }
    };

    let dir = golden_encoding_dir();
    let mut stems: Vec<String> = std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|e| {
            let p = e.ok()?.path();
            if p.extension().and_then(|x| x.to_str()) == Some("bin") {
                Some(p.file_stem()?.to_string_lossy().into_owned())
            } else {
                None
            }
        })
        .collect();
    stems.sort();
    assert_eq!(stems.len(), 280, "expected 280 golden encoding .bin files");

    for stem in &stems {
        // Format: <TYPE>_<ENCODING>_<CASE> where <ENCODING> may contain '_' (TS_2DIFF, GORILLA_V1)
        let first_us = stem.find('_').unwrap();
        let last_us = stem.rfind('_').unwrap();
        let dt = parse_dt(&stem[..first_us]);
        let enc = parse_enc(&stem[first_us + 1..last_us]);
        let case_name = &stem[last_us + 1..];

        let bin_bytes = std::fs::read(dir.join(format!("{stem}.bin"))).unwrap();
        let json_val: Value =
            serde_json::from_slice(&std::fs::read(dir.join(format!("{stem}.json"))).unwrap())
                .unwrap();
        let (in_arr, dec_arr) = extract_golden_arrays(&json_val);
        let input_values = parse_typed_json(dt, in_arr);
        let expected_decoded = parse_typed_json(dt, dec_arr);

        let mut encoder = get_encoder(enc, dt)
            .unwrap_or_else(|e| panic!("factory get_encoder({enc:?}, {dt:?}) failed: {e}"));
        let rust_bytes = encode_values(encoder.as_mut(), &input_values);
        assert_eq!(
            rust_bytes, bin_bytes,
            "factory encoder bytes != Java .bin for {stem}"
        );

        let mut decoder = <dyn Decoder>::by_type(enc, dt)
            .unwrap_or_else(|e| panic!("factory Decoder::by_type({enc:?}, {dt:?}) failed: {e}"));
        let assert_eof = expected_decoded.len() == input_values.len()
            && !(enc == TSEncoding::GorillaV1 && case_name == "boundary");
        let decoded = decode_values_with_limit(
            dt,
            decoder.as_mut(),
            &bin_bytes,
            input_values.len(),
            assert_eof,
        );
        assert_typed_values_eq(&decoded, &expected_decoded, &format!("factory {stem}"));
    }

    // Verify TSEncodingBuilder.init_from_props behavior
    let mut ts2diff = TSEncodingBuilder::get_encoding_builder(TSEncoding::Ts2Diff).unwrap();
    assert_eq!(ts2diff.max_point_number(), 0);
    ts2diff.init_from_props(None);
    assert_eq!(ts2diff.max_point_number(), 2);
    let mut props = HashMap::new();
    props.insert(MAX_POINT_NUMBER.to_string(), "4".to_string());
    ts2diff.init_from_props(Some(&props));
    assert_eq!(ts2diff.max_point_number(), 4);
    let mut f_enc = ts2diff.get_encoder(TSDataType::Double).unwrap();
    let mut buf = Vec::new();
    f_enc.encode_f64(1.2345, &mut buf).unwrap();
    f_enc.flush(&mut buf).unwrap();
    let mut f_dec = get_decoder_by_type(TSEncoding::Ts2Diff, TSDataType::Double).unwrap();
    let mut slice = buf.as_slice();
    assert_eq!(f_dec.read_f64(&mut slice).unwrap(), 1.2345);

    props.insert(MAX_POINT_NUMBER.to_string(), "-3".to_string());
    ts2diff.init_from_props(Some(&props));
    assert_eq!(ts2diff.max_point_number(), 2);

    let mut plain = TSEncodingBuilder::get_encoding_builder(TSEncoding::Plain).unwrap();
    assert_eq!(plain.max_string_length(), 128);
    props.insert(MAX_STRING_LENGTH.to_string(), "256".to_string());
    plain.init_from_props(Some(&props));
    assert_eq!(plain.max_string_length(), 256);

    // REGULAR via factory
    let mut reg_enc = get_encoder(TSEncoding::Regular, TSDataType::Int64).unwrap();
    let mut reg_dec = get_decoder_by_type(TSEncoding::Regular, TSDataType::Int64).unwrap();
    let reg_in = TypedValues::Int64(vec![100, 200, 300, 500, 600]);
    let reg_bytes = encode_values(reg_enc.as_mut(), &reg_in);
    let reg_out = decode_values(TSDataType::Int64, reg_dec.as_mut(), &reg_bytes, 5);
    assert_typed_values_eq(&reg_out, &reg_in, "factory REGULAR");

    // Vector time decoders match VectorType.getDecoder
    for enc in [
        TSEncoding::Plain,
        TSEncoding::Dictionary,
        TSEncoding::Rle,
        TSEncoding::Ts2Diff,
        TSEncoding::Regular,
        TSEncoding::Gorilla,
        TSEncoding::Chimp,
    ] {
        assert!(get_decoder_by_type(enc, TSDataType::Vector).is_ok());
    }
    assert!(get_decoder_by_type(TSEncoding::Sprintz, TSDataType::Vector).is_err());

    // Unsupported encoding / type pairs return Err
    assert!(TSEncodingBuilder::get_encoding_builder(TSEncoding::Freq).is_err());
    assert!(TSEncodingBuilder::get_encoding_builder(TSEncoding::Diff).is_err());
    assert!(TSEncodingBuilder::get_encoding_builder(TSEncoding::Bitmap).is_err());
    assert!(get_encoder(TSEncoding::Camel, TSDataType::Float).is_err());
    assert!(get_encoder(TSEncoding::Dictionary, TSDataType::Int32).is_err());
    assert!(get_encoder(TSEncoding::Dictionary, TSDataType::Blob).is_err());
    assert!(get_encoder(TSEncoding::Rle, TSDataType::Text).is_err());
    assert!(get_encoder(TSEncoding::Ts2Diff, TSDataType::Boolean).is_err());
    assert!(get_encoder(TSEncoding::GorillaV1, TSDataType::Int32).is_err());
    assert!(get_decoder_by_type(TSEncoding::Freq, TSDataType::Int32).is_err());
    assert!(get_decoder_by_type(TSEncoding::Camel, TSDataType::Float).is_err());
    assert!(get_decoder_by_type(TSEncoding::Rle, TSDataType::Text).is_err());
}
