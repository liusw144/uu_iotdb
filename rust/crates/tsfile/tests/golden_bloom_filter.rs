// Ported from:
// - L1 byte-exact golden verification for Murmur128Hash & BloomFilter against java-harness `serialize --kind BloomFilter`

use std::path::PathBuf;

use serde_json::Value;
use tsfile::utils::bloom_filter::{murmur128_hash, BloomFilter};
use tsfile::Path;

fn golden_bloom_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/bloom")
        .canonicalize()
        .expect("golden/bloom directory must exist")
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

#[test]
fn golden_bloom_filter_and_murmur128_byte_exact_with_java() {
    let dir = golden_bloom_dir();
    let expected_bin = std::fs::read(dir.join("bloom.bin")).unwrap();
    let meta: Value =
        serde_json::from_slice(&std::fs::read(dir.join("bloom.json")).unwrap()).unwrap();

    // 1. Verify Murmur128Hash across ASCII, UTF-8 multi-byte (signed negative bytes), emoji, and all tail lengths
    let seeds = [5i32, 7, 11, 19, 31, 37, 43, 59];
    for entry in meta["hashes"].as_array().unwrap() {
        let input = entry["input"].as_str().unwrap();
        let vals = entry["values"].as_array().unwrap();
        for (i, &seed) in seeds.iter().enumerate() {
            let expected = vals[i].as_i64().unwrap() as i32;
            let actual = murmur128_hash(input, seed);
            assert_eq!(
                actual, expected,
                "Murmur128Hash mismatch for input={input:?}, seed={seed}"
            );
        }
    }

    // 2. Verify BloomFilter bitset bytes & full wire stream match Java byte-for-byte
    let keys = [
        "root.sg.d1.s1",
        "root.sg.d1.s2",
        "root.sg.d2.temp",
        "t1.dev_01.val",
        "root.\u{4e2d}\u{6587}.\u{1F680}",
        "a",
        "0123456789abcdef_tail_check",
    ];

    let mut rust_bin = Vec::new();
    let mut rust_filters: Vec<Option<BloomFilter>> = Vec::new();
    for (idx, f_meta) in meta["filters"].as_array().unwrap().iter().enumerate() {
        let err = f_meta["errorPercent"].as_f64().unwrap();
        let n = f_meta["numOfString"].as_u64().unwrap() as usize;
        let mut bf = BloomFilter::get_empty_bloom_filter(err, n);
        assert_eq!(bf.size(), f_meta["size"].as_u64().unwrap() as usize);
        assert_eq!(
            bf.hash_function_size(),
            f_meta["hashFunctionSize"].as_u64().unwrap() as usize
        );

        if idx > 0 {
            for k in keys {
                bf.add_str(k);
            }
            if idx >= 2 {
                for i in 0..60 {
                    bf.add_str(&format!("root.sg.d{}.s{}", i % 10, i));
                }
            }
            for k in keys {
                assert!(bf.contains_str(k), "filter {idx} missing key {k}");
            }
            assert!(bf.contains_path(&Path::new("root.sg.d1.s1", true).unwrap()));
        }

        let bitset_bytes = bf.to_byte_array();
        assert_eq!(
            encode_hex(&bitset_bytes),
            f_meta["bitsetHex"].as_str().unwrap(),
            "bitset hex mismatch on filter {idx}"
        );

        let before = rust_bin.len();
        let written = bf.serialize(&mut rust_bin).unwrap();
        assert_eq!(written, f_meta["written"].as_u64().unwrap() as usize);
        assert_eq!(rust_bin.len() - before, written);
        rust_filters.push(if bitset_bytes.is_empty() {
            None
        } else {
            Some(bf)
        });
    }

    assert_eq!(
        rust_bin, expected_bin,
        "Rust BloomFilter stream != Java golden bloom.bin"
    );

    // 3. Deserialize roundtrip from golden bytes
    let mut slice = expected_bin.as_slice();
    for (idx, expected_opt) in rust_filters.iter().enumerate() {
        let decoded = BloomFilter::deserialize_slice(&mut slice).unwrap();
        assert_eq!(
            &decoded, expected_opt,
            "deserialize mismatch on filter {idx}"
        );
    }
    assert!(slice.is_empty());
}
