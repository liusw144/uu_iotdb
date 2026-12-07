// Ported from: TsFile 2.5.0 ICompressor / IUnCompressor cross-language golden & java-compat tests

use std::path::PathBuf;

use tsfile::compress::{compress, max_compressed_len, uncompress};
use tsfile::CompressionType;

const CODECS: [(&str, CompressionType); 6] = [
    ("UNCOMPRESSED", CompressionType::Uncompressed),
    ("SNAPPY", CompressionType::Snappy),
    ("GZIP", CompressionType::Gzip),
    ("LZ4", CompressionType::Lz4),
    ("ZSTD", CompressionType::Zstd),
    ("LZMA2", CompressionType::Lzma2),
];

const CASES: [&str; 5] = [
    "empty",
    "short",
    "repetitive",
    "pseudo_random",
    "binary_pattern",
];

fn golden_compress_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("compress")
}

#[test]
fn golden_uncompress_java_and_rust_roundtrip_all_codecs() {
    let dir = golden_compress_dir();
    let mut verified_files = 0usize;

    for (codec_name, codec) in CODECS {
        for case_name in CASES {
            let bin_path = dir.join(format!("{codec_name}_{case_name}.bin"));
            let raw_path = dir.join(format!("{codec_name}_{case_name}.raw"));
            let java_compressed = std::fs::read(&bin_path)
                .unwrap_or_else(|e| panic!("failed reading {}: {e}", bin_path.display()));
            let expected_raw = std::fs::read(&raw_path)
                .unwrap_or_else(|e| panic!("failed reading {}: {e}", raw_path.display()));

            // 1. Rust uncompresses Java golden bytes with known uncompressed length
            let decoded_known = uncompress(codec, &java_compressed, Some(expected_raw.len()))
                .unwrap_or_else(|e| panic!("{codec_name}_{case_name} known-len uncompress: {e}"));
            assert_eq!(
                decoded_known, expected_raw,
                "mismatch uncompressing Java {codec_name}_{case_name}.bin (known len)"
            );

            // 2. Rust uncompresses Java golden bytes without uncompressed length hint
            let decoded_unknown = uncompress(codec, &java_compressed, None)
                .unwrap_or_else(|e| panic!("{codec_name}_{case_name} unknown-len uncompress: {e}"));
            assert_eq!(
                decoded_unknown, expected_raw,
                "mismatch uncompressing Java {codec_name}_{case_name}.bin (unknown len)"
            );

            // 3. Rust compress -> Rust uncompress roundtrip
            let rust_compressed = compress(codec, &expected_raw)
                .unwrap_or_else(|e| panic!("{codec_name}_{case_name} rust compress: {e}"));
            if expected_raw.is_empty() {
                assert!(rust_compressed.is_empty());
            } else {
                assert!(
                    max_compressed_len(codec, expected_raw.len()) >= expected_raw.len()
                        || codec == CompressionType::Gzip
                );
            }
            let roundtrip = uncompress(codec, &rust_compressed, Some(expected_raw.len()))
                .unwrap_or_else(|e| panic!("{codec_name}_{case_name} rust roundtrip: {e}"));
            assert_eq!(roundtrip, expected_raw);

            verified_files += 1;
        }
    }
    assert_eq!(verified_files, 30);
}

#[test]
fn corrupted_payload_returns_error() {
    let garbage = [0xDE, 0xAD, 0xBE, 0xEF, 0x01, 0x02];
    for codec in [
        CompressionType::Snappy,
        CompressionType::Gzip,
        CompressionType::Lz4,
        CompressionType::Zstd,
        CompressionType::Lzma2,
    ] {
        assert!(
            uncompress(codec, &garbage, Some(128)).is_err(),
            "{codec:?} should reject corrupted bytes"
        );
    }
    assert!(uncompress(CompressionType::Uncompressed, &[1, 2, 3], Some(5)).is_err());
}

#[cfg(feature = "java-compat")]
#[test]
fn rust_compressed_payloads_uncompress_in_java() {
    use std::process::Command;

    let repo_root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..");
    let jar_path = repo_root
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

    let dir = golden_compress_dir();
    let tmp = tempfile::tempdir().expect("tempdir");

    for (codec_name, codec) in CODECS {
        for case_name in CASES {
            let raw_path = dir.join(format!("{codec_name}_{case_name}.raw"));
            let expected_raw = std::fs::read(&raw_path).expect("read raw");
            let rust_comp = compress(codec, &expected_raw).expect("rust compress");

            let in_bin = tmp.path().join(format!("{codec_name}_{case_name}.bin"));
            let out_raw = tmp.path().join(format!("{codec_name}_{case_name}.out"));
            std::fs::write(&in_bin, &rust_comp).expect("write rust compressed");

            // Test Java uncompress WITHOUT --raw-len (verifies ZSTD Frame_Content_Size & LZ4 safeDecompressor)
            let status = Command::new("java")
                .args([
                    "-jar",
                    jar_path.to_str().unwrap(),
                    "uncompress",
                    "--codec",
                    codec_name,
                    "--in",
                    in_bin.to_str().unwrap(),
                    "--out",
                    out_raw.to_str().unwrap(),
                ])
                .status()
                .expect("spawn java-harness");
            assert!(
                status.success(),
                "Java uncompress failed for Rust-compressed {codec_name}_{case_name}"
            );
            let java_decoded = std::fs::read(&out_raw).expect("read java decoded");
            assert_eq!(
                java_decoded, expected_raw,
                "Java decoded mismatch for {codec_name}_{case_name}"
            );
        }
    }
}
