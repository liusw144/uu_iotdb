//! Property-based fuzzing / malformed-input resilience tests (`proptest`).
//!
//! Guarantees that core binary decoders and text parsers never panic on arbitrary,
//! truncated, or bit-flipped inputs — always returning either a valid parse or `Err`.

use std::path::PathBuf;

use iotdb_datanode::load_export::parse_csv_line;
use iotdb_plan_serde::{deserialize_from_rpc, deserialize_from_wal};
use iotdb_sql::{parse_sql, parse_tree_sql};
use iotdb_wal::{read_checkpoint_bytes, read_wal_bytes};
use proptest::prelude::*;
use tsfile::reader::TsFileSequenceReader;

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn table_sql_parser_never_panics_on_arbitrary_strings(input in "\\PC{0,256}") {
        let _ = parse_sql(&input);
    }

    #[test]
    fn tree_sql_parser_never_panics_on_arbitrary_strings(input in "\\PC{0,256}") {
        let _ = parse_tree_sql(&input);
    }

    #[test]
    fn tree_sql_parser_never_panics_on_sql_like_mutations(
        verb in prop::sample::select(vec![
            "SELECT", "INSERT", "DELETE", "CREATE", "DROP", "SHOW", "ALTER", "LOAD", "FLUSH", "SET", "KILL",
        ]),
        body in "[A-Za-z0-9_.*,'\"()=;:+\\-<>! ]{0,128}",
    ) {
        let stmt = format!("{verb} {body}");
        let _ = parse_tree_sql(&stmt);
        let _ = parse_sql(&stmt);
    }

    #[test]
    fn wal_and_checkpoint_decoders_never_panic_on_random_bytes(
        bytes in prop::collection::vec(any::<u8>(), 0..512),
    ) {
        let _ = read_wal_bytes(&bytes);
        let _ = read_checkpoint_bytes(&bytes);
    }

    #[test]
    fn plan_serde_decoders_never_panic_on_random_bytes(
        bytes in prop::collection::vec(any::<u8>(), 0..512),
    ) {
        let mut s1 = bytes.as_slice();
        let _ = deserialize_from_rpc(&mut s1);
        let mut s2 = bytes.as_slice();
        let _ = deserialize_from_wal(&mut s2);
    }

    #[test]
    fn tsfile_reader_never_panics_on_random_bytes(
        bytes in prop::collection::vec(any::<u8>(), 0..512),
    ) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fuzz.tsfile");
        std::fs::write(&path, &bytes).unwrap();
        let _ = TsFileSequenceReader::open(&path);
    }

    #[test]
    fn rfc4180_csv_parser_never_panics_and_roundtrips_safe_fields(
        fields in prop::collection::vec("[^\\r\\n]{0,40}", 1..8),
    ) {
        // Encode according to RFC-4180 and verify roundtrip fidelity.
        let encoded: Vec<String> = fields
            .iter()
            .map(|f| {
                if f.contains(',') || f.contains('"') {
                    format!("\"{}\"", f.replace('"', "\"\""))
                } else {
                    f.clone()
                }
            })
            .collect();
        let line = encoded.join(",");
        let parsed = parse_csv_line(&line);
        prop_assert_eq!(parsed, fields);
    }
}

#[test]
fn tsfile_reader_never_panics_on_bitflipped_and_truncated_golden_tsfile() {
    let golden = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/tsfile/nonaligned_basic.tsfile");
    if !golden.exists() {
        return;
    }
    let orig = std::fs::read(&golden).unwrap();
    let dir = tempfile::tempdir().unwrap();

    // Test every truncation point at stride 13 bytes.
    for cut in (0..orig.len()).step_by(13) {
        let p = dir.path().join(format!("trunc_{cut}.tsfile"));
        std::fs::write(&p, &orig[..cut]).unwrap();
        if let Ok(reader) = TsFileSequenceReader::open(&p) {
            let _ = reader.all_devices_with_is_aligned();
        }
    }

    // Test deterministic single-byte bit flips across header, body, and footer.
    for pos in (0..orig.len()).step_by(11) {
        let mut mutated = orig.clone();
        mutated[pos] ^= 0xFF;
        let p = dir.path().join(format!("flip_{pos}.tsfile"));
        std::fs::write(&p, &mutated).unwrap();
        if let Ok(reader) = TsFileSequenceReader::open(&p) {
            if let Ok(devs) = reader.all_devices_with_is_aligned() {
                for (d, _) in devs {
                    let _ = reader.read_device_timeseries_metadata(&d, true);
                }
            }
        }
    }
}
