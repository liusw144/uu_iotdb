// Corpus-mutation & property fuzz tests ensuring TsFile reader and self_check never panic
// on corrupted, truncated, or arbitrary byte streams (T1.19).

use std::path::PathBuf;

use proptest::prelude::*;
use tsfile::reader::TsFileSequenceReader;
use tsfile::recovery::self_check_bytes;

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

fn exercise_no_panic(bytes: &[u8]) {
    if let Ok(reader) = TsFileSequenceReader::from_bytes(bytes.to_vec()) {
        let _ = reader.dump_to_canonical_json();
    }
    let _ = self_check_bytes(bytes, false);
}

#[test]
fn corpus_mutation_fuzz_all_6_goldens_never_panics() {
    let dir = golden_tsfile_dir();
    let files = [
        "nonaligned_basic.tsfile",
        "multi_page_large.tsfile",
        "multi_device_mixed.tsfile",
        "aligned_with_nulls.tsfile",
        "all_data_types.tsfile",
        "table_basic.tsfile",
    ];

    // Deterministic xorshift64 PRNG for fast, reproducible mutation fuzzing (2,000+ cases).
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next_u64 = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };

    for fname in files {
        let orig = std::fs::read(dir.join(fname)).unwrap();
        // 1. Systematic truncations across the file.
        let step = (orig.len() / 64).max(1);
        for cut in (0..orig.len()).step_by(step) {
            exercise_no_panic(&orig[..cut]);
        }

        // 2. Random bit-flips, byte overwrites, and splice mutations (300 per file = 1800 cases).
        for _ in 0..300 {
            let mut mutated = orig.clone();
            let mutations = (next_u64() % 6) as usize + 1;
            for _ in 0..mutations {
                if mutated.is_empty() {
                    break;
                }
                let pos = (next_u64() as usize) % mutated.len();
                let op = next_u64() % 4;
                match op {
                    0 => mutated[pos] ^= 1u8 << ((next_u64() % 8) as u8),
                    1 => mutated[pos] = (next_u64() & 0xFF) as u8,
                    2 => mutated[pos] = 0xFF,
                    _ => mutated[pos] = 0x00,
                }
            }
            exercise_no_panic(&mutated);
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn arbitrary_bytes_never_panic_reader_or_self_check(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        exercise_no_panic(&bytes);
    }
}
