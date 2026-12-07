#![no_main]

use libfuzzer_sys::fuzz_target;
use tsfile::reader::TsFileSequenceReader;
use tsfile::recovery::self_check_bytes;

fuzz_target!(|data: &[u8]| {
    // 1. Reader must never panic on arbitrary/corrupted bytes.
    if let Ok(reader) = TsFileSequenceReader::from_bytes(data.to_vec()) {
        let _ = reader.dump_to_canonical_json();
    }
    // 2. Self-check / recovery scanner must never panic on arbitrary/corrupted bytes.
    let _ = self_check_bytes(data, false);
});
