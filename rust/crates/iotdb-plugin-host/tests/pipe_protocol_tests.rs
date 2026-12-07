use std::fs;

use iotdb_common::TSStatusCode;
use iotdb_plugin_host::{
    chunk_tsfile_into_frames, PipePayload, PipeSyncReceiver, PipeTransferFrame,
};
use tempfile::TempDir;

#[test]
fn pipe_cross_language_protocol_handshake_tablet_and_chunked_tsfile_seal() {
    let dir = TempDir::new().unwrap();
    let receiver = PipeSyncReceiver::open(dir.path(), "ms").unwrap();

    // 1. Transfer before handshake -> NotLogin (802)
    let early = PipePayload::TabletRaw {
        is_table_model: true,
        database: "db1".into(),
        device_or_table: "metrics".into(),
        is_aligned: true,
        raw_bytes: vec![1, 2, 3],
    }
    .to_frame();
    assert_eq!(
        receiver.handle_frame(&early).unwrap_err().status_code(),
        TSStatusCode::NotLogin
    );

    // 2. HandshakeV2 with wire encode/decode roundtrip.
    let hs = PipePayload::HandshakeV2 {
        timestamp_precision: "ms".into(),
        cluster_id: "java-cluster-2.0.12".into(),
        username: "root".into(),
        password: "root".into(),
    }
    .to_frame();
    let wire = hs.encode();
    let decoded_hs = PipeTransferFrame::decode(&wire).unwrap();
    assert_eq!(
        receiver.handle_frame(&decoded_hs).unwrap(),
        TSStatusCode::SuccessStatus
    );

    // 3. Tree-model + Table-model Tablet frames.
    for is_table in [false, true] {
        let frame = PipePayload::TabletRaw {
            is_table_model: is_table,
            database: if is_table { "db1" } else { "root.sg" }.into(),
            device_or_table: if is_table { "metrics" } else { "root.sg.d1" }.into(),
            is_aligned: true,
            raw_bytes: vec![10, 20, 30, 40],
        }
        .to_frame();
        let decoded = PipeTransferFrame::decode(&frame.encode()).unwrap();
        assert_eq!(
            receiver.handle_frame(&decoded).unwrap(),
            TSStatusCode::SuccessStatus
        );
    }
    assert_eq!(receiver.received_tablet_count(), 2);

    // 4. Multi-piece TsFile transfer + SealV2 byte-exact reassembly!
    let tsfile_bytes: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
    let frames = chunk_tsfile_into_frames(
        "1700000000000-1-0-0.tsfile",
        "db1",
        true,
        &tsfile_bytes,
        2048,
    );
    assert_eq!(frames.len(), 6); // 5 pieces + 1 seal
    for f in frames {
        let roundtrip = PipeTransferFrame::decode(&f.encode()).unwrap();
        assert_eq!(
            receiver.handle_frame(&roundtrip).unwrap(),
            TSStatusCode::SuccessStatus
        );
    }

    let sealed = receiver.sealed_files();
    assert_eq!(sealed.len(), 1);
    assert_eq!(sealed[0].0, "db1");
    assert!(sealed[0].1);
    let on_disk = fs::read(&sealed[0].2).unwrap();
    assert_eq!(on_disk, tsfile_bytes);
}
