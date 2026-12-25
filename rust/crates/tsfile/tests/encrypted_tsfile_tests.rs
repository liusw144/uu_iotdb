// Integration tests for M6.1 TsFile transparent at-rest encryption (AES-128-CTR & SM4-CTR)
// and `TSDataType::Object` roundtrip.

use tempfile::tempdir;
use tsfile::device_id::DeviceID;
use tsfile::encrypt::{EncryptAlgorithm, EncryptConfig};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{ChunkReader, TsFileSequenceReader, TsValue};
use tsfile::utils::Binary;
use tsfile::writer::{ChunkWriter, TsFileIOWriter};

fn write_sample_tsfile(path: &std::path::Path, enc: Option<EncryptConfig>) -> Vec<u8> {
    let mut writer = TsFileIOWriter::new(path).unwrap();
    if let Some(cfg) = enc {
        writer.set_encryption(cfg);
    }
    let dev = DeviceID::from_path_str("root.sec.d1").unwrap();
    writer.start_chunk_group(dev).unwrap();

    let s1 = MeasurementSchema::new(
        "temp".to_string(),
        TSDataType::Double,
        TSEncoding::Plain,
        CompressionType::Uncompressed,
        None,
    );
    let mut cw1 = ChunkWriter::new(s1).unwrap();
    cw1.write(1000, &TsValue::Double(23.5)).unwrap();
    cw1.write(2000, &TsValue::Double(42.25)).unwrap();
    let ch1 = cw1.finish_chunk().unwrap().unwrap();
    writer.write_chunk(&ch1).unwrap();

    let s2 = MeasurementSchema::new(
        "payload".to_string(),
        TSDataType::Object,
        TSEncoding::Plain,
        CompressionType::Uncompressed,
        None,
    );
    let mut cw2 = ChunkWriter::new(s2).unwrap();
    cw2.write(
        1000,
        &TsValue::Blob(Binary::new(b"SECRET_OBJECT_BLOB_001".to_vec())),
    )
    .unwrap();
    let ch2 = cw2.finish_chunk().unwrap().unwrap();
    writer.write_chunk(&ch2).unwrap();

    writer.end_chunk_group().unwrap();
    writer.end_file().unwrap()
}

#[test]
fn encrypted_tsfile_aes128_and_sm4_roundtrip_and_wrong_key_rejection() {
    let dir = tempdir().unwrap();
    let plain_path = dir.path().join("plain.tsfile");
    let plain_bytes = write_sample_tsfile(&plain_path, None);
    assert!(
        plain_bytes
            .windows(b"SECRET_OBJECT_BLOB_001".len())
            .any(|w| w == b"SECRET_OBJECT_BLOB_001"),
        "unencrypted file should contain raw object bytes"
    );

    let key = *b"0123456789ABCDEF";
    let wrong_key = *b"FEDCBA9876543210";
    let iv = *b"INIT_VECTOR_1234";

    for (name, cfg, expected_algo) in [
        (
            "aes128.tsfile",
            EncryptConfig::aes128(key, iv),
            EncryptAlgorithm::Aes128Ctr,
        ),
        (
            "sm4.tsfile",
            EncryptConfig::sm4(key, iv),
            EncryptAlgorithm::Sm4Ctr,
        ),
    ] {
        let p = dir.path().join(name);
        let enc_bytes = write_sample_tsfile(&p, Some(cfg));

        // 1. Plaintext payload must NOT appear on disk.
        assert!(
            !enc_bytes
                .windows(b"SECRET_OBJECT_BLOB_001".len())
                .any(|w| w == b"SECRET_OBJECT_BLOB_001"),
            "encrypted TsFile {name} leaked plaintext bytes!"
        );

        // 2. Opening without key must fail deterministically.
        assert!(
            TsFileSequenceReader::open(&p).is_err(),
            "{name} opened without decryption key"
        );

        // 3. Opening with wrong key must fail key-check deterministically.
        assert!(
            TsFileSequenceReader::open_encrypted(&p, wrong_key).is_err(),
            "{name} accepted wrong decryption key"
        );

        // 4. Opening with correct key transparently decrypts every chunk & OBJECT column.
        let reader = TsFileSequenceReader::open_encrypted(&p, key).unwrap();
        assert_eq!(reader.encryption_algorithm(), expected_algo);

        let dev = DeviceID::from_path_str("root.sec.d1").unwrap();
        let cm_map = reader.read_chunk_metadata_in_device(&dev).unwrap();

        let ch_temp = reader.read_mem_chunk(&cm_map["temp"][0]).unwrap();
        let mut cr_temp = ChunkReader::new(&ch_temp).unwrap();
        let bd_temp = cr_temp.next_page_data().unwrap().unwrap();
        assert_eq!(bd_temp.times, vec![1000, 2000]);
        assert_eq!(
            bd_temp.values,
            vec![Some(TsValue::Double(23.5)), Some(TsValue::Double(42.25))]
        );

        let ch_obj = reader.read_mem_chunk(&cm_map["payload"][0]).unwrap();
        assert_eq!(ch_obj.header.data_type, TSDataType::Object);
        let mut cr_obj = ChunkReader::new(&ch_obj).unwrap();
        let bd_obj = cr_obj.next_page_data().unwrap().unwrap();
        assert_eq!(bd_obj.times, vec![1000]);
        assert_eq!(
            bd_obj.values,
            vec![Some(TsValue::Blob(Binary::new(
                b"SECRET_OBJECT_BLOB_001".to_vec()
            )))]
        );
    }
}
