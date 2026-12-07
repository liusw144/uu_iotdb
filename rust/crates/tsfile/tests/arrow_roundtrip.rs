#![cfg(feature = "arrow")]

use std::path::PathBuf;

use arrow_schema::TimeUnit;
use tsfile::arrow_convert::{
    aligned_batch_to_record_batch, arrow_date32_to_tsfile_date, batch_data_to_record_batch,
    record_batch_to_tablet, table_result_set_to_record_batch, tablet_to_record_batch,
    tsfile_date_to_arrow_date32,
};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::{
    AlignedChunkReader, ChunkReader, DeviceTableModelReader, TsFileSequenceReader, TsValue,
};
use tsfile::utils::binary::Binary;
use tsfile::writer::{Tablet, TsFileTableWriter};

fn golden_tsfile_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile")
}

#[test]
fn date32_civil_conversion_roundtrip() {
    for (yyyymmdd, expected_days) in [
        (19700101, 0),
        (19700102, 1),
        (19691231, -1),
        (20000229, 11_016),
        (20261201, 20_788),
    ] {
        let d = tsfile_date_to_arrow_date32(yyyymmdd).unwrap();
        assert_eq!(d, expected_days, "for {yyyymmdd}");
        assert_eq!(arrow_date32_to_tsfile_date(d).unwrap(), yyyymmdd);
    }
}

#[test]
fn arrow_all_10_types_tablet_roundtrip_with_nulls() {
    let schemas = vec![
        MeasurementSchema::new(
            "c_bool",
            TSDataType::Boolean,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_i32",
            TSDataType::Int32,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_i64",
            TSDataType::Int64,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_f32",
            TSDataType::Float,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_f64",
            TSDataType::Double,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_txt",
            TSDataType::Text,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_str",
            TSDataType::String,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_blob",
            TSDataType::Blob,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_date",
            TSDataType::Date,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
        MeasurementSchema::new(
            "c_ts",
            TSDataType::Timestamp,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
            None,
        ),
    ];
    let mut tablet = Tablet::new_tree("root.arrow.d1", schemas.clone());
    tablet
        .add_row(
            1000,
            vec![
                Some(TsValue::Boolean(true)),
                Some(TsValue::Int32(-42)),
                Some(TsValue::Int64(9_000_000_000)),
                Some(TsValue::Float(3.25)),
                Some(TsValue::Double(12.345_678)),
                Some(TsValue::Text(Binary::from_str_utf8("hello 世界"))),
                Some(TsValue::String(Binary::from_str_utf8("tag_val"))),
                Some(TsValue::Blob(Binary::new(vec![0x00, 0xFF, 0x10]))),
                Some(TsValue::Date(20261206)),
                Some(TsValue::Timestamp(1_700_000_000_000)),
            ],
        )
        .unwrap();
    tablet.add_row(2000, vec![None; 10]).unwrap();

    let rb = tablet_to_record_batch(&tablet, Some(TimeUnit::Millisecond)).unwrap();
    assert_eq!(rb.num_rows(), 2);
    assert_eq!(rb.num_columns(), 11);

    let back = record_batch_to_tablet("root.arrow.d1", &rb, Some(&schemas), None).unwrap();
    assert_eq!(back, tablet);
}

#[test]
fn arrow_page_chunk_and_table_result_set_roundtrip() {
    let dir = golden_tsfile_dir();

    // 1. Non-aligned Page -> RecordBatch
    let nr = TsFileSequenceReader::open(dir.join("nonaligned_basic.tsfile")).unwrap();
    let dev = tsfile::DeviceID::from_path_str("root.sg.d1").unwrap();
    let cm_map = nr.read_chunk_metadata_in_device(&dev).unwrap();
    let ch = nr.read_mem_chunk(&cm_map["s_i32"][0]).unwrap();
    let mut cr = ChunkReader::new(&ch).unwrap();
    let bd = cr.next_page_data().unwrap().unwrap();
    let rb = batch_data_to_record_batch("s_i32", &bd, Some(TimeUnit::Millisecond)).unwrap();
    assert_eq!(rb.num_rows(), 3);
    assert_eq!(rb.num_columns(), 2);

    // 2. Aligned Page -> RecordBatch
    let ar = TsFileSequenceReader::open(dir.join("all_data_types.tsfile")).unwrap();
    let adev = tsfile::DeviceID::from_path_str("root.types.all_d1").unwrap();
    let acms = ar.get_aligned_chunk_metadata(&adev, false).unwrap();
    let tc = ar.read_mem_chunk(&acms[0].time_chunk_metadata).unwrap();
    let mut vcs = Vec::new();
    let mut names = Vec::new();
    for vcm in acms[0].value_chunk_metadata_list.iter().flatten() {
        let vc = ar.read_mem_chunk(vcm).unwrap();
        names.push(vc.header.measurement_id.clone());
        vcs.push(Some(vc));
    }
    let mut acr = AlignedChunkReader::new(&tc, &vcs).unwrap();
    let abd = acr.next_page_data().unwrap().unwrap();
    let arb = aligned_batch_to_record_batch(&names, &abd, Some(TimeUnit::Millisecond)).unwrap();
    assert_eq!(arb.num_rows(), 2);
    assert_eq!(arb.num_columns(), 1 + names.len());

    // 3. TableResultSet -> RecordBatch -> Tablet -> TsFileTableWriter -> TsFileSequenceReader
    let tr = DeviceTableModelReader::open(dir.join("table_basic.tsfile")).unwrap();
    let schema = tr.get_table_schema("env_metrics").unwrap().clone();
    let rs = tr
        .query(
            "env_metrics",
            &["region", "host", "cpu", "mem_used"],
            i64::MIN,
            i64::MAX,
        )
        .unwrap();
    let trb = table_result_set_to_record_batch(&rs, Some(TimeUnit::Millisecond)).unwrap();
    assert_eq!(trb.num_rows(), 3);
    let tablet = record_batch_to_tablet(
        "env_metrics",
        &trb,
        Some(&schema.column_schemas),
        Some(&schema.column_categories),
    )
    .unwrap();
    let mut tw = TsFileTableWriter::in_memory(schema).unwrap();
    tw.write(&tablet).unwrap();
    let bytes = tw.close().unwrap();
    let reread = TsFileSequenceReader::from_bytes(bytes).unwrap();
    assert_eq!(
        reread.dump_to_canonical_json().unwrap(),
        tr.sequence_reader().dump_to_canonical_json().unwrap()
    );
}
