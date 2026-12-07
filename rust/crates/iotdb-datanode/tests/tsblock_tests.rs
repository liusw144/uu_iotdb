use iotdb_datanode::{TsBlock, TsColumn};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

#[test]
fn tsblock_all_types_and_nulls_roundtrip() {
    let times = vec![100, 200, 300, 400, 500, 600, 700, 800, 900];
    let block = TsBlock::new(
        times.clone(),
        vec![
            TsColumn::new(
                TSDataType::Boolean,
                vec![
                    Some(TsValue::Boolean(true)),
                    None,
                    Some(TsValue::Boolean(false)),
                    Some(TsValue::Boolean(true)),
                    Some(TsValue::Boolean(false)),
                    None,
                    Some(TsValue::Boolean(true)),
                    Some(TsValue::Boolean(false)),
                    Some(TsValue::Boolean(true)),
                ],
            ),
            TsColumn::new(
                TSDataType::Int32,
                vec![
                    Some(TsValue::Int32(-1)),
                    Some(TsValue::Int32(0)),
                    None,
                    Some(TsValue::Int32(42)),
                    Some(TsValue::Int32(i32::MAX)),
                    Some(TsValue::Int32(i32::MIN)),
                    None,
                    Some(TsValue::Int32(7)),
                    Some(TsValue::Int32(8)),
                ],
            ),
            TsColumn::new(
                TSDataType::Int64,
                vec![
                    Some(TsValue::Int64(1_000_000_000_000)),
                    None,
                    Some(TsValue::Int64(-99)),
                    Some(TsValue::Int64(0)),
                    Some(TsValue::Int64(1)),
                    Some(TsValue::Int64(2)),
                    Some(TsValue::Int64(3)),
                    Some(TsValue::Int64(4)),
                    Some(TsValue::Int64(5)),
                ],
            ),
            TsColumn::new(
                TSDataType::Float,
                vec![
                    Some(TsValue::Float(1.5)),
                    Some(TsValue::Float(-2.25)),
                    Some(TsValue::Float(0.0)),
                    None,
                    Some(TsValue::Float(3.5)),
                    Some(TsValue::Float(4.5)),
                    Some(TsValue::Float(5.5)),
                    Some(TsValue::Float(6.5)),
                    Some(TsValue::Float(7.5)),
                ],
            ),
            TsColumn::new(
                TSDataType::Double,
                vec![
                    Some(TsValue::Double(12.345)),
                    None,
                    Some(TsValue::Double(-0.5)),
                    Some(TsValue::Double(1.0)),
                    Some(TsValue::Double(2.0)),
                    Some(TsValue::Double(3.0)),
                    Some(TsValue::Double(4.0)),
                    Some(TsValue::Double(5.0)),
                    Some(TsValue::Double(6.0)),
                ],
            ),
            TsColumn::new(
                TSDataType::Text,
                vec![
                    Some(TsValue::Text(Binary::from("hello"))),
                    None,
                    Some(TsValue::Text(Binary::from(""))),
                    Some(TsValue::Text(Binary::from("iotdb-2.0.12"))),
                    Some(TsValue::Text(Binary::from("rust"))),
                    None,
                    Some(TsValue::Text(Binary::from("tsblock"))),
                    Some(TsValue::Text(Binary::from("serde"))),
                    Some(TsValue::Text(Binary::from("ok"))),
                ],
            ),
        ],
    )
    .unwrap();

    let encoded = block.serialize_to_bytes().unwrap();
    let decoded = TsBlock::deserialize_from_bytes(&encoded).unwrap();
    assert_eq!(decoded, block);
}
