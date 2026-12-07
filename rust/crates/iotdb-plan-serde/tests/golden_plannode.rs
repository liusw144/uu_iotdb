// Byte-exact bidirectional golden tests for T2.2 iotdb-plan-serde against Java IoTDB 2.0.12.

use std::path::PathBuf;

use iotdb_plan_serde::{
    deserialize_from_rpc, deserialize_from_wal, serialize_to_rpc, serialize_to_wal, DeleteDataNode,
    InsertRowNode, InsertRowsNode, InsertTabletNode, RelationalInsertRowNode,
    RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use serde_json::Value;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::binary::Binary;
use tsfile::utils::date::parse_date_expression_to_int;

fn plannode_golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("plannode")
}

fn parse_dt(s: &str) -> TSDataType {
    match s {
        "BOOLEAN" => TSDataType::Boolean,
        "INT32" => TSDataType::Int32,
        "INT64" => TSDataType::Int64,
        "FLOAT" => TSDataType::Float,
        "DOUBLE" => TSDataType::Double,
        "TEXT" => TSDataType::Text,
        "STRING" => TSDataType::String,
        "BLOB" => TSDataType::Blob,
        "TIMESTAMP" => TSDataType::Timestamp,
        "DATE" => TSDataType::Date,
        other => panic!("unknown TSDataType: {other}"),
    }
}

fn parse_enc(s: &str) -> TSEncoding {
    match s {
        "PLAIN" => TSEncoding::Plain,
        "RLE" => TSEncoding::Rle,
        "TS_2DIFF" => TSEncoding::Ts2Diff,
        "GORILLA" => TSEncoding::Gorilla,
        "DICTIONARY" => TSEncoding::Dictionary,
        "ZIGZAG" => TSEncoding::Zigzag,
        other => panic!("unknown TSEncoding: {other}"),
    }
}

fn parse_comp(s: &str) -> CompressionType {
    match s {
        "UNCOMPRESSED" => CompressionType::Uncompressed,
        "SNAPPY" => CompressionType::Snappy,
        "GZIP" => CompressionType::Gzip,
        "LZ4" => CompressionType::Lz4,
        "ZSTD" => CompressionType::Zstd,
        "LZMA2" => CompressionType::Lzma2,
        other => panic!("unknown CompressionType: {other}"),
    }
}

fn parse_cat(s: &str) -> TsTableColumnCategory {
    match s {
        "TAG" => TsTableColumnCategory::Tag,
        "ATTRIBUTE" => TsTableColumnCategory::Attribute,
        "TIME" => TsTableColumnCategory::Time,
        "FIELD" => TsTableColumnCategory::Field,
        other => panic!("unknown TsTableColumnCategory: {other}"),
    }
}

fn parse_schemas(arr: &Value) -> Vec<MeasurementSchema> {
    arr.as_array()
        .unwrap()
        .iter()
        .map(|s| {
            MeasurementSchema::new(
                s["name"].as_str().unwrap(),
                parse_dt(s["type"].as_str().unwrap()),
                parse_enc(s["encoding"].as_str().unwrap()),
                parse_comp(s["compression"].as_str().unwrap()),
                None,
            )
        })
        .collect()
}

fn parse_val(dt: TSDataType, v: &Value) -> Option<TsValue> {
    if v.is_null() {
        return None;
    }
    Some(match dt {
        TSDataType::Boolean => TsValue::Boolean(v.as_bool().unwrap()),
        TSDataType::Int32 => TsValue::Int32(v.as_i64().unwrap() as i32),
        TSDataType::Date => {
            TsValue::Date(parse_date_expression_to_int(v.as_str().unwrap()).unwrap())
        }
        TSDataType::Int64 => TsValue::Int64(v.as_i64().unwrap()),
        TSDataType::Timestamp => TsValue::Timestamp(v.as_i64().unwrap()),
        TSDataType::Float => TsValue::Float(v.as_str().unwrap().parse::<f32>().unwrap()),
        TSDataType::Double => TsValue::Double(v.as_str().unwrap().parse::<f64>().unwrap()),
        TSDataType::Text => TsValue::Text(Binary::from_str_utf8(v.as_str().unwrap())),
        TSDataType::String => TsValue::String(Binary::from_str_utf8(v.as_str().unwrap())),
        TSDataType::Blob => {
            let hex = v.as_str().unwrap().strip_prefix("0x").unwrap();
            let mut bytes = Vec::with_capacity(hex.len() / 2);
            for i in (0..hex.len()).step_by(2) {
                bytes.push(u8::from_str_radix(&hex[i..i + 2], 16).unwrap());
            }
            TsValue::Blob(Binary::new(bytes))
        }
        other => panic!("unsupported dt: {other:?}"),
    })
}

fn build_row_node(item: &Value) -> InsertRowNode {
    let schemas = parse_schemas(&item["schemas"]);
    let values: Vec<Option<TsValue>> = schemas
        .iter()
        .enumerate()
        .map(|(i, s)| parse_val(s.data_type, &item["values"][i]))
        .collect();
    InsertRowNode {
        plan_node_id: String::new(),
        search_index: item
            .get("search_index")
            .and_then(|v| v.as_i64())
            .unwrap_or(0),
        time: item["time"].as_i64().unwrap(),
        device_path: item["device"].as_str().unwrap().to_string(),
        schemas,
        values,
        is_aligned: item["aligned"].as_bool().unwrap(),
    }
}

fn build_tablet_node(item: &Value) -> InsertTabletNode {
    let schemas = parse_schemas(&item["schemas"]);
    let times: Vec<i64> = item["times"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    let columns: Vec<Vec<Option<TsValue>>> = schemas
        .iter()
        .enumerate()
        .map(|(c, s)| {
            item["columns"][c]
                .as_array()
                .unwrap()
                .iter()
                .map(|v| parse_val(s.data_type, v))
                .collect()
        })
        .collect();
    InsertTabletNode {
        plan_node_id: String::new(),
        search_index: item
            .get("search_index")
            .and_then(|v| v.as_i64())
            .unwrap_or(0),
        device_path: item["device"].as_str().unwrap().to_string(),
        schemas,
        times,
        columns,
        is_aligned: item["aligned"].as_bool().unwrap(),
    }
}

fn build_plan_node(item: &Value) -> WritePlanNode {
    match item["kind"].as_str().unwrap() {
        "INSERT_ROW" => WritePlanNode::InsertRow(build_row_node(item)),
        "RELATIONAL_INSERT_ROW" => {
            let inner = build_row_node(item);
            let cats = item["categories"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| parse_cat(c.as_str().unwrap()))
                .collect();
            WritePlanNode::RelationalInsertRow(RelationalInsertRowNode {
                inner,
                column_categories: cats,
            })
        }
        "INSERT_TABLET" => WritePlanNode::InsertTablet(build_tablet_node(item)),
        "RELATIONAL_INSERT_TABLET" => {
            let inner = build_tablet_node(item);
            let cats = item["categories"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| parse_cat(c.as_str().unwrap()))
                .collect();
            WritePlanNode::RelationalInsertTablet(RelationalInsertTabletNode {
                inner,
                column_categories: cats,
            })
        }
        "INSERT_ROWS" => {
            let rows = item["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(build_row_node)
                .collect();
            WritePlanNode::InsertRows(InsertRowsNode {
                plan_node_id: String::new(),
                search_index: item["search_index"].as_i64().unwrap(),
                rows,
            })
        }
        "DELETE_DATA" => {
            let paths = item["paths"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p.as_str().unwrap().to_string())
                .collect();
            WritePlanNode::DeleteData(DeleteDataNode {
                plan_node_id: String::new(),
                search_index: item["search_index"].as_i64().unwrap(),
                paths,
                start_time: item["start_time"].as_i64().unwrap(),
                end_time: item["end_time"].as_i64().unwrap(),
            })
        }
        other => panic!("unknown kind: {other}"),
    }
}

#[test]
fn golden_plannode_wal_bidirectional_byte_exact_with_java() {
    let dir = plannode_golden_dir();
    let specs: Vec<Value> = serde_json::from_str(
        &std::fs::read_to_string(dir.join("specs.json")).expect("read specs.json"),
    )
    .expect("parse specs.json");

    for spec in &specs {
        let id = spec["id"].as_str().unwrap();
        let node = build_plan_node(spec);
        let java_bytes = std::fs::read(dir.join(format!("{id}.bin")))
            .unwrap_or_else(|e| panic!("{id}.bin: {e}"));

        // 1. Rust WAL serialize == Java WAL bytes (byte-for-byte!)
        let mut rust_bytes = Vec::new();
        serialize_to_wal(&node, &mut rust_bytes).unwrap();
        assert_eq!(
            rust_bytes,
            java_bytes,
            "WAL byte mismatch on '{id}' (rust len={}, java len={})",
            rust_bytes.len(),
            java_bytes.len()
        );

        // 2. Rust WAL deserialize(java_bytes) == node (with 0 trailing bytes!)
        let mut slice = java_bytes.as_slice();
        let decoded = deserialize_from_wal(&mut slice).unwrap();
        assert!(
            slice.is_empty(),
            "trailing bytes on '{id}': {}",
            slice.len()
        );
        assert_eq!(decoded, node, "decoded node mismatch on '{id}'");

        // 3. RPC envelope roundtrip
        let mut rpc_bytes = Vec::new();
        serialize_to_rpc(&node, &mut rpc_bytes).unwrap();
        let mut rpc_slice = rpc_bytes.as_slice();
        let rpc_decoded = deserialize_from_rpc(&mut rpc_slice).unwrap();
        assert!(rpc_slice.is_empty());
        assert_eq!(rpc_decoded, node);
    }
}
