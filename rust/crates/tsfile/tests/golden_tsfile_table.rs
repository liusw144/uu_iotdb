// Golden tests verifying Rust TsFile v4 table-model reader against Java TsFile 2.5.0 outputs.

use std::path::PathBuf;

use serde_json::Value;
use tsfile::enums::{ColumnCategory, TSDataType};
use tsfile::reader::{DeviceTableModelReader, TsFileSequenceReader};

fn table_basic_paths() -> (PathBuf, PathBuf) {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("compat")
        .join("golden")
        .join("tsfile");
    (dir.join("table_basic.tsfile"), dir.join("table_basic.json"))
}

#[test]
fn golden_table_basic_dump_matches_java() {
    let (tsfile_path, json_path) = table_basic_paths();
    let reader = TsFileSequenceReader::open(&tsfile_path).expect("open table_basic.tsfile");
    let actual = reader
        .dump_to_canonical_json()
        .expect("dump table_basic.tsfile");
    let expected: Value =
        serde_json::from_str(&std::fs::read_to_string(&json_path).expect("read table_basic.json"))
            .expect("parse table_basic.json");
    assert_eq!(actual, expected);
}

#[test]
fn table_model_reader_query_projection_and_pruning() {
    let (tsfile_path, _) = table_basic_paths();
    let reader = DeviceTableModelReader::open(&tsfile_path).expect("open table reader");

    assert_eq!(reader.get_all_table_schemas().len(), 1);
    let schema = reader
        .get_table_schema("ENV_METRICS")
        .expect("case-insensitive table lookup");
    assert_eq!(schema.table_name, "env_metrics");
    assert_eq!(schema.column_schemas.len(), 4);

    // Full query
    let mut rs = reader
        .query(
            "env_metrics",
            &["region", "host", "cpu", "mem_used"],
            i64::MIN,
            i64::MAX,
        )
        .expect("full table query");
    assert_eq!(rs.len(), 3);
    assert_eq!(
        rs.metadata().column_categories,
        vec![
            ColumnCategory::Tag,
            ColumnCategory::Tag,
            ColumnCategory::Field,
            ColumnCategory::Field,
        ]
    );
    assert_eq!(
        rs.metadata().data_types,
        vec![
            TSDataType::String,
            TSDataType::String,
            TSDataType::Double,
            TSDataType::Int64,
        ]
    );

    // Row 0: env_metrics.cn-east.h2 @ 150
    assert!(rs.next_row());
    assert_eq!(rs.current_time(), Some(150));
    assert_eq!(rs.get_string(0).as_deref(), Some("cn-east"));
    assert_eq!(rs.get_string(1).as_deref(), Some("h2"));
    assert_eq!(rs.get_f64(2), Some(0.21));
    assert_eq!(rs.get_i64(3), Some(4096));

    // Row 1: env_metrics.cn-north.h1 @ 100
    assert!(rs.next_row());
    assert_eq!(rs.current_time(), Some(100));
    assert_eq!(rs.get_string(0).as_deref(), Some("cn-north"));
    assert_eq!(rs.get_string(1).as_deref(), Some("h1"));
    assert_eq!(rs.get_f64(2), Some(0.45));
    assert_eq!(rs.get_i64(3), Some(8192));

    // Row 2: env_metrics.cn-north.h1 @ 200 (mem_used is null)
    assert!(rs.next_row());
    assert_eq!(rs.current_time(), Some(200));
    assert_eq!(rs.get_string(0).as_deref(), Some("cn-north"));
    assert_eq!(rs.get_string(1).as_deref(), Some("h1"));
    assert_eq!(rs.get_f64(2), Some(0.62));
    assert!(rs.is_null(3));
    assert!(!rs.next_row());

    // Time range filter [120, 180]
    let rs_time = reader
        .query("env_metrics", &["host", "cpu"], 120, 180)
        .expect("time range query");
    assert_eq!(rs_time.len(), 1);
    assert_eq!(rs_time.rows()[0].time, 150);

    // TAG predicate pruning (only cn-north)
    let rs_tag = reader
        .query_with_tag_predicate(
            "env_metrics",
            &["region", "mem_used"],
            i64::MIN,
            i64::MAX,
            |dev| match dev {
                tsfile::DeviceID::StringArray(sad) => sad.segment(1) == Some("cn-north"),
                tsfile::DeviceID::Plain(_) => false,
            },
        )
        .expect("tag predicate query");
    assert_eq!(rs_tag.len(), 2);
    assert_eq!(rs_tag.rows()[0].time, 100);
    assert_eq!(rs_tag.rows()[1].time, 200);

    // Error cases
    assert!(reader
        .query("no_such_table", &["cpu"], i64::MIN, i64::MAX)
        .is_err());
    assert!(reader
        .query("env_metrics", &["no_such_col"], i64::MIN, i64::MAX)
        .is_err());
}
