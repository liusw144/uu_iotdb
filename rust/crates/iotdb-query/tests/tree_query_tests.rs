use std::sync::Arc;

use iotdb_common::PartialPath;
use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_query::{execute_tree_query_sql, MapTreeDataSource};
use iotdb_schema::{MeasurementSpec, SchemaRegion};
use iotdb_storage::{DataRegion, DataRegionConfig};
use parking_lot::Mutex;
use tempfile::TempDir;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

fn make_ms(name: &str, dt: TSDataType) -> MeasurementSchema {
    MeasurementSchema::new(
        name.to_string(),
        dt,
        TSEncoding::Plain,
        CompressionType::Uncompressed,
        None,
    )
}

#[test]
fn tree_query_wildcard_align_by_time_align_by_device_slimit_and_filters() {
    let dir = TempDir::new().unwrap();
    let schema = SchemaRegion::new_in_memory();
    schema
        .create_database(&PartialPath::parse("root.sg").unwrap(), None)
        .unwrap();

    for path in [
        "root.sg.d1.s1",
        "root.sg.d1.s2",
        "root.sg.d2.s1",
        "root.sg.d2.s2",
    ] {
        let p = PartialPath::parse(path).unwrap();
        let dt = if path.ends_with("s1") {
            TSDataType::Int32
        } else {
            TSDataType::Double
        };
        schema
            .create_timeseries(
                &p,
                MeasurementSpec::new(
                    p.measurement().to_string(),
                    dt,
                    TSEncoding::Plain,
                    CompressionType::Uncompressed,
                ),
            )
            .unwrap();
    }

    let cfg = DataRegionConfig::new(dir.path(), "root.sg", "0");
    let region = Arc::new(Mutex::new(DataRegion::open(cfg).unwrap()));

    // Insert rows into d1 and d2 across overlapping and non-overlapping timestamps.
    {
        let mut r = region.lock();
        for (ts, v1, v2) in [
            (100, Some(10), Some(1.5)),
            (200, Some(20), Some(2.5)),
            (300, Some(30), None),
        ] {
            r.write(&WritePlanNode::InsertRow(InsertRowNode {
                plan_node_id: "0".into(),
                search_index: 0,
                time: ts,
                device_path: "root.sg.d1".into(),
                schemas: vec![
                    make_ms("s1", TSDataType::Int32),
                    make_ms("s2", TSDataType::Double),
                ],
                values: vec![v1.map(TsValue::Int32), v2.map(TsValue::Double)],
                is_aligned: false,
            }))
            .unwrap();
        }
        for (ts, v1, v2) in [(200, Some(200), Some(20.5)), (400, Some(400), Some(40.5))] {
            r.write(&WritePlanNode::InsertRow(InsertRowNode {
                plan_node_id: "0".into(),
                search_index: 0,
                time: ts,
                device_path: "root.sg.d2".into(),
                schemas: vec![
                    make_ms("s1", TSDataType::Int32),
                    make_ms("s2", TSDataType::Double),
                ],
                values: vec![v1.map(TsValue::Int32), v2.map(TsValue::Double)],
                is_aligned: false,
            }))
            .unwrap();
        }
        r.sync_flush().unwrap();
    }

    let mut ds = MapTreeDataSource::default();
    ds.regions.insert("root.sg".to_string(), region);

    // 1. ALIGN BY TIME with wildcard expansion `SELECT s1 FROM root.sg.*`
    let res = execute_tree_query_sql("SELECT s1 FROM root.sg.*", &schema, &ds).unwrap();
    let col_names: Vec<&str> = res.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(col_names, vec!["Time", "root.sg.d1.s1", "root.sg.d2.s1"]);
    assert_eq!(res.row_count, 4); // timestamps: 100, 200, 300, 400
    assert_eq!(res.columns[0].values[0], Some(TsValue::Timestamp(100)));
    assert_eq!(res.columns[1].values[0], Some(TsValue::Int32(10)));
    assert_eq!(res.columns[2].values[0], None);
    assert_eq!(res.columns[0].values[1], Some(TsValue::Timestamp(200)));
    assert_eq!(res.columns[1].values[1], Some(TsValue::Int32(20)));
    assert_eq!(res.columns[2].values[1], Some(TsValue::Int32(200)));

    // 2. SLIMIT / SOFFSET column pruning (`SELECT * FROM root.sg.* SLIMIT 2 SOFFSET 1`)
    let pruned =
        execute_tree_query_sql("SELECT * FROM root.sg.* SLIMIT 2 SOFFSET 1", &schema, &ds).unwrap();
    let pruned_cols: Vec<&str> = pruned.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(pruned_cols, vec!["Time", "root.sg.d1.s2", "root.sg.d2.s1"]);

    // 3. ALIGN BY DEVICE + time filter pushdown + value filter + LIMIT/OFFSET
    let dev_res = execute_tree_query_sql(
        "SELECT s1, s2 FROM root.sg.* WHERE time >= 200 AND s1 >= 20 ORDER BY time DESC ALIGN BY DEVICE",
        &schema,
        &ds,
    )
    .unwrap();
    let dev_cols: Vec<&str> = dev_res.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(dev_cols, vec!["Time", "Device", "s1", "s2"]);
    assert_eq!(dev_res.row_count, 4);
    // d1 rows in DESC time order: 300, 200; then d2 rows in DESC time order: 400, 200
    assert_eq!(dev_res.columns[0].values[0], Some(TsValue::Timestamp(300)));
    assert_eq!(
        dev_res.columns[1].values[0],
        Some(TsValue::Text(Binary::from_str_utf8("root.sg.d1")))
    );
    assert_eq!(dev_res.columns[0].values[2], Some(TsValue::Timestamp(400)));
    assert_eq!(
        dev_res.columns[1].values[2],
        Some(TsValue::Text(Binary::from_str_utf8("root.sg.d2")))
    );

    // 4. Aggregations in ALIGN BY TIME and ALIGN BY DEVICE
    let agg_time =
        execute_tree_query_sql("SELECT count(s1), avg(s1) FROM root.sg.d1", &schema, &ds).unwrap();
    assert_eq!(agg_time.row_count, 1);
    assert_eq!(agg_time.columns[0].values[0], Some(TsValue::Int64(3)));
    assert_eq!(agg_time.columns[1].values[0], Some(TsValue::Double(20.0)));

    let agg_dev = execute_tree_query_sql(
        "SELECT count(s1), sum(s1) FROM root.sg.* ALIGN BY DEVICE",
        &schema,
        &ds,
    )
    .unwrap();
    assert_eq!(agg_dev.row_count, 2);
    assert_eq!(agg_dev.columns[1].values[0], Some(TsValue::Int64(3)));
    assert_eq!(agg_dev.columns[2].values[0], Some(TsValue::Double(60.0)));
    assert_eq!(agg_dev.columns[1].values[1], Some(TsValue::Int64(2)));
    assert_eq!(agg_dev.columns[2].values[1], Some(TsValue::Double(600.0)));
}
