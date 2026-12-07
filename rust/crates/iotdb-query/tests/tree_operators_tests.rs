use std::sync::Arc;

use iotdb_common::PartialPath;
use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_query::{execute_tree_advanced_query_sql, MapTreeDataSource, TreeLastCache};
use iotdb_schema::{MeasurementSpec, SchemaRegion};
use iotdb_storage::{DataRegion, DataRegionConfig};
use parking_lot::Mutex;
use tempfile::TempDir;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

fn ms(name: &str, dt: TSDataType) -> MeasurementSchema {
    MeasurementSchema::new(
        name.to_string(),
        dt,
        TSEncoding::Plain,
        CompressionType::Uncompressed,
        None,
    )
}

#[test]
fn tree_group_by_time_level_tags_event_windows_fill_last_and_select_into() {
    let dir = TempDir::new().unwrap();
    let schema = SchemaRegion::new_in_memory();
    schema
        .create_database(&PartialPath::parse("root.sg").unwrap(), None)
        .unwrap();

    // Create d1.s1 (city=bj) and d2.s1 (city=bj) and d3.s1 (city=sh)
    for (dev, city) in [("d1", "bj"), ("d2", "bj"), ("d3", "sh")] {
        let mut spec = MeasurementSpec::new(
            "s1",
            TSDataType::Double,
            TSEncoding::Plain,
            CompressionType::Uncompressed,
        );
        spec.tags.insert("city".to_string(), city.to_string());
        schema
            .create_timeseries(
                &PartialPath::parse(&format!("root.sg.{dev}.s1")).unwrap(),
                spec,
            )
            .unwrap();
    }

    let cfg = DataRegionConfig::new(dir.path(), "root.sg", "0");
    let region = Arc::new(Mutex::new(DataRegion::open(cfg).unwrap()));
    {
        let mut r = region.lock();
        // d1.s1: (0, 10.0), (50, 12.0), (200, 30.0), (220, 31.0), (240, 32.0), (350, 5.0)
        for (t, v) in [
            (0, 10.0),
            (50, 12.0),
            (200, 30.0),
            (220, 31.0),
            (240, 32.0),
            (350, 5.0),
        ] {
            r.write(&WritePlanNode::InsertRow(InsertRowNode {
                plan_node_id: "0".into(),
                search_index: 0,
                time: t,
                device_path: "root.sg.d1".into(),
                schemas: vec![ms("s1", TSDataType::Double)],
                values: vec![Some(TsValue::Double(v))],
                is_aligned: false,
            }))
            .unwrap();
        }
        // d2.s1: (100, 20.0)
        r.write(&WritePlanNode::InsertRow(InsertRowNode {
            plan_node_id: "0".into(),
            search_index: 0,
            time: 100,
            device_path: "root.sg.d2".into(),
            schemas: vec![ms("s1", TSDataType::Double)],
            values: vec![Some(TsValue::Double(20.0))],
            is_aligned: false,
        }))
        .unwrap();
        // d3.s1: (100, 100.0)
        r.write(&WritePlanNode::InsertRow(InsertRowNode {
            plan_node_id: "0".into(),
            search_index: 0,
            time: 100,
            device_path: "root.sg.d3".into(),
            schemas: vec![ms("s1", TSDataType::Double)],
            values: vec![Some(TsValue::Double(100.0))],
            is_aligned: false,
        }))
        .unwrap();
    }

    let mut ds = MapTreeDataSource::default();
    ds.regions.insert("root.sg".to_string(), region);

    // 1. GROUP BY ([0, 400), 100ms) + FILL(LINEAR)
    let gbt = execute_tree_advanced_query_sql(
        "SELECT avg(s1) FROM root.sg.d1 GROUP BY ([0, 400), 100ms) FILL(LINEAR)",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(gbt.row_count, 4); // buckets: 0, 100, 200, 300
    assert_eq!(gbt.columns[1].values[0], Some(TsValue::Double(11.0))); // avg(10,12)=11
    assert_eq!(gbt.columns[1].values[1], Some(TsValue::Double(21.0))); // linear interp between 11 and 31!
    assert_eq!(gbt.columns[1].values[2], Some(TsValue::Double(31.0))); // avg(30,31,32)=31
    assert_eq!(gbt.columns[1].values[3], Some(TsValue::Double(5.0)));

    // 2. GROUP BY LEVEL = 1
    let gbl = execute_tree_advanced_query_sql(
        "SELECT count(s1) FROM root.sg.* GROUP BY LEVEL=1",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(gbl.row_count, 1);
    assert_eq!(gbl.columns[0].name, "count(*.sg.*.s1)");
    assert_eq!(gbl.columns[0].values[0], Some(TsValue::Int64(8))); // 6 + 1 + 1

    // 3. GROUP BY TAGS(city)
    let gbtags = execute_tree_advanced_query_sql(
        "SELECT count(s1) FROM root.sg.* GROUP BY TAGS(city)",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(gbtags.row_count, 2); // bj (7) and sh (1)
    assert_eq!(
        gbtags.columns[0].values[0],
        Some(TsValue::Text(Binary::from_str_utf8("bj")))
    );
    assert_eq!(gbtags.columns[1].values[0], Some(TsValue::Int64(7)));
    assert_eq!(
        gbtags.columns[0].values[1],
        Some(TsValue::Text(Binary::from_str_utf8("sh")))
    );
    assert_eq!(gbtags.columns[1].values[1], Some(TsValue::Int64(1)));

    // 4. Event windows: VARIATION, CONDITION, SESSION, COUNT
    let var_res = execute_tree_advanced_query_sql(
        "SELECT count(s1) FROM root.sg.d1 GROUP BY VARIATION(s1, 5)",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(var_res.row_count, 3); // [10,12], [30,31,32], [5]

    let cond_res = execute_tree_advanced_query_sql(
        "SELECT count(s1) FROM root.sg.d1 GROUP BY CONDITION(s1 >= 30, keep >= 2)",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(cond_res.row_count, 1);
    assert_eq!(cond_res.columns[1].values[0], Some(TsValue::Int64(3)));

    let sess_res = execute_tree_advanced_query_sql(
        "SELECT count(s1) FROM root.sg.d1 GROUP BY SESSION(60ms)",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(sess_res.row_count, 3); // [0,50], [200,220,240], [350]

    let cnt_res = execute_tree_advanced_query_sql(
        "SELECT count(s1) FROM root.sg.d1 GROUP BY COUNT(s1, 2)",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    assert_eq!(cnt_res.row_count, 3); // 6 points / 2 = 3 windows

    // 5. SELECT LAST + TreeLastCache backfill & cache hit
    let cache = TreeLastCache::new();
    let last_res = execute_tree_advanced_query_sql(
        "SELECT LAST s1 FROM root.sg.*",
        &schema,
        &ds,
        Some(&cache),
    )
    .unwrap();
    assert_eq!(last_res.row_count, 3);
    assert_eq!(cache.len(), 3);
    assert_eq!(last_res.columns[0].values[0], Some(TsValue::Timestamp(350)));
    assert_eq!(
        last_res.columns[2].values[0],
        Some(TsValue::Text(Binary::from_str_utf8("5")))
    );

    // 6. SELECT ... INTO write-back
    execute_tree_advanced_query_sql(
        "SELECT s1 INTO root.sg.dst(copied_s1) FROM root.sg.d2",
        &schema,
        &ds,
        None,
    )
    .unwrap();
    let verify_into =
        execute_tree_advanced_query_sql("SELECT copied_s1 FROM root.sg.dst", &schema, &ds, None)
            .unwrap();
    assert_eq!(verify_into.row_count, 1);
    assert_eq!(
        verify_into.columns[0].values[0],
        Some(TsValue::Timestamp(100))
    );
    assert_eq!(
        verify_into.columns[1].values[0],
        Some(TsValue::Double(20.0))
    );
}
