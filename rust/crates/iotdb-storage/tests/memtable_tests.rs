use std::path::PathBuf;

use iotdb_plan_serde::{
    DeleteDataNode, InsertRowNode, InsertTabletNode, RelationalInsertRowNode,
    RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use iotdb_storage::{parse_tree_device_id, AlignedRow, PrimitiveMemTable, TimeRange};
use iotdb_wal::{read_wal_file, WALEntry};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;
use tsfile::{CompressionType, TSDataType, TSEncoding};

fn schema(name: &str, dt: TSDataType, enc: TSEncoding) -> MeasurementSchema {
    MeasurementSchema::new(name, dt, enc, CompressionType::Lz4, None)
}

#[test]
fn non_aligned_memtable_write_delete_and_snapshot() {
    let mut mt = PrimitiveMemTable::new(1, "root.sg", "1");
    assert!(mt.is_empty());

    let row1 = InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.sg.d1".to_string(),
        is_aligned: false,
        time: 200,
        schemas: vec![
            schema("s1", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("s2", TSDataType::Double, TSEncoding::Gorilla),
        ],
        values: vec![Some(TsValue::Int32(20)), Some(TsValue::Double(2.5))],
        search_index: 1,
    };
    mt.insert_row(&row1).unwrap();

    let tablet = InsertTabletNode {
        plan_node_id: String::new(),
        device_path: "root.sg.d1".to_string(),
        is_aligned: false,
        schemas: vec![schema("s1", TSDataType::Int32, TSEncoding::Ts2Diff)],
        times: vec![100, 200, 300],
        columns: vec![vec![
            Some(TsValue::Int32(10)),
            Some(TsValue::Int32(25)), // overwrites t=200
            Some(TsValue::Int32(30)),
        ]],
        search_index: 2,
    };
    mt.insert_tablet(&tablet).unwrap();

    assert_eq!(mt.device_count(), 1);
    assert_eq!(mt.min_time(), Some(100));
    assert_eq!(mt.max_time(), Some(300));
    assert!(mt.mem_size() > 0);

    // Delete t in [150, 250] on s1 only
    let del = DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec!["root.sg.d1.s1".to_string()],
        start_time: 150,
        end_time: 250,
        search_index: 3,
    };
    mt.delete(&del).unwrap();

    let dev = parse_tree_device_id("root.sg.d1").unwrap();
    let snap_s1 = mt.query_non_aligned(&dev, "s1", &[]).unwrap();
    assert_eq!(
        snap_s1.points,
        vec![(100, TsValue::Int32(10)), (300, TsValue::Int32(30))]
    );

    // s2 was not deleted
    let snap_s2 = mt.query_non_aligned(&dev, "s2", &[]).unwrap();
    assert_eq!(snap_s2.points, vec![(200, TsValue::Double(2.5))]);

    // Extra query-time deletion range
    let snap_s1_extra = mt
        .query_non_aligned(&dev, "s1", &[TimeRange::new(0, 150)])
        .unwrap();
    assert_eq!(snap_s1_extra.points, vec![(300, TsValue::Int32(30))]);
}

#[test]
fn aligned_memtable_dynamic_schema_null_merge_and_projection() {
    let mut mt = PrimitiveMemTable::new(2, "root.sg", "1");

    let r1 = InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.sg.aligned_d".to_string(),
        is_aligned: true,
        time: 100,
        schemas: vec![
            schema("m1", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("m2", TSDataType::String, TSEncoding::Plain),
        ],
        values: vec![
            Some(TsValue::Int32(1)),
            Some(TsValue::String(Binary::from("init"))),
        ],
        search_index: 1,
    };
    mt.insert_row(&r1).unwrap();

    // Second write at same timestamp t=100 adds new column m3 and updates m1 while leaving m2 null
    let r2 = InsertRowNode {
        plan_node_id: String::new(),
        device_path: "root.sg.aligned_d".to_string(),
        is_aligned: true,
        time: 100,
        schemas: vec![
            schema("m1", TSDataType::Int32, TSEncoding::Ts2Diff),
            schema("m3", TSDataType::Boolean, TSEncoding::Rle),
        ],
        values: vec![Some(TsValue::Int32(99)), Some(TsValue::Boolean(true))],
        search_index: 2,
    };
    mt.insert_row(&r2).unwrap();

    let dev = parse_tree_device_id("root.sg.aligned_d").unwrap();
    let full = mt.query_aligned(&dev, None, &[]).unwrap();
    assert_eq!(full.schemas.len(), 3);
    assert_eq!(
        full.rows,
        vec![AlignedRow {
            time: 100,
            values: vec![
                Some(TsValue::Int32(99)),
                Some(TsValue::String(Binary::from("init"))),
                Some(TsValue::Boolean(true)),
            ],
        }]
    );

    // Projection of [m3, m2]
    let proj = mt.query_aligned(&dev, Some(&["m3", "m2"]), &[]).unwrap();
    assert_eq!(proj.schemas.len(), 2);
    assert_eq!(proj.schemas[0].measurement_name, "m3");
    assert_eq!(proj.schemas[1].measurement_name, "m2");
    assert_eq!(
        proj.rows,
        vec![AlignedRow {
            time: 100,
            values: vec![
                Some(TsValue::Boolean(true)),
                Some(TsValue::String(Binary::from("init"))),
            ],
        }]
    );
}

#[test]
fn table_model_relational_insert_routes_devices_by_tags() {
    let mut mt = PrimitiveMemTable::new(3, "mydb", "2");

    let rel_row = RelationalInsertRowNode {
        inner: InsertRowNode {
            plan_node_id: String::new(),
            device_path: "Metrics".to_string(),
            is_aligned: true,
            time: 1000,
            schemas: vec![
                schema("region", TSDataType::String, TSEncoding::Plain),
                schema("host", TSDataType::String, TSEncoding::Plain),
                schema("cpu", TSDataType::Double, TSEncoding::Gorilla),
            ],
            values: vec![
                Some(TsValue::String(Binary::from("us-east"))),
                Some(TsValue::String(Binary::from("h1"))),
                Some(TsValue::Double(0.75)),
            ],
            search_index: 1,
        },
        column_categories: vec![
            TsTableColumnCategory::Tag,
            TsTableColumnCategory::Tag,
            TsTableColumnCategory::Field,
        ],
    };
    mt.insert_relational_row(&rel_row).unwrap();

    let rel_tablet = RelationalInsertTabletNode {
        inner: InsertTabletNode {
            plan_node_id: String::new(),
            device_path: "Metrics".to_string(),
            is_aligned: true,
            schemas: vec![
                schema("region", TSDataType::String, TSEncoding::Plain),
                schema("host", TSDataType::String, TSEncoding::Plain),
                schema("cpu", TSDataType::Double, TSEncoding::Gorilla),
            ],
            times: vec![2000, 1500],
            columns: vec![
                vec![
                    Some(TsValue::String(Binary::from("us-east"))),
                    Some(TsValue::String(Binary::from("eu-west"))),
                ],
                vec![
                    Some(TsValue::String(Binary::from("h1"))),
                    None, // trailing null TAG stripped per StringArrayDeviceID.formalize
                ],
                vec![Some(TsValue::Double(0.85)), Some(TsValue::Double(0.45))],
            ],
            search_index: 2,
        },
        column_categories: vec![
            TsTableColumnCategory::Tag,
            TsTableColumnCategory::Tag,
            TsTableColumnCategory::Field,
        ],
    };
    mt.insert_relational_tablet(&rel_tablet).unwrap();

    assert_eq!(mt.device_count(), 2);

    let dev1 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("metrics".to_string()),
            Some("us-east".to_string()),
            Some("h1".to_string()),
        ])
        .unwrap(),
    );
    let snap1 = mt.query_aligned(&dev1, None, &[]).unwrap();
    assert_eq!(snap1.rows.len(), 2);
    assert_eq!(snap1.rows[0].time, 1000);
    assert_eq!(snap1.rows[1].time, 2000);

    let dev2 = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![
            Some("metrics".to_string()),
            Some("eu-west".to_string()),
        ])
        .unwrap(),
    );
    let snap2 = mt.query_aligned(&dev2, None, &[]).unwrap();
    assert_eq!(snap2.rows.len(), 1);
    assert_eq!(snap2.rows[0].time, 1500);
    assert_eq!(snap2.rows[0].values, vec![Some(TsValue::Double(0.45))]);
}

#[test]
fn replay_real_java_server_golden_wals_into_memtable() {
    let golden_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../compat/golden/wal");
    let mut mt = PrimitiveMemTable::new(0, "root.waltest", "1");

    for file in ["server_sample.wal", "server_aligned.wal"] {
        let content = read_wal_file(golden_dir.join(file)).unwrap();
        for entry in content.entries {
            if let WALEntry::Info { node, .. } = entry {
                mt.apply_write_plan_node(&node).unwrap();
            }
        }
    }

    // server_sample.wal had:
    //   d1 (t=1000: s1=42, s2=3.5, s3="hello"), (t=2000: s1=99, s2=-1.25, s3="world")
    //   DELETE d1.s1 WHERE time in [1000, 1500]
    let d1 = parse_tree_device_id("root.waltest.d1").unwrap();
    let s1 = mt.query_non_aligned(&d1, "s1", &[]).unwrap();
    assert_eq!(s1.points, vec![(2000, TsValue::Int32(99))]);
    let s2 = mt.query_non_aligned(&d1, "s2", &[]).unwrap();
    assert_eq!(
        s2.points,
        vec![(1000, TsValue::Double(3.5)), (2000, TsValue::Double(-1.25))]
    );

    // server_aligned.wal had:
    //   d2 aligned (t=1000: m1=true, m2=123456789, m3="aligned-row")
    let d2 = parse_tree_device_id("root.waltest.d2").unwrap();
    let d2_snap = mt.query_aligned(&d2, None, &[]).unwrap();
    assert_eq!(
        d2_snap.rows,
        vec![AlignedRow {
            time: 1000,
            values: vec![
                Some(TsValue::Boolean(true)),
                Some(TsValue::Int64(123_456_789)),
                Some(TsValue::String(Binary::from("aligned-row"))),
            ],
        }]
    );

    // Sanity-check that apply_write_plan_node accepts WritePlanNode::DeleteData directly
    let del_d2 = WritePlanNode::DeleteData(DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec!["root.waltest.d2.*".to_string()],
        start_time: 0,
        end_time: 2000,
        search_index: 99,
    });
    mt.apply_write_plan_node(&del_d2).unwrap();
    let d2_after = mt.query_aligned(&d2, None, &[]).unwrap();
    assert!(d2_after.is_empty());
}
