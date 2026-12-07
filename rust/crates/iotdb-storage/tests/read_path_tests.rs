use std::collections::BTreeMap;

use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, WritePlanNode};
use iotdb_storage::{
    parse_tree_device_id, AlignedPriorityMergeReader, AlignedRow, MergeReaderPriority, ModEntry,
    ModificationFile, PrimitiveMemTable, PriorityMergeReader, QueryDataSource, SeriesScan,
    TimeRange, TsFileName, TsFileProcessor, TsFileResource,
};
use proptest::prelude::*;
use tempfile::TempDir;
use tsfile::filter::Filter;
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::{CompressionType, TSDataType, TSEncoding};

#[derive(Debug, Clone)]
enum Op {
    Write(i64, i32),
    Flush,
    Delete(i64, i64),
}

fn op_strategy() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0i64..30, -1000i32..1000).prop_map(|(t, v)| Op::Write(t, v)),
        2 => Just(Op::Flush),
        2 => (0i64..30, 0i64..30).prop_map(|(a, b)| Op::Delete(a.min(b), a.max(b))),
    ]
}

fn s1_schema() -> MeasurementSchema {
    MeasurementSchema::new(
        "s1",
        TSDataType::Int32,
        TSEncoding::Ts2Diff,
        CompressionType::Lz4,
        None,
    )
}

#[test]
fn priority_merge_reader_and_aligned_null_merge() {
    let mut pmr = PriorityMergeReader::new();
    pmr.add_stream(
        MergeReaderPriority::new(1, 0),
        vec![
            (10, TsValue::Int32(1)),
            (20, TsValue::Int32(2)),
            (30, TsValue::Int32(3)),
        ],
    );
    pmr.add_stream(
        MergeReaderPriority::new(2, 0),
        vec![(20, TsValue::Int32(200)), (40, TsValue::Int32(400))],
    );
    assert_eq!(
        pmr.collect_all(),
        vec![
            (10, TsValue::Int32(1)),
            (20, TsValue::Int32(200)),
            (30, TsValue::Int32(3)),
            (40, TsValue::Int32(400)),
        ]
    );

    let mut apmr = AlignedPriorityMergeReader::new(2);
    apmr.add_stream(
        MergeReaderPriority::new(1, 0),
        vec![AlignedRow {
            time: 100,
            values: vec![Some(TsValue::Int32(1)), Some(TsValue::Int32(2))],
        }],
    );
    apmr.add_stream(
        MergeReaderPriority::new(2, 0),
        vec![AlignedRow {
            time: 100,
            values: vec![Some(TsValue::Int32(10)), None],
        }],
    );
    assert_eq!(
        apmr.collect_all(),
        vec![AlignedRow {
            time: 100,
            values: vec![Some(TsValue::Int32(10)), Some(TsValue::Int32(2))],
        }]
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]

    #[test]
    fn proptest_random_write_flush_delete_matches_naive_model(
        ops in prop::collection::vec(op_strategy(), 1..40)
    ) {
        let tmp = TempDir::new().unwrap();
        let device_str = "root.readtest.d1";
        let device_id = parse_tree_device_id(device_str).unwrap();

        let mut naive: BTreeMap<i64, i32> = BTreeMap::new();
        let mut seq_resources: Vec<TsFileResource> = Vec::new();
        let mut unseq_resources: Vec<TsFileResource> = Vec::new();
        let mut max_flushed_seq_time: i64 = i64::MIN;
        let mut next_version: i64 = 1;
        let mut active_mt = PrimitiveMemTable::new(1, "root.readtest", "1");

        for op in ops {
            match op {
                Op::Write(t, v) => {
                    naive.insert(t, v);
                    let row = WritePlanNode::InsertRow(InsertRowNode {
                        plan_node_id: String::new(),
                        device_path: device_str.to_string(),
                        is_aligned: false,
                        time: t,
                        schemas: vec![s1_schema()],
                        values: vec![Some(TsValue::Int32(v))],
                        search_index: next_version,
                    });
                    active_mt.apply_write_plan_node(&row).unwrap();
                }
                Op::Flush => {
                    if !active_mt.is_empty() {
                        let min_t = active_mt.min_time().unwrap_or(0);
                        let is_seq = min_t > max_flushed_seq_time;
                        let fname = TsFileName::new(1000 + next_version, next_version, 0, 0)
                            .to_tsfile_name();
                        let path = tmp.path().join(fname);
                        let mut proc = TsFileProcessor::new(
                            "root.readtest",
                            "1",
                            &path,
                            is_seq,
                            next_version,
                        )
                        .unwrap();
                        // Replay active_mt's snapshot points into proc for flush
                        if let Some(snap) = active_mt.query_non_aligned(&device_id, "s1", &[]) {
                            for (t, v) in snap.points {
                                let row = WritePlanNode::InsertRow(InsertRowNode {
                                    plan_node_id: String::new(),
                                    device_path: device_str.to_string(),
                                    is_aligned: false,
                                    time: t,
                                    schemas: vec![s1_schema()],
                                    values: vec![Some(v)],
                                    search_index: next_version,
                                });
                                proc.apply_write_plan_node(&row).unwrap();
                            }
                        }
                        let res = proc.close(None).unwrap();
                        if is_seq {
                            if res.max_end_time() > max_flushed_seq_time {
                                max_flushed_seq_time = res.max_end_time();
                            }
                            seq_resources.push(res);
                        } else {
                            unseq_resources.push(res);
                        }
                        next_version += 1;
                        active_mt = PrimitiveMemTable::new(next_version, "root.readtest", "1");
                    }
                }
                Op::Delete(start, end) => {
                    naive.retain(|&t, _| t < start || t > end);
                    // Delete from active MemTable
                    let del = WritePlanNode::DeleteData(DeleteDataNode {
                        plan_node_id: String::new(),
                        paths: vec![format!("{device_str}.s1")],
                        start_time: start,
                        end_time: end,
                        search_index: next_version,
                    });
                    active_mt.apply_write_plan_node(&del).unwrap();
                    // Append ModEntry to every existing flushed TsFile whose time range overlaps
                    let mod_entry = ModEntry::TreeDeletion {
                        path_pattern: format!("{device_str}.s1"),
                        time_range: TimeRange::new(start, end),
                    };
                    for res in seq_resources.iter().chain(unseq_resources.iter()) {
                        if let Some((s, e)) = res.time_index.device_time_range(&device_id) {
                            if e >= start && s <= end {
                                ModificationFile::for_tsfile(&res.tsfile_path)
                                    .append_entries(std::slice::from_ref(&mod_entry))
                                    .unwrap();
                            }
                        }
                    }
                }
            }
        }

        let source = QueryDataSource::new(
            seq_resources.iter().collect(),
            unseq_resources.iter().collect(),
            vec![&active_mt],
        );

        // Full scan
        let actual = SeriesScan::scan_series(&source, &device_id, "s1", None).unwrap();
        let expected: Vec<(i64, TsValue)> = naive
            .iter()
            .map(|(&t, &v)| (t, TsValue::Int32(v)))
            .collect();
        prop_assert_eq!(actual, expected);

        // Time-filtered scan [5, 20]
        let filter = Filter::TimeBetween {
            min: 5,
            max: 20,
            not: false,
        };
        let actual_filtered =
            SeriesScan::scan_series(&source, &device_id, "s1", Some(&filter)).unwrap();
        let expected_filtered: Vec<(i64, TsValue)> = naive
            .iter()
            .filter(|(&t, _)| (5..=20).contains(&t))
            .map(|(&t, &v)| (t, TsValue::Int32(v)))
            .collect();
        prop_assert_eq!(actual_filtered, expected_filtered);
    }
}
