// P0 storage hardening regression tests (Prompt 2):
// - multi-partition flush commit must never evict / hide sibling immutable MemTables,
// - WAL checkpointing is registered per MemTable id so restart replay is idempotent,
// - DELETE racing an off-lock flush or off-lock compaction never resurrects data,
// - compaction pins are released for the remaining tasks when one task fails,
// - TsFile is persisted atomically without cloning the whole buffer.

use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, WritePlanNode};
use iotdb_storage::{parse_tree_device_id, DataRegion, DataRegionConfig};
use tempfile::TempDir;
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::{CompressionType, TSDataType, TSEncoding};

const PART0_T: i64 = 1_000;
const PART1_T: i64 = 700_000_000; // second 7-day partition (interval 604_800_000 ms)

fn row(device: &str, time: i64, val: i32, search_index: i64) -> WritePlanNode {
    WritePlanNode::InsertRow(InsertRowNode {
        plan_node_id: String::new(),
        device_path: device.to_string(),
        is_aligned: false,
        time,
        schemas: vec![MeasurementSchema::new(
            "s1",
            TSDataType::Int32,
            TSEncoding::Ts2Diff,
            CompressionType::Lz4,
            None,
        )],
        values: vec![Some(TsValue::Int32(val))],
        search_index,
    })
}

fn delete(path: &str, start: i64, end: i64, search_index: i64) -> WritePlanNode {
    WritePlanNode::DeleteData(DeleteDataNode {
        plan_node_id: String::new(),
        paths: vec![path.to_string()],
        start_time: start,
        end_time: end,
        search_index,
    })
}

#[test]
fn multi_partition_flush_commit_keeps_sibling_immutable_memtable_visible() {
    let tmp = TempDir::new().unwrap();
    let d1 = parse_tree_device_id("root.p0.d1").unwrap();
    let mut region = DataRegion::open(DataRegionConfig::new(tmp.path(), "root.p0", "1")).unwrap();
    region.write(&row("root.p0.d1", PART0_T, 1, 1)).unwrap();
    region.write(&row("root.p0.d1", PART1_T, 2, 2)).unwrap();

    let tasks = region.prepare_flush_tasks();
    assert_eq!(tasks.len(), 2, "one flush task per time partition");
    let mut done: Vec<_> = tasks.into_iter().map(|t| t.execute().unwrap()).collect();

    // Commit only the first: the sibling partition's immutable MemTable (same memtable id) must
    // stay readable (previously `retain(memtable_id != done.memtable_id)` evicted it).
    region.commit_flush_result(done.remove(0)).unwrap();
    let mid = region.query_series(&d1, "s1", None).unwrap();
    assert_eq!(
        mid,
        vec![(PART0_T, TsValue::Int32(1)), (PART1_T, TsValue::Int32(2))],
        "sibling partition data must remain visible between flush commits"
    );
    assert_eq!(region.immutable_memtable_count(), 1);

    region.commit_flush_result(done.remove(0)).unwrap();
    assert_eq!(region.immutable_memtable_count(), 0);
    let fin = region.query_series(&d1, "s1", None).unwrap();
    assert_eq!(fin.len(), 2);
}

#[test]
fn wal_replay_after_full_flush_is_idempotent_and_does_not_duplicate_into_unseq() {
    let tmp = TempDir::new().unwrap();
    let d1 = parse_tree_device_id("root.p1.d1").unwrap();
    {
        let mut region =
            DataRegion::open(DataRegionConfig::new(tmp.path(), "root.p1", "1")).unwrap();
        region.write(&row("root.p1.d1", PART0_T, 1, 1)).unwrap();
        region.write(&row("root.p1.d1", PART1_T, 2, 2)).unwrap();
        assert_eq!(region.sync_flush().unwrap(), 2);
        // Unflushed tail that only lives in the WAL.
        region
            .write(&row("root.p1.d1", PART1_T + 10, 3, 3))
            .unwrap();
        // crash: drop without close
    }
    let mut region2 = DataRegion::open(DataRegionConfig::new(tmp.path(), "root.p1", "1")).unwrap();
    let pts = region2.query_series(&d1, "s1", None).unwrap();
    assert_eq!(
        pts,
        vec![
            (PART0_T, TsValue::Int32(1)),
            (PART1_T, TsValue::Int32(2)),
            (PART1_T + 10, TsValue::Int32(3)),
        ]
    );
    // Only the single unflushed row may be replayed into a MemTable: flushed rows were already
    // checkpointed and must NOT be re-inserted (they would previously land in an unseq MemTable).
    assert_eq!(
        region2.sync_flush().unwrap(),
        1,
        "only the WAL-only tail may be replayed into MemTables"
    );
    assert!(region2.tsfile_manager().all_unsequence_files().is_empty());
}

#[test]
fn delete_racing_off_lock_flush_is_reapplied_to_new_tsfile() {
    let tmp = TempDir::new().unwrap();
    let d1 = parse_tree_device_id("root.p2.d1").unwrap();
    let mut region = DataRegion::open(DataRegionConfig::new(tmp.path(), "root.p2", "1")).unwrap();
    region.write(&row("root.p2.d1", 1_000, 1, 1)).unwrap();
    region.write(&row("root.p2.d1", 2_000, 2, 2)).unwrap();

    // Phase 1 (under lock): detach MemTable, then run the heavy I/O "off-lock".
    let tasks = region.prepare_flush_tasks();
    assert_eq!(tasks.len(), 1);
    let done = tasks.into_iter().next().unwrap().execute().unwrap();

    // A DELETE arrives after the flush task started but before commit.
    region.write(&delete("root.p2.d1.s1", 0, 1_500, 3)).unwrap();
    region.commit_flush_result(done).unwrap();

    let pts = region.query_series(&d1, "s1", None).unwrap();
    assert_eq!(
        pts,
        vec![(2_000, TsValue::Int32(2))],
        "deleted point must not resurrect after the racing flush commits"
    );
}

#[test]
fn delete_racing_off_lock_compaction_is_reapplied_to_target() {
    let tmp = TempDir::new().unwrap();
    let d1 = parse_tree_device_id("root.p3.d1").unwrap();
    let mut region = DataRegion::open(DataRegionConfig::new(tmp.path(), "root.p3", "1")).unwrap();
    for i in 0..4i64 {
        region
            .write(&row("root.p3.d1", 1_000 + i * 100, i as i32, i + 1))
            .unwrap();
        region.sync_flush().unwrap();
    }
    assert!(region.tsfile_manager().all_sequence_files().len() >= 4);

    let mut tasks = region.prepare_inner_compaction_tasks(2, 8);
    assert!(!tasks.is_empty(), "expected an inner compaction task");
    let pending = tasks.remove(0);
    let done = pending.execute(None).unwrap();

    // DELETE lands while the off-lock merge was running: the merged target never saw it.
    region
        .write(&delete("root.p3.d1.s1", 0, 1_150, 10))
        .unwrap();
    region.commit_compaction_result(done);

    let pts = region.query_series(&d1, "s1", None).unwrap();
    assert!(
        pts.iter().all(|(t, _)| *t > 1_150),
        "deleted points resurrected after compaction commit: {pts:?}"
    );
    assert!(!pts.is_empty());
}

#[test]
fn compaction_abort_releases_pins_of_all_pending_tasks() {
    let tmp = TempDir::new().unwrap();
    let mut region = DataRegion::open(DataRegionConfig::new(tmp.path(), "root.p4", "1")).unwrap();
    for i in 0..4i64 {
        region
            .write(&row("root.p4.d1", 1_000 + i * 100, i as i32, i + 1))
            .unwrap();
        region.sync_flush().unwrap();
    }
    let tasks = region.prepare_inner_compaction_tasks(2, 8);
    assert!(!tasks.is_empty());
    let all_paths: Vec<_> = tasks.iter().flat_map(|t| t.src_paths.clone()).collect();
    for p in &all_paths {
        assert!(region.tsfile_manager().is_pinned(p));
    }
    for t in &tasks {
        region.abort_compaction(&t.src_paths);
    }
    for p in &all_paths {
        assert!(
            !region.tsfile_manager().is_pinned(p),
            "pin leaked for {}",
            p.display()
        );
    }
}

#[test]
fn tsfile_end_file_to_disk_is_atomic_and_leaves_no_tmp() {
    use tsfile::writer::TsFileIOWriter;
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("a.tsfile");
    let mut w = TsFileIOWriter::new(&path).unwrap();
    let n = w.end_file_to_disk().unwrap();
    assert!(n > 0);
    assert_eq!(std::fs::metadata(&path).unwrap().len(), n);
    assert!(!tmp.path().join("a.tsfile.tmp").exists());
}

#[test]
fn table_out_of_order_writes_route_to_unseq_and_flush_includes_table_schema() {
    use iotdb_plan_serde::{InsertTabletNode, RelationalInsertTabletNode, TsTableColumnCategory};
    use tsfile::reader::DeviceTableModelReader;
    use tsfile::utils::Binary;

    let tmp = TempDir::new().unwrap();
    let mut region = DataRegion::open(DataRegionConfig::new(tmp.path(), "tbl_db", "1")).unwrap();

    let make_tablet = |times: Vec<i64>, temps: Vec<f64>| {
        WritePlanNode::RelationalInsertTablet(RelationalInsertTabletNode {
            inner: InsertTabletNode {
                plan_node_id: "0".into(),
                search_index: 0,
                device_path: "sensor".into(),
                is_aligned: true,
                schemas: vec![
                    MeasurementSchema::new(
                        "device_id",
                        TSDataType::String,
                        TSEncoding::Plain,
                        CompressionType::Lz4,
                        None,
                    ),
                    MeasurementSchema::new(
                        "temp",
                        TSDataType::Double,
                        TSEncoding::Gorilla,
                        CompressionType::Lz4,
                        None,
                    ),
                ],
                times: times.clone(),
                columns: vec![
                    times
                        .iter()
                        .map(|_| Some(TsValue::String(Binary::from_str_utf8("d1"))))
                        .collect(),
                    temps
                        .into_iter()
                        .map(|v| Some(TsValue::Double(v)))
                        .collect(),
                ],
            },
            column_categories: vec![TsTableColumnCategory::Tag, TsTableColumnCategory::Field],
        })
    };

    // 1. Sequence write + flush -> TsFile must carry v4 TableSchema readable by DeviceTableModelReader!
    region
        .write(&make_tablet(vec![1000, 2000], vec![21.5, 22.5]))
        .unwrap();
    assert_eq!(region.sync_flush().unwrap(), 1);
    let seq_files = region.tsfile_manager().all_sequence_files();
    assert_eq!(seq_files.len(), 1);
    let reader = DeviceTableModelReader::open(&seq_files[0].tsfile_path).unwrap();
    assert!(
        reader.get_table_schema("sensor").is_some(),
        "flushed Table TsFile must contain v4 TableSchema for 'sensor'"
    );
    let rs = reader
        .query("sensor", &["device_id", "temp"], i64::MIN, i64::MAX)
        .unwrap();
    assert_eq!(rs.len(), 2);

    // 2. Out-of-order write (t=1500 < last_flush_time=2000) -> MUST land in unsequence space!
    region.write(&make_tablet(vec![1500], vec![99.0])).unwrap();
    assert_eq!(region.sync_flush().unwrap(), 1);
    assert_eq!(
        region.tsfile_manager().all_unsequence_files().len(),
        1,
        "out-of-order Table write must route to unsequence space"
    );
}

#[test]
fn concurrent_writers_coalesce_via_off_lock_wal_group_commit() {
    use parking_lot::Mutex;
    use std::sync::{Arc, Barrier};

    let tmp = TempDir::new().unwrap();
    let cfg = DataRegionConfig::new(tmp.path(), "root.gc", "1");
    let region = Arc::new(Mutex::new(DataRegion::open(cfg).unwrap()));

    let threads = 8usize;
    let per_thread = 10usize;
    let barrier = Arc::new(Barrier::new(threads));
    let mut handles = Vec::new();
    for tid in 0..threads {
        let reg = Arc::clone(&region);
        let bar = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            bar.wait();
            for i in 0..per_thread {
                let ts = (tid * 1000 + i + 1) as i64;
                let node = row(&format!("root.gc.d{tid}"), ts, i as i32, ts);
                DataRegion::write_with_group_commit(&reg, &node).unwrap();
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }
    let guard = region.lock();
    let wal = guard.wal_node().expect("WAL enabled");
    assert_eq!(wal.group_committed_entries(), (threads * per_thread) as u64);
    // Verify all 80 rows are queryable
    for tid in 0..threads {
        let dev = parse_tree_device_id(&format!("root.gc.d{tid}")).unwrap();
        let pts = guard.query_series(&dev, "s1", None).unwrap();
        assert_eq!(pts.len(), per_thread);
    }
}
