//! Regression tests for query cost that previously grew with total history size:
//! - TsFiles are read with positional I/O instead of being loaded whole on every query.
//! - Ascending `LIMIT` scans skip TsFiles whose start time is past the first `limit` rows.

use std::time::Instant;

use iotdb_datanode::{
    encode_tablet_column, execute_tree_insert_tablet, execute_tree_statement, ClientRpcServer,
    ClientSession, SqlDialect, TsBlock,
};
use iotdb_thrift::client::TsInsertTabletReq;
use tempfile::tempdir;
use tsfile::device_id::DeviceID;
use tsfile::enums::TSDataType;
use tsfile::reader::query::Pagination;
use tsfile::reader::{TsFileSequenceReader, TsValue};

const PARTITION_MS: i64 = 604_800_000; // default 7-day time partition
const STEP_MS: i64 = 6_000; // 100k points * 6s fits inside one partition
const POINTS_PER_PARTITION: usize = 100_000;
const PARTITIONS: usize = 8;

fn root_session() -> ClientSession {
    ClientSession {
        session_id: 1,
        username: "root".to_string(),
        sql_dialect: SqlDialect::Tree,
        database: None,
        zone_id: "UTC".to_string(),
        statement_ids: Default::default(),
    }
}

fn insert_tablet(srv: &ClientRpcServer, times: &[i64], vals: Vec<Option<TsValue>>) {
    let mut ts_bytes = Vec::with_capacity(times.len() * 8);
    for t in times {
        ts_bytes.extend_from_slice(&t.to_be_bytes());
    }
    let req = TsInsertTabletReq {
        session_id: 1,
        prefix_path: "root.hist.d0".into(),
        measurements: vec!["temp".into()],
        values: encode_tablet_column(TSDataType::Double, &vals).into(),
        timestamps: ts_bytes.into(),
        types: vec![TSDataType::Double as i32],
        size: times.len() as i32,
        is_aligned: Some(false),
        write_to_table: None,
        column_categories: None,
        compress_type: None,
        encoding_types: None,
        is_compressed: None,
    };
    execute_tree_insert_tablet(&req, &srv.tree_schema, &srv.storage, &srv.tree_write_config)
        .unwrap();
}

fn run_sql(srv: &ClientRpcServer, sess: &ClientSession, sql: &str) -> TsBlock {
    let resp = execute_tree_statement(
        sql,
        sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(resp.status.code, 200, "{sql}: {:?}", resp.status.message);
    TsBlock::deserialize_from_bytes(&resp.query_result.unwrap()[0]).unwrap()
}

#[test]
fn limit_query_cost_does_not_grow_with_history_across_partitions() {
    let dir = tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();
    run_sql_status(&srv, &sess, "CREATE DATABASE root.hist");

    // 8 partitions x 100k points, one sealed sequence TsFile per partition.
    for p in 0..PARTITIONS {
        let base = p as i64 * PARTITION_MS;
        let times: Vec<i64> = (0..POINTS_PER_PARTITION)
            .map(|i| base + i as i64 * STEP_MS)
            .collect();
        let vals = times
            .iter()
            .map(|t| Some(TsValue::Double((t / STEP_MS % 1000) as f64)))
            .collect();
        insert_tablet(&srv, &times, vals);
        srv.storage.flush_all().unwrap();
    }

    // Out-of-order overwrite of an early timestamp lands in a later unsequence file.
    // File skipping must still visit it because its start time precedes the LIMIT window.
    let overwritten_ts = 5 * STEP_MS;
    insert_tablet(&srv, &[overwritten_ts], vec![Some(TsValue::Double(999.0))]);
    srv.storage.flush_all().unwrap();

    let reg = srv.storage.get_or_open_tree_region("root.hist").unwrap();
    let (seq_paths, unseq_count) = {
        let r = reg.lock();
        let seq: Vec<_> = r
            .tsfile_manager()
            .all_sequence_files()
            .iter()
            .map(|f| f.tsfile_path.clone())
            .collect();
        (seq, r.tsfile_manager().all_unsequence_files().len())
    };
    assert_eq!(seq_paths.len(), PARTITIONS);
    assert_eq!(unseq_count, 1);

    // Correctness: first 20 rows, with the unsequence overwrite applied.
    let blk = run_sql(&srv, &sess, "SELECT temp FROM root.hist.d0 LIMIT 20");
    assert_eq!(blk.position_count(), 20);
    for (i, t) in blk.times.iter().enumerate() {
        assert_eq!(*t, i as i64 * STEP_MS);
    }
    let dev = DeviceID::from_path_str("root.hist.d0").unwrap();
    let first = reg
        .lock()
        .query_series_with_limit(&dev, "temp", None, Some(20))
        .unwrap();
    assert_eq!(first[5], (overwritten_ts, TsValue::Double(999.0)));

    // Correctness: a window that crosses into the second partition.
    let blk = run_sql(
        &srv,
        &sess,
        &format!(
            "SELECT temp FROM root.hist.d0 LIMIT 10 OFFSET {}",
            POINTS_PER_PARTITION - 5
        ),
    );
    assert_eq!(blk.position_count(), 10);
    assert_eq!(blk.times[4], (POINTS_PER_PARTITION as i64 - 1) * STEP_MS);
    assert_eq!(blk.times[5], PARTITION_MS);

    // Full scan still returns every point exactly once.
    let full = reg.lock().query_series(&dev, "temp", None).unwrap();
    assert_eq!(full.len(), PARTITIONS * POINTS_PER_PARTITION);

    // Cost comparison: the previous reader loaded every overlapping TsFile in full on
    // each query. Emulate that and compare with the current LIMIT 20 path.
    const ITERS: u32 = 30;
    let t_old = Instant::now();
    for _ in 0..ITERS {
        for p in &seq_paths {
            let r = TsFileSequenceReader::from_bytes(std::fs::read(p).unwrap()).unwrap();
            let q = r
                .query_series(&dev, "temp", None, Pagination::new(0, Some(20)))
                .unwrap();
            assert!(!q.points.is_empty());
        }
    }
    let old_avg = t_old.elapsed() / ITERS;

    let t_new = Instant::now();
    for _ in 0..ITERS {
        let pts = reg
            .lock()
            .query_series_with_limit(&dev, "temp", None, Some(20))
            .unwrap();
        assert_eq!(pts.len(), 20);
    }
    let new_avg = t_new.elapsed() / ITERS;

    let total_bytes: u64 = seq_paths
        .iter()
        .map(|p| std::fs::metadata(p).unwrap().len())
        .sum();
    eprintln!(
        "[HISTORY] {} points in {} seq files ({:.1} MiB): whole-file reads per query = {:?}, current LIMIT 20 = {:?}",
        PARTITIONS * POINTS_PER_PARTITION,
        seq_paths.len(),
        total_bytes as f64 / (1024.0 * 1024.0),
        old_avg,
        new_avg
    );
    assert!(
        new_avg < old_avg,
        "LIMIT query ({new_avg:?}) should be cheaper than whole-file reads ({old_avg:?})"
    );
}

fn run_sql_status(srv: &ClientRpcServer, sess: &ClientSession, sql: &str) {
    let resp = execute_tree_statement(
        sql,
        sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(resp.status.code, 200, "{sql}: {:?}", resp.status.message);
}

#[test]
fn file_backed_reader_matches_in_memory_reader() {
    let dir = tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();
    run_sql_status(&srv, &sess, "CREATE DATABASE root.hist");
    let times: Vec<i64> = (0..200_000).map(|i| i as i64).collect();
    let vals = times
        .iter()
        .map(|t| Some(TsValue::Double(*t as f64 * 0.5)))
        .collect();
    insert_tablet(&srv, &times, vals);
    srv.storage.flush_all().unwrap();

    let reg = srv.storage.get_or_open_tree_region("root.hist").unwrap();
    let path = reg.lock().tsfile_manager().all_sequence_files()[0]
        .tsfile_path
        .clone();
    let dev = DeviceID::from_path_str("root.hist.d0").unwrap();

    let file_reader = TsFileSequenceReader::open(&path).unwrap();
    let mem_reader = TsFileSequenceReader::from_bytes(std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        file_reader.dump_to_canonical_json().unwrap(),
        mem_reader.dump_to_canonical_json().unwrap()
    );
    for pg in [
        Pagination::unlimited(),
        Pagination::new(0, Some(20)),
        Pagination::new(150_000, Some(7)),
    ] {
        let a = file_reader.query_series(&dev, "temp", None, pg).unwrap();
        let b = mem_reader.query_series(&dev, "temp", None, pg).unwrap();
        assert_eq!(a.points, b.points);
    }

    // Truncated files must still be rejected without reading past the end.
    let truncated = dir.path().join("truncated.tsfile");
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&truncated, &bytes[..bytes.len() / 2]).unwrap();
    assert!(TsFileSequenceReader::open(&truncated).is_err());
}
