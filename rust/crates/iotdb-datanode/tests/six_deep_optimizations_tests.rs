//! End-to-end verification tests for the 6 deep performance & production optimizations:
//! 1. `ORDER BY TIME DESC LIMIT N` reverse early-stop pushdown (+ cold `SELECT LAST`).
//! 2. `ChunkMetadata::Statistics` zero-decompression aggregation pushdown with dirty-window fallback.
//! 3. Off-lock MVCC `RegionSeriesSnapshot` reads with RAII `PinnedFilesGuard`.
//! 4. TsFile $O(\log D + \log M)$ B-Tree index binary search + `TsFileReaderCache` LRU & eviction.
//! 5. Streaming chunk-iterative Compaction (`StreamingSeriesMerger` & `StreamingAlignedDeviceMerger`).
//! 6. Unified REST/RPC/MQTT counters, live MemTable memory gauge, and Prometheus latency histograms.

use std::sync::Arc;
use std::time::Instant;

use iotdb_datanode::{
    encode_tablet_column, execute_tree_insert_tablet, execute_tree_statement, ClientRpcServer,
    ClientSession, MetricsRegistry, RestServer, SqlDialect, TsBlock,
};
use iotdb_plan_serde::{DeleteDataNode, WritePlanNode};
use iotdb_storage::{SeriesAggOp, COMPACTION_MAX_POINTS_PER_CHUNK};
use iotdb_thrift::client::{TsExecuteStatementReq, TsInsertTabletReq};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::device_id::DeviceID;
use tsfile::enums::TSDataType;
use tsfile::reader::query::Pagination;
use tsfile::reader::{TsFileSequenceReader, TsValue};

const PARTITION_MS: i64 = 604_800_000;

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

fn insert_f64_tablet(
    srv: &ClientRpcServer,
    device: &str,
    measurement: &str,
    times: &[i64],
    vals: Vec<Option<TsValue>>,
    aligned: bool,
) {
    let mut ts_bytes = Vec::with_capacity(times.len() * 8);
    for t in times {
        ts_bytes.extend_from_slice(&t.to_be_bytes());
    }
    let req = TsInsertTabletReq {
        session_id: 1,
        prefix_path: device.to_string().into(),
        measurements: vec![measurement.to_string().into()],
        values: encode_tablet_column(TSDataType::Double, &vals).into(),
        timestamps: ts_bytes.into(),
        types: vec![TSDataType::Double as i32],
        size: times.len() as i32,
        is_aligned: Some(aligned),
        write_to_table: None,
        column_categories: None,
        compress_type: None,
        encoding_types: None,
        is_compressed: None,
    };
    execute_tree_insert_tablet(&req, &srv.tree_schema, &srv.storage, &srv.tree_write_config)
        .unwrap();
}

fn run_tree_sql(srv: &ClientRpcServer, sess: &ClientSession, sql: &str) -> TsBlock {
    let resp = execute_tree_statement(
        sql,
        sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(
        resp.status.code, 200,
        "{sql} failed: {:?}",
        resp.status.message
    );
    TsBlock::deserialize_from_bytes(&resp.query_result.unwrap()[0]).unwrap()
}

#[test]
fn opt1_and_opt2_reverse_limit_pushdown_and_zero_decompression_agg_statistics() {
    let dir = tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.opt",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        )
        .status
        .code,
        200
    );

    // Write 4 partitions x 150,000 points = 600,000 points; compact within each partition so
    // each partition has 1 TsFile with ceil(150_000 / 65_536) == 3 chunks (12 chunks total).
    let pts_per_part = 150_000usize;
    let step_ms = 2_000i64;
    let mut expected_sum = 0.0f64;
    for p in 0..4usize {
        let base = p as i64 * PARTITION_MS;
        for sub in 0..2usize {
            let sub_len = pts_per_part / 2;
            let start_idx = sub * sub_len;
            let times: Vec<i64> = (0..sub_len)
                .map(|i| base + (start_idx + i) as i64 * step_ms)
                .collect();
            let vals: Vec<Option<TsValue>> = (0..sub_len)
                .map(|i| {
                    let v = ((p * pts_per_part + start_idx + i) % 1000) as f64 + 1.5;
                    expected_sum += v;
                    Some(TsValue::Double(v))
                })
                .collect();
            insert_f64_tablet(&srv, "root.opt.d0", "temp", &times, vals, false);
            srv.storage.flush_all().unwrap();
        }
    }
    srv.storage.compact_all(2, 10).unwrap();

    let reg = srv.storage.get_or_open_tree_region("root.opt").unwrap();
    let dev = DeviceID::from_path_str("root.opt.d0").unwrap();
    let newest_tsfile = {
        let r = reg.lock();
        let files = r.tsfile_manager().all_sequence_files();
        assert_eq!(files.len(), 4);
        files.last().unwrap().tsfile_path.clone()
    };

    // 1a. Direct TsFile reverse pagination scans ONLY the tail chunk (`chunks_scanned == 1`).
    let reader = TsFileSequenceReader::open(&newest_tsfile).unwrap();
    let rev_q = reader
        .query_series_desc(&dev, "temp", None, Pagination::new(0, Some(20)))
        .unwrap();
    assert_eq!(rev_q.points.len(), 20);
    assert_eq!(
        rev_q.stats.chunks_scanned, 1,
        "query_series_desc LIMIT 20 must decode only the final chunk"
    );
    let max_ts = 3 * PARTITION_MS + (pts_per_part as i64 - 1) * step_ms;
    assert_eq!(rev_q.points[0].0, max_ts);
    assert_eq!(rev_q.points[19].0, max_ts - 19 * step_ms);

    // 1b. Tree SQL `ORDER BY TIME DESC LIMIT 20 OFFSET 5` & cold `SELECT LAST`.
    let t_desc = Instant::now();
    let blk_desc = run_tree_sql(
        &srv,
        &sess,
        "SELECT temp FROM root.opt.d0 ORDER BY TIME DESC LIMIT 20 OFFSET 5",
    );
    let desc_elapsed = t_desc.elapsed();
    assert_eq!(blk_desc.position_count(), 20);
    assert_eq!(blk_desc.times[0], max_ts - 5 * step_ms);
    assert_eq!(blk_desc.times[19], max_ts - 24 * step_ms);

    // Clear LastCache to force a cold storage lookup on `SELECT LAST` -> O(1) reverse limit 1!
    let cold_last_cache = iotdb_query::TreeLastCache::new();
    let last_resp = execute_tree_statement(
        "SELECT LAST temp FROM root.opt.d0",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &cold_last_cache,
    );
    assert_eq!(last_resp.status.code, 200);
    let last_blk = TsBlock::deserialize_from_bytes(&last_resp.query_result.unwrap()[0]).unwrap();
    assert_eq!(last_blk.times, vec![max_ts]);

    // 2a. Pure zero-decompression `ChunkMetadata::Statistics` aggregation across all 12 chunks (600,000 points)!
    let t_agg = Instant::now();
    for op in [
        SeriesAggOp::Count,
        SeriesAggOp::Sum,
        SeriesAggOp::Avg,
        SeriesAggOp::MinValue,
        SeriesAggOp::MaxValue,
        SeriesAggOp::FirstValue,
        SeriesAggOp::LastValue,
    ] {
        let res = reg
            .lock()
            .aggregate_series(&dev, "temp", TSDataType::Double, op, None)
            .unwrap();
        assert_eq!(
            res.chunks_decoded, 0,
            "clean compacted chunks must require ZERO page decompression for {op:?}"
        );
        assert_eq!(res.chunks_stat_pushed, 12);
        if op == SeriesAggOp::Count {
            assert_eq!(res.value, Some(TsValue::Int64(600_000)));
        } else if op == SeriesAggOp::Sum {
            let Some(TsValue::Double(s)) = res.value else {
                panic!("expected Double sum");
            };
            assert!((s - expected_sum).abs() < 1e-3);
        }
    }
    let agg_elapsed = t_agg.elapsed();

    // 2b. Hybrid dirty-window fallback: add an unsequence overwrite + live MemTable point + `.mods2` delete
    //     and verify SQL aggregations remain 100% exact while interior chunks STILL push Statistics!
    insert_f64_tablet(
        &srv,
        "root.opt.d0",
        "temp",
        &[10 * step_ms],
        vec![Some(TsValue::Double(50_000.0))],
        false,
    );
    srv.storage.flush_all().unwrap(); // creates 1 unseq TsFile in partition 0
                                      // Live un-flushed MemTable point at max_ts + step_ms
    insert_f64_tablet(
        &srv,
        "root.opt.d0",
        "temp",
        &[max_ts + step_ms],
        vec![Some(TsValue::Double(-99.5))],
        false,
    );
    // Delete timestamp 0 via `.mods2`
    reg.lock()
        .write(&WritePlanNode::DeleteData(DeleteDataNode {
            plan_node_id: "del-0".to_string(),
            paths: vec!["root.opt.d0.temp".to_string()],
            start_time: 0,
            end_time: 0,
            search_index: 0,
        }))
        .unwrap();

    let hybrid = reg
        .lock()
        .aggregate_series(&dev, "temp", TSDataType::Double, SeriesAggOp::Count, None)
        .unwrap();
    // 600,000 - 1 deleted + 0 net from overwrite + 1 new MemTable point = 600,000!
    assert_eq!(hybrid.value, Some(TsValue::Int64(600_000)));
    assert!(
        hybrid.chunks_stat_pushed >= 9,
        "partitions 1..3 (9 chunks) must still take zero-decompression Statistics fast path, got {}",
        hybrid.chunks_stat_pushed
    );

    let sql_agg = run_tree_sql(
        &srv,
        &sess,
        "SELECT count(temp), min_value(temp), max_value(temp), last_value(temp) FROM root.opt.d0",
    );
    assert_eq!(sql_agg.position_count(), 1);
    assert_eq!(sql_agg.columns[0].values[0], Some(TsValue::Int64(600_000)));
    assert_eq!(sql_agg.columns[1].values[0], Some(TsValue::Double(-99.5)));
    assert_eq!(
        sql_agg.columns[2].values[0],
        Some(TsValue::Double(50_000.0))
    );
    assert_eq!(sql_agg.columns[3].values[0], Some(TsValue::Double(-99.5)));

    eprintln!(
        "[OPT1+2] 600K pts: ORDER BY TIME DESC LIMIT 20 = {:?}, 7 zero-decompress aggs = {:?}",
        desc_elapsed, agg_elapsed
    );
}

#[test]
fn opt3_opt4_opt5_mvcc_offlock_snapshot_btree_cache_and_streaming_aligned_compaction() {
    let dir = tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();
    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.wide",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        )
        .status
        .code,
        200
    );

    // Opt 4: Write 120 devices x 12 measurements in one TsFile to exercise multi-node B-Tree
    // device & measurement binary search + TsFileReaderCache hit tracking.
    for d in 0..120usize {
        let dev_path = format!("root.wide.d{d:03}");
        let mut ts_bytes = Vec::with_capacity(16);
        ts_bytes.extend_from_slice(&1000i64.to_be_bytes());
        ts_bytes.extend_from_slice(&2000i64.to_be_bytes());
        let mut measurements = Vec::with_capacity(12);
        let mut types = Vec::with_capacity(12);
        let mut values = Vec::new();
        for m in 0..12usize {
            measurements.push(format!("s{m:02}").into());
            types.push(TSDataType::Double as i32);
            let col = encode_tablet_column(
                TSDataType::Double,
                &[
                    Some(TsValue::Double((d * 100 + m) as f64)),
                    Some(TsValue::Double((d * 100 + m) as f64 + 0.5)),
                ],
            );
            values.extend_from_slice(&col);
        }
        let req = TsInsertTabletReq {
            session_id: 1,
            prefix_path: dev_path.into(),
            measurements,
            values: values.into(),
            timestamps: ts_bytes.into(),
            types,
            size: 2,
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
    srv.storage.flush_all().unwrap();

    let reg = srv.storage.get_or_open_tree_region("root.wide").unwrap();
    let target_dev = DeviceID::from_path_str("root.wide.d087").unwrap();
    for _ in 0..5 {
        let blk = run_tree_sql(&srv, &sess, "SELECT s09 FROM root.wide.d087");
        assert_eq!(blk.position_count(), 2);
        assert_eq!(blk.columns[0].values[0], Some(TsValue::Double(8709.0)));
    }
    let (hits, misses) = {
        let r = reg.lock();
        let c = r.tsfile_manager().reader_cache();
        (c.hits(), c.misses())
    };
    assert_eq!(misses, 1, "TsFile should be opened from disk only once");
    assert!(
        hits >= 4,
        "subsequent queries must hit TsFileReaderCache, got {hits}"
    );

    // Opt 3: Capture MVCC snapshot under lock, drop lock immediately, and prove TsFiles are pinned
    // so concurrent foreground writes + flushes + compaction cannot delete the snapshot's files!
    let (snap, pinned_path) = {
        let r = reg.lock();
        let p = r.tsfile_manager().all_sequence_files()[0]
            .tsfile_path
            .clone();
        let s = r.snapshot_series(&target_dev, "s09", None);
        assert!(r.tsfile_manager().is_pinned(&p));
        (s, p)
    };
    // Region lock is NOT held here! Concurrent writes + flush + compact proceed freely:
    insert_f64_tablet(
        &srv,
        "root.wide.d087",
        "s09",
        &[3000],
        vec![Some(TsValue::Double(9999.0))],
        false,
    );
    srv.storage.flush_all().unwrap();
    // Attempt compaction while `snap` pins file 0 -> pinned file must remain untouched on disk!
    let _ = srv.storage.compact_all(2, 10).unwrap();
    assert!(
        pinned_path.exists(),
        "pinned MVCC snapshot TsFile must survive concurrent compaction"
    );

    // Snapshot exhibits strict MVCC point-in-time isolation (sees the 2 rows at snapshot capture time):
    let snap_pts = snap.scan_asc(None, None).unwrap();
    assert_eq!(snap_pts.len(), 2);
    // `snap` was consumed and dropped -> RAII guard automatically unpinned `pinned_path` without locking DataRegion!
    assert!(!reg.lock().tsfile_manager().is_pinned(&pinned_path));
    // Now compaction can merge both files and evict old handles from TsFileReaderCache!
    let compacted = srv.storage.compact_all(2, 10).unwrap();
    assert!(compacted >= 1);

    // Opt 5: Streaming aligned multi-column compaction across > COMPACTION_MAX_POINTS_PER_CHUNK rows
    // with out-of-order overwrites and sparse nulls.
    let aligned_rows = COMPACTION_MAX_POINTS_PER_CHUNK + 10_000; // 75,536 -> 2 chunks
    for batch in 0..2usize {
        let half = aligned_rows / 2;
        let base = (batch * half) as i64 * 10;
        let mut ts_bytes = Vec::with_capacity(half * 8);
        let mut c1 = Vec::with_capacity(half);
        let mut c2 = Vec::with_capacity(half);
        for i in 0..half {
            let ts = base + i as i64 * 10;
            ts_bytes.extend_from_slice(&ts.to_be_bytes());
            c1.push(Some(TsValue::Double(ts as f64)));
            c2.push(if i % 3 == 0 {
                None
            } else {
                Some(TsValue::Double(ts as f64 * 2.0))
            });
        }
        let mut values = encode_tablet_column(TSDataType::Double, &c1);
        values.extend_from_slice(&encode_tablet_column(TSDataType::Double, &c2));
        let req = TsInsertTabletReq {
            session_id: 1,
            prefix_path: "root.wide.aligned_dev".into(),
            measurements: vec!["v1".into(), "v2".into()],
            values: values.into(),
            timestamps: ts_bytes.into(),
            types: vec![TSDataType::Double as i32, TSDataType::Double as i32],
            size: half as i32,
            is_aligned: Some(true),
            write_to_table: None,
            column_categories: None,
            compress_type: None,
            encoding_types: None,
            is_compressed: None,
        };
        execute_tree_insert_tablet(&req, &srv.tree_schema, &srv.storage, &srv.tree_write_config)
            .unwrap();
        srv.storage.flush_all().unwrap();
    }
    // Unseq overwrite at ts = 20
    insert_f64_tablet(
        &srv,
        "root.wide.aligned_dev",
        "v1",
        &[20],
        vec![Some(TsValue::Double(777_777.0))],
        true,
    );
    srv.storage.flush_all().unwrap();
    srv.storage.compact_all(2, 10).unwrap();

    let blk_aligned_desc = run_tree_sql(
        &srv,
        &sess,
        "SELECT v1, v2 FROM root.wide.aligned_dev ORDER BY TIME DESC LIMIT 5",
    );
    assert_eq!(blk_aligned_desc.position_count(), 5);
    assert_eq!(blk_aligned_desc.times[0], (aligned_rows as i64 - 1) * 10);

    let blk_overwritten = run_tree_sql(
        &srv,
        &sess,
        "SELECT v1 FROM root.wide.aligned_dev WHERE time = 20",
    );
    assert_eq!(
        blk_overwritten.columns[0].values[0],
        Some(TsValue::Double(777_777.0))
    );
}

#[tokio::test]
async fn opt6_rest_and_rpc_observability_counters_live_memtable_memory_and_histograms() {
    let dir = tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let metrics = MetricsRegistry::from_server(Arc::clone(&srv));

    let rest = Arc::new(RestServer::new(Arc::clone(&srv)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let rest_task = tokio::spawn(async move {
        let _ = rest.serve(listener, rx).await;
    });

    // Base64("root:root") == "cm9vdDpyb290"
    let auth = "cm9vdDpyb290";

    async fn send_http(addr: std::net::SocketAddr, req: &str) -> String {
        let mut s = TcpStream::connect(addr).await.unwrap();
        s.write_all(req.as_bytes()).await.unwrap();
        let mut out = Vec::new();
        s.read_to_end(&mut out).await.unwrap();
        String::from_utf8_lossy(&out).to_string()
    }

    // 1. Unauthorized REST request -> increments rest_requests_total + audit_auth_failures_total
    let r401 = send_http(
        addr,
        "POST /rest/v2/query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}",
    )
    .await;
    assert!(r401.contains("401 Unauthorized"));

    // 2. Authorized REST DDL + Write -> increments write_duration_seconds + buffers MemTable bytes
    for sql in [
        "CREATE DATABASE root.m",
        "INSERT INTO root.m.d1(timestamp, temp) VALUES (1000, 25.5)",
    ] {
        let body = format!("{{\"sql\":\"{sql}\"}}");
        let req = format!(
            "POST /rest/v2/nonQuery HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {auth}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        let resp = send_http(addr, &req).await;
        assert!(resp.contains("\"code\":200"), "{resp}");
    }

    // 3. Authorized REST Query -> increments query_duration_seconds
    let qbody = "{\"sql\":\"SELECT temp FROM root.m.d1\"}";
    let qreq = format!(
        "POST /rest/v2/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {auth}\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{qbody}",
        qbody.len()
    );
    let qresp = send_http(addr, &qreq).await;
    assert!(qresp.contains("25.5"), "{qresp}");

    // 4. Direct RPC statement -> also records query_duration_seconds
    let sid = srv
        .sessions
        .open_session("root", Some("root"), "UTC", SqlDialect::Tree, None)
        .unwrap();
    let rpc_resp = srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: "SELECT temp FROM root.m.d1".into(),
        statement_id: 1,
        fetch_size: None,
        timeout: None,
        enable_redirect_query: None,
        jdbc_query: None,
    });
    assert_eq!(rpc_resp.status.code, 200);

    let prom = metrics.render_prometheus();
    assert!(prom.contains("iotdb_rust_rest_requests_total 4"), "{prom}");
    assert!(
        prom.contains("iotdb_rust_audit_auth_failures_total 1"),
        "{prom}"
    );
    assert!(
        prom.contains("iotdb_rust_write_duration_seconds_count 2"),
        "{prom}"
    );
    assert!(
        prom.contains("iotdb_rust_query_duration_seconds_count 2"),
        "{prom}"
    );
    assert!(
        prom.contains("iotdb_rust_query_duration_seconds_bucket{le=\"+Inf\"} 2"),
        "{prom}"
    );

    // Live MemTable bytes must now flow into `iotdb_rust_memory_used_bytes` (> 0)!
    let mem_used: u64 = prom
        .lines()
        .find_map(|l| l.strip_prefix("iotdb_rust_memory_used_bytes "))
        .unwrap()
        .parse()
        .unwrap();
    let memtable_bytes: u64 = prom
        .lines()
        .find_map(|l| l.strip_prefix("iotdb_rust_memtable_bytes "))
        .unwrap()
        .parse()
        .unwrap();
    assert!(memtable_bytes > 0);
    assert!(
        mem_used >= memtable_bytes,
        "memory_used_bytes ({mem_used}) must include live memtable_bytes ({memtable_bytes})"
    );

    let _ = tx.send(true);
    let _ = rest_task.await;
}
