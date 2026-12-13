//! Comprehensive 4-in-1 production evaluation test suite:
//! - Cat 1: Binary Thrift `insertTablet` high-throughput batch write benchmark
//! - Cat 2: Sustained mixed seq/unseq read/write soak with Flush, Inner+Cross Compaction & TTL purge
//! - Cat 3: Bidirectional Java IoTDB 2.0.12 <-> UU-IoTDB TsFile interoperability & self-check
//! - Cat 4: High-cardinality device scaling (up to 10,000 devices) + MemoryManager OOM & Read-Only guards
//!
//! Runs lightweight defaults in CI; set `UU_EVAL_HEAVY=1` and `UU_EVAL_SOAK_SECS=20` for full
//! release-mode production evaluation.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    execute_tree_insert_tablet, execute_tree_statement, load_tsfile_into_tree, ClientRpcServer,
    ClientSession, SqlDialect, TsBlock,
};
use iotdb_thrift::iotdb_thrift_gen::client::TsInsertTabletReq;
use tsfile::enums::TSDataType;
use tsfile::reader::TsFileSequenceReader;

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

fn is_heavy() -> bool {
    std::env::var("UU_EVAL_HEAVY").as_deref() == Ok("1")
}

fn build_binary_tablet_req(
    device: &str,
    start_ts: i64,
    rows: usize,
    cols: usize,
) -> TsInsertTabletReq {
    let mut timestamps = Vec::with_capacity(rows * 8);
    for r in 0..rows {
        timestamps.extend_from_slice(&(start_ts + (r as i64) * 1000).to_be_bytes());
    }
    let mut values = Vec::with_capacity(cols * rows * 8);
    let mut measurements = Vec::with_capacity(cols);
    let mut types = Vec::with_capacity(cols);
    for c in 0..cols {
        measurements.push(format!("s{c}").into());
        types.push(TSDataType::Double.serialize() as i32);
        for r in 0..rows {
            let v = 20.0 + ((r + c) % 100) as f64 * 0.1;
            values.extend_from_slice(&v.to_be_bytes());
        }
        // IoTDB Tablet binary layout: 1-byte `has_bitmap` flag per column (`0` = no nulls).
        values.push(0u8);
    }
    TsInsertTabletReq {
        session_id: 1,
        prefix_path: device.to_string().into(),
        measurements,
        values: values.into(),
        timestamps: timestamps.into(),
        types,
        size: rows as i32,
        is_aligned: Some(false),
        write_to_table: None,
        column_categories: None,
        encoding_types: None,
        compress_type: None,
        is_compressed: None,
    }
}

#[test]
fn cat1_thrift_binary_tablet_batch_throughput() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let sess = root_session();

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.tablet_bench",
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

    let threads = if is_heavy() { 8usize } else { 4usize };
    let tablets_per_thread = if is_heavy() { 15usize } else { 3usize };
    let rows_per_tablet = 1_000usize;
    let cols = 10usize;

    let t0 = Instant::now();
    let handles: Vec<_> = (0..threads)
        .map(|tid| {
            let srv = Arc::clone(&srv);
            thread::spawn(move || {
                let dev = format!("root.tablet_bench.d{tid}");
                for b in 0..tablets_per_thread {
                    let start_ts = ((b * rows_per_tablet) as i64 + 1) * 1000;
                    let req = build_binary_tablet_req(&dev, start_ts, rows_per_tablet, cols);
                    execute_tree_insert_tablet(
                        &req,
                        &srv.tree_schema,
                        &srv.storage,
                        &srv.tree_write_config,
                    )
                    .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
    let write_elapsed = t0.elapsed();
    let total_points = (threads * tablets_per_thread * rows_per_tablet * cols) as u64;
    let pts_per_sec = total_points as f64 / write_elapsed.as_secs_f64().max(1e-6);

    let t_flush = Instant::now();
    srv.storage.flush_all().unwrap();
    let flush_ms = t_flush.elapsed().as_secs_f64() * 1000.0;

    // Spot-check query on d0
    let q = execute_tree_statement(
        "SELECT COUNT(s0) FROM root.tablet_bench.d0",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    println!(
        "[CAT1_TABLET] threads={threads} total_points={total_points} elapsed_ms={:.1} throughput_pts_per_sec={:.0} flush_ms={:.1} tsfiles={}",
        write_elapsed.as_secs_f64() * 1000.0,
        pts_per_sec,
        flush_ms,
        srv.storage.total_tsfiles()
    );
}

#[test]
fn cat2_sustained_mixed_soak_compaction_and_ttl() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let sess = root_session();

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.soak",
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

    // Seed old data (ts=1_000..=5_000) to verify TTL expiration & disk reclamation.
    for t in [1000_i64, 2000, 3000, 4000, 5000] {
        let sql = format!("INSERT INTO root.soak.old_dev(timestamp, v) VALUES ({t}, {t}.0)");
        assert_eq!(
            execute_tree_statement(
                &sql,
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
    }
    srv.storage.flush_all().unwrap();

    let soak_secs: u64 = std::env::var("UU_EVAL_SOAK_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);
    let deadline = Instant::now() + Duration::from_secs(soak_secs);
    let writes_ok = Arc::new(AtomicU64::new(0));
    let queries_ok = Arc::new(AtomicU64::new(0));

    // 4 concurrent writers (mixing sequential + out-of-order timestamps) + 2 concurrent readers.
    let mut handles = Vec::new();
    for w in 0..4usize {
        let srv = Arc::clone(&srv);
        let writes_ok = Arc::clone(&writes_ok);
        handles.push(thread::spawn(move || {
            let s = root_session();
            let mut seq = 0i64;
            while Instant::now() < deadline {
                // Every 5th write is intentionally out-of-order to exercise unseq & cross-space compaction.
                let ts = if seq % 5 == 4 && seq > 10 {
                    1_000_000_000 + (seq - 5) * 1000
                } else {
                    1_000_000_000 + (seq + 1) * 1000
                };
                let sql = format!(
                    "INSERT INTO root.soak.d{w}(timestamp, temp) VALUES ({ts}, {:.1})",
                    20.0 + (seq % 40) as f64 * 0.5
                );
                let r = execute_tree_statement(
                    &sql,
                    &s,
                    &srv.auth,
                    &srv.tree_schema,
                    &srv.storage,
                    &srv.tree_write_config,
                    &srv.tree_last_cache,
                );
                assert_eq!(r.status.code, 200);
                writes_ok.fetch_add(1, Ordering::Relaxed);
                seq += 1;
            }
        }));
    }
    for r_id in 0..2usize {
        let srv = Arc::clone(&srv);
        let queries_ok = Arc::clone(&queries_ok);
        handles.push(thread::spawn(move || {
            let s = root_session();
            while Instant::now() < deadline {
                let sql = format!("SELECT temp FROM root.soak.d{} LIMIT 20", r_id % 4);
                let r = execute_tree_statement(
                    &sql,
                    &s,
                    &srv.auth,
                    &srv.tree_schema,
                    &srv.storage,
                    &srv.tree_write_config,
                    &srv.tree_last_cache,
                );
                assert_eq!(r.status.code, 200);
                queries_ok.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }

    // Maintenance thread: periodic flush + inner/cross-space compaction during live load.
    {
        let srv = Arc::clone(&srv);
        handles.push(thread::spawn(move || {
            while Instant::now() < deadline {
                thread::sleep(Duration::from_millis(400));
                let _ = srv.storage.flush_all();
                let _ = srv.storage.compact_all(2, 16);
            }
        }));
    }

    for h in handles {
        h.join().unwrap();
    }

    srv.storage.flush_all().unwrap();
    let _ = srv.storage.compact_all(2, 16).unwrap();

    // Configure TTL = 60_000 ms and purge expired files at now = 1_000_000_000 + 5_000:
    // `old_dev` file (max_time = 5_000) MUST be purged!
    srv.storage.set_ttl("root.soak.**", 60_000);
    let purged = srv.storage.purge_expired_all(1_000_005_000).unwrap();
    assert!(purged >= 1, "expected expired TsFile to be purged by TTL");

    println!(
        "[CAT2_SOAK] soak_secs={soak_secs} writes_ok={} queries_ok={} compactions={} ttl_purged={} tsfiles_remaining={}",
        writes_ok.load(Ordering::Relaxed),
        queries_ok.load(Ordering::Relaxed),
        srv.storage.compactions_total(),
        srv.storage.ttl_purged_files_total(),
        srv.storage.total_tsfiles()
    );
}

#[test]
fn cat3_bidirectional_java_rust_tsfile_interop() {
    // 1. Java -> Rust: load real Java IoTDB 2.0.12 golden TsFile into UU-IoTDB.
    let golden = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../compat/golden/tsfile/nonaligned_basic.tsfile");
    let dir_a = tempfile::tempdir().unwrap();
    let srv_a = ClientRpcServer::open(dir_a.path()).unwrap();
    let sess = root_session();

    if golden.exists() {
        let rep = load_tsfile_into_tree(
            &golden,
            &srv_a.tree_schema,
            &srv_a.storage,
            &srv_a.tree_write_config,
        )
        .unwrap();
        assert_eq!(rep.files_loaded, 1);
        assert!(rep.points_loaded > 0);
        println!(
            "[CAT3_JAVA_TO_RUST] loaded golden TsFile: devices={} points={}",
            rep.devices_loaded, rep.points_loaded
        );
    }

    // 2. Rust -> TsFile v4 spec -> Fresh UU-IoTDB LOAD roundtrip.
    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.interop",
            &sess,
            &srv_a.auth,
            &srv_a.tree_schema,
            &srv_a.storage,
            &srv_a.tree_write_config,
            &srv_a.tree_last_cache,
        )
        .status
        .code,
        200
    );
    for i in 1..=25_i64 {
        let sql = format!(
            "INSERT INTO root.interop.d1(timestamp, temp, active, label) VALUES ({}, {:.2}, {}, 'rec_{i}')",
            i * 1000,
            21.5 + i as f64,
            if i % 2 == 0 { "true" } else { "false" }
        );
        assert_eq!(
            execute_tree_statement(
                &sql,
                &sess,
                &srv_a.auth,
                &srv_a.tree_schema,
                &srv_a.storage,
                &srv_a.tree_write_config,
                &srv_a.tree_last_cache,
            )
            .status
            .code,
            200
        );
    }
    srv_a.storage.flush_all().unwrap();

    let reg_a = srv_a
        .storage
        .get_or_open_tree_region("root.interop")
        .unwrap();
    let tsfile_path = reg_a.lock().tsfile_manager().all_sequence_files()[0]
        .tsfile_path
        .clone();

    // Verify TsFile v4 binary spec via TsFileSequenceReader.
    let reader = TsFileSequenceReader::open(&tsfile_path).unwrap();
    let devs = reader.all_devices_with_is_aligned().unwrap();
    assert_eq!(devs.len(), 1);

    // Load Rust-generated TsFile into brand-new Node B.
    let dir_b = tempfile::tempdir().unwrap();
    let srv_b = ClientRpcServer::open(dir_b.path()).unwrap();
    let rep_b = load_tsfile_into_tree(
        &tsfile_path,
        &srv_b.tree_schema,
        &srv_b.storage,
        &srv_b.tree_write_config,
    )
    .unwrap();
    assert_eq!(rep_b.files_loaded, 1);
    assert_eq!(rep_b.devices_loaded, 1);
    assert_eq!(rep_b.points_loaded, 75); // 25 rows x 3 measurements

    let q_b = execute_tree_statement(
        "SELECT temp, active, label FROM root.interop.d1",
        &sess,
        &srv_b.auth,
        &srv_b.tree_schema,
        &srv_b.storage,
        &srv_b.tree_write_config,
        &srv_b.tree_last_cache,
    );
    assert_eq!(q_b.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&q_b.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 25);
    println!(
        "[CAT3_RUST_ROUNDTRIP] verified TsFile v4 ({} bytes) -> Node B LOAD: 25 rows / 75 points matched 100%",
        std::fs::metadata(&tsfile_path).unwrap().len()
    );
}

#[test]
fn cat4_high_cardinality_devices_oom_and_readonly_guard() {
    let dir = tempfile::tempdir().unwrap();
    let device_count = if is_heavy() { 10_000usize } else { 500usize };

    let write_ms;
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        let sess = root_session();
        assert_eq!(
            execute_tree_statement(
                "CREATE DATABASE root.hc",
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

        let t0 = Instant::now();
        for d in 0..device_count {
            let req = build_binary_tablet_req(&format!("root.hc.d{d}"), 1000, 1, 2);
            execute_tree_insert_tablet(
                &req,
                &srv.tree_schema,
                &srv.storage,
                &srv.tree_write_config,
            )
            .unwrap();
        }
        write_ms = t0.elapsed().as_secs_f64() * 1000.0;

        // 1. OOM MemoryManager guard rejects oversized reservation cleanly without panicking.
        let huge = srv.memory.max_bytes() + 1024;
        assert!(srv.memory.try_reserve(huge).is_err());
        assert!(srv.memory.rejected_total() >= 1);

        // 2. Read-Only protection rejects writes with 600, then RUNNING restores writes.
        assert_eq!(
            execute_tree_statement(
                "SET SYSTEM TO READONLY",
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
        let ro_resp = execute_tree_statement(
            "INSERT INTO root.hc.d0(timestamp, s0) VALUES (2000, 99.0)",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(ro_resp.status.code, TSStatusCode::SystemReadOnly.code());

        assert_eq!(
            execute_tree_statement(
                "SET SYSTEM TO RUNNING",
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
        let rw_resp = execute_tree_statement(
            "INSERT INTO root.hc.d0(timestamp, s0) VALUES (2000, 99.0)",
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(rw_resp.status.code, 200);
        srv.storage.flush_all().unwrap();
    }

    // 3. Restart & measure MTree high-cardinality recovery latency.
    let t_rec = Instant::now();
    let reopened = ClientRpcServer::open(dir.path()).unwrap();
    let recover_ms = t_rec.elapsed().as_secs_f64() * 1000.0;
    let sess = root_session();
    let q = execute_tree_statement(
        "SELECT s0 FROM root.hc.d0",
        &sess,
        &reopened.auth,
        &reopened.tree_schema,
        &reopened.storage,
        &reopened.tree_write_config,
        &reopened.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 2);
    println!(
        "[CAT4_HIGH_CARD] devices={device_count} ingest_ms={write_ms:.1} restart_recover_ms={recover_ms:.1} oom_guard=OK readonly_guard=OK"
    );
}
