// Production stability tests:
// 1. MemTable memory watermark auto-flush backpressure + Prometheus metrics
// 2. Abrupt crash (drop without flush/snapshot) -> full WAL + mlog recovery on reopen
// 3. Multi-threaded concurrent write + query + auto-flush + compaction integrity

use std::sync::Arc;

use iotdb_datanode::{
    execute_tree_statement, ClientRpcServer, ClientSession, MetricsRegistry, SqlDialect, TsBlock,
};

fn root_session(id: i64) -> ClientSession {
    ClientSession {
        session_id: id,
        username: "root".to_string(),
        zone_id: "UTC".to_string(),
        database: None,
        sql_dialect: SqlDialect::Tree,
        statement_ids: Default::default(),
    }
}

#[test]
fn memtable_watermark_triggers_backpressure_auto_flush_and_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    // Set a tight 256-byte threshold so writes quickly trigger backpressure auto-flush.
    srv.storage.set_memtable_flush_threshold(256);

    let sess = root_session(1);
    for i in 0..20 {
        let sql = format!(
            "INSERT INTO root.bp.d1(timestamp, s1, s2) VALUES ({}, {}, {:.2})",
            1_000 + i * 10,
            i,
            i as f64 * 1.5
        );
        let resp = execute_tree_statement(
            &sql,
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(resp.status.code, 200);
    }

    assert!(
        srv.storage.auto_flushes_total() >= 1,
        "expected >= 1 auto-flush, got {}",
        srv.storage.auto_flushes_total()
    );
    assert!(srv.storage.total_tsfiles() >= 1);

    let prom = MetricsRegistry::from_server(Arc::clone(&srv)).render_prometheus();
    assert!(prom.contains("iotdb_rust_memtable_bytes"), "{prom}");
    assert!(
        prom.contains(&format!(
            "iotdb_rust_auto_flushes_total {}",
            srv.storage.auto_flushes_total()
        )),
        "{prom}"
    );
}

#[test]
fn abrupt_crash_without_flush_recovers_uncommitted_wal_and_mtree() {
    let dir = tempfile::tempdir().unwrap();
    let expected_rows = 20usize;
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        // Disable auto-flush so all rows remain in MemTable + WAL only (zero TsFiles flushed).
        srv.storage.set_memtable_flush_threshold(0);
        let sess = root_session(1);
        for i in 0..expected_rows {
            let sql = format!(
                "INSERT INTO root.crash_db.d1(timestamp, temp) VALUES ({}, {:.1})",
                10_000 + i * 100,
                20.0 + i as f64
            );
            let resp = execute_tree_statement(
                &sql,
                &sess,
                &srv.auth,
                &srv.tree_schema,
                &srv.storage,
                &srv.tree_write_config,
                &srv.tree_last_cache,
            );
            assert_eq!(resp.status.code, 200);
        }
        assert_eq!(srv.storage.total_tsfiles(), 0);
        // Simulate abrupt crash: drop `srv` WITHOUT calling `flush_all()` or `snapshot()`.
    }

    // Reopen fresh DataNode on the same directory and verify 100% WAL + mlog recovery!
    let recovered = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session(2);
    let q = execute_tree_statement(
        "SELECT temp FROM root.crash_db.d1",
        &sess,
        &recovered.auth,
        &recovered.tree_schema,
        &recovered.storage,
        &recovered.tree_write_config,
        &recovered.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), expected_rows);
}

#[test]
fn concurrent_multithread_write_query_flush_compaction_stress() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    srv.storage.set_memtable_flush_threshold(1024);

    let threads = 4usize;
    let rows_per_thread = 30usize;
    let mut handles = Vec::new();
    for tid in 0..threads {
        let s = Arc::clone(&srv);
        handles.push(std::thread::spawn(move || {
            let sess = root_session(tid as i64 + 10);
            for r in 0..rows_per_thread {
                let sql = format!(
                    "INSERT INTO root.stress.d{tid}(timestamp, v) VALUES ({}, {})",
                    1_000 + r * 10,
                    tid * 100 + r
                );
                let resp = execute_tree_statement(
                    &sql,
                    &sess,
                    &s.auth,
                    &s.tree_schema,
                    &s.storage,
                    &s.tree_write_config,
                    &s.tree_last_cache,
                );
                assert_eq!(resp.status.code, 200);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    srv.storage.flush_all().unwrap();
    let _ = srv.storage.compact_all(2, 16).unwrap();

    let sess = root_session(99);
    for tid in 0..threads {
        let q = execute_tree_statement(
            &format!("SELECT v FROM root.stress.d{tid}"),
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(q.status.code, 200);
        let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0]).unwrap();
        assert_eq!(blk.position_count(), rows_per_thread);
    }
}
