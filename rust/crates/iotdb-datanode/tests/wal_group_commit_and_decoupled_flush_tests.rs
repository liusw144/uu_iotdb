//! Tests for 2-phase WAL Group Commit coalescing and 3-phase decoupled lock-free MemTable flush.

use std::sync::{Arc, Barrier};
use std::thread;

use iotdb_datanode::{execute_tree_statement, ClientRpcServer, ClientSession, SqlDialect, TsBlock};
use iotdb_plan_serde::{InsertRowNode, WritePlanNode};
use iotdb_wal::{recover_wal_dir, WALMode, WALNode, WALNodeConfig};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;

#[test]
fn wal_group_commit_coalesces_concurrent_sync_writers_into_fewer_fsyncs() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = WALNodeConfig::new(dir.path().join("wal"));
    cfg.wal_mode = WALMode::Sync;
    cfg.group_commit_wait_us = 2_000; // 2ms coalescing window for concurrent arrivals
    cfg.group_commit_max_batch = 64;

    let wal = Arc::new(WALNode::open(cfg).unwrap());
    let num_threads = 16usize;
    let writes_per_thread = 4usize;
    let barrier = Arc::new(Barrier::new(num_threads));

    let handles: Vec<_> = (0..num_threads)
        .map(|tid| {
            let wal = Arc::clone(&wal);
            let barrier = Arc::clone(&barrier);
            thread::spawn(move || {
                barrier.wait();
                for seq in 0..writes_per_thread {
                    let node = WritePlanNode::InsertRow(InsertRowNode {
                        plan_node_id: format!("t{tid}_{seq}"),
                        search_index: (tid * writes_per_thread + seq + 1) as i64,
                        device_path: format!("root.gc.d{tid}"),
                        is_aligned: false,
                        time: ((tid * 100 + seq + 1) * 1000) as i64,
                        schemas: vec![MeasurementSchema::new(
                            "s1",
                            TSDataType::Int32,
                            TSEncoding::Plain,
                            CompressionType::Uncompressed,
                            None,
                        )],
                        values: vec![Some(TsValue::Int32((tid * 100 + seq) as i32))],
                    });
                    wal.log(1, &node).unwrap();
                }
            })
        })
        .collect();

    for h in handles {
        h.join().unwrap();
    }

    let total_entries = (num_threads * writes_per_thread) as u64;
    assert_eq!(wal.group_committed_entries(), total_entries);
    // Group commit MUST coalesce concurrent sync writers so fsync_count is strictly fewer than total_entries.
    assert!(
        wal.fsync_count() < total_entries,
        "expected group commit coalescing: fsync_count={} vs total_entries={total_entries}",
        wal.fsync_count()
    );

    wal.close().unwrap();
    let recovered = recover_wal_dir(&dir.path().join("wal")).unwrap();
    assert_eq!(recovered.entries.len(), total_entries as usize);
}

#[test]
fn decoupled_three_phase_flush_allows_concurrent_reads_and_writes_without_visibility_gap() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = ClientSession {
        session_id: 1,
        username: "root".to_string(),
        sql_dialect: SqlDialect::Tree,
        database: None,
        zone_id: "UTC".to_string(),
        statement_ids: Default::default(),
    };

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.df",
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

    // 1. Insert batch A (t=1000..=3000)
    for t in [1000_i64, 2000, 3000] {
        let sql = format!("INSERT INTO root.df.d1(timestamp, temp) VALUES ({t}, {t}.0)");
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

    // 2. Phase 1: detach active MemTable into immutable_memtables and DROP the region lock.
    let reg = srv.storage.get_or_open_tree_region("root.df").unwrap();
    let tasks = {
        let mut g = reg.lock();
        let t = g.prepare_flush_tasks();
        assert_eq!(g.immutable_memtable_count(), 1);
        t
    };
    assert_eq!(tasks.len(), 1);

    // 3. While flush is in-flight (region lock is NOT held!), foreground writes & reads succeed
    // with ZERO visibility gap!
    assert_eq!(
        execute_tree_statement(
            "INSERT INTO root.df.d1(timestamp, temp) VALUES (4000, 4000.0)",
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
    let mid_query = execute_tree_statement(
        "SELECT temp FROM root.df.d1",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(mid_query.status.code, 200);
    let mid_blk = TsBlock::deserialize_from_bytes(&mid_query.query_result.unwrap()[0]).unwrap();
    assert_eq!(mid_blk.position_count(), 4);

    // 4. Phase 2 (off-lock disk I/O) + Phase 3 (atomic commit)
    for task in tasks {
        let done = task.execute().unwrap();
        reg.lock().commit_flush_result(done).unwrap();
    }
    assert_eq!(reg.lock().immutable_memtable_count(), 0);
    assert_eq!(srv.storage.total_tsfiles(), 1);

    // 5. All 4 points (3 from sealed TsFile + 1 from new active MemTable) remain readable.
    let final_query = execute_tree_statement(
        "SELECT temp FROM root.df.d1",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(final_query.status.code, 200);
    let final_blk = TsBlock::deserialize_from_bytes(&final_query.query_result.unwrap()[0]).unwrap();
    assert_eq!(final_blk.position_count(), 4);
}
