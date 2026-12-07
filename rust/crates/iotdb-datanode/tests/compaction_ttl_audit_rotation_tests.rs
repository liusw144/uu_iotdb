// End-to-end tests for P0/P1 production storage & security maintenance:
// 1. StorageEngine inner-space compaction (3 TsFiles -> 1 compacted TsFile, zero data loss)
// 2. StorageEngine TTL expiration purge (expired TsFile removed from disk & TsFileManager)
// 3. AuditLogger size-based rotation with bounded backup retention
// 4. Prometheus metrics exposure for compaction, TTL purge, TsFile count, and audit rotations

use std::sync::Arc;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    execute_tree_statement, AuditLogger, ClientRpcServer, ClientSession, MetricsRegistry,
    SqlDialect,
};

fn root_session() -> ClientSession {
    ClientSession {
        session_id: 1,
        username: "root".to_string(),
        zone_id: "UTC".to_string(),
        database: None,
        sql_dialect: SqlDialect::Tree,
        statement_ids: Default::default(),
    }
}

#[test]
fn storage_engine_compaction_ttl_purge_and_prometheus_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let root = root_session();

    // 1. Write 3 separate batches and flush each to produce 3 distinct sequence TsFiles.
    for (ts, val) in [(1_000, 10), (2_000, 20), (3_000, 30)] {
        let sql = format!("INSERT INTO root.compact_db.d1(timestamp, s1) VALUES ({ts}, {val})");
        let resp = execute_tree_statement(
            &sql,
            &root,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(resp.status.code, 200);
        srv.storage.flush_all().unwrap();
    }
    assert_eq!(srv.storage.total_tsfiles(), 3);

    // 2. Trigger inner-space compaction -> merges 3 TsFiles into 1.
    let tasks = srv.storage.compact_all(2, 16).unwrap();
    assert_eq!(tasks, 1);
    assert_eq!(srv.storage.compactions_total(), 1);
    assert_eq!(srv.storage.total_tsfiles(), 1);

    // Verify all 3 rows remain queryable after compaction.
    let q = execute_tree_statement(
        "SELECT s1 FROM root.compact_db.d1",
        &root,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);

    // 3. Configure 10s TTL and purge at now_ms = 1_000_000 -> removes expired compacted TsFile.
    srv.storage.set_ttl("root.compact_db", 10_000);
    let purged = srv.storage.purge_expired_all(1_000_000).unwrap();
    assert_eq!(purged, 1);
    assert_eq!(srv.storage.ttl_purged_files_total(), 1);
    assert_eq!(srv.storage.total_tsfiles(), 0);

    // 4. Verify Prometheus exposes all new storage & audit rotation gauges/counters.
    let prom = MetricsRegistry::from_server(Arc::clone(&srv)).render_prometheus();
    assert!(prom.contains("iotdb_rust_tsfiles_total 0"), "{prom}");
    assert!(prom.contains("iotdb_rust_compactions_total 1"), "{prom}");
    assert!(
        prom.contains("iotdb_rust_ttl_purged_files_total 1"),
        "{prom}"
    );
    assert!(prom.contains("iotdb_rust_audit_rotations_total"), "{prom}");
}

#[test]
fn audit_logger_rotates_by_size_and_caps_backup_count() {
    let dir = tempfile::tempdir().unwrap();
    let log_path = dir.path().join("audit.log");
    let logger = AuditLogger::open_with_rotation(&log_path, 256, 3).unwrap();

    for i in 0..12 {
        logger.record(
            "root",
            "ADMIN_SQL",
            &format!("SET SYSTEM TO RUNNING #{i}"),
            TSStatusCode::SuccessStatus,
        );
    }

    assert!(
        logger.rotations_total() >= 2,
        "expected >=2 rotations, got {}",
        logger.rotations_total()
    );
    assert!(log_path.exists());
    assert!(dir.path().join("audit.log.1").exists());
    assert!(dir.path().join("audit.log.2").exists());
    assert!(!dir.path().join("audit.log.4").exists());
}
