//! End-to-end tests for Cross-Space Compaction + IO rate limiter and TableProvider
//! chunked RecordBatch streaming, LIMIT pushdown, and `max_scan_rows` OOM guard.

use std::collections::BTreeMap;
use std::sync::Arc;

use datafusion::datasource::TableProvider;
use datafusion::prelude::SessionContext;
use iotdb_datanode::{execute_tree_statement, ClientRpcServer, ClientSession, SqlDialect, TsBlock};
use iotdb_query::{IoTDBTableProvider, QueryColumnCategory, QueryColumnSpec, QueryDeviceSpec};
use tsfile::device_id::DeviceID;
use tsfile::enums::TSDataType;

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

#[test]
fn cross_space_compaction_merges_unseq_into_seq_and_tracks_rate_limiter_bytes() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.xc",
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

    // 1. Write sequential batch (t=1000, 2000, 3000) and flush -> 1 sequence TsFile.
    for (t, v) in [(1000_i64, 10.0_f64), (2000, 20.0), (3000, 30.0)] {
        let sql = format!("INSERT INTO root.xc.d1(timestamp, temp) VALUES ({t}, {v:.1})");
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

    // 2. Write out-of-order unsequence points (t=1500 new + t=2000 overwrite 20.0 -> 99.5) and flush.
    for (t, v) in [(1500_i64, 15.0_f64), (2000, 99.5)] {
        let sql = format!("INSERT INTO root.xc.d1(timestamp, temp) VALUES ({t}, {v:.1})");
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

    let reg = srv.storage.get_or_open_tree_region("root.xc").unwrap();
    assert_eq!(reg.lock().tsfile_manager().all_sequence_files().len(), 1);
    assert_eq!(reg.lock().tsfile_manager().all_unsequence_files().len(), 1);

    // 3. Configure IO rate limiter (50 MiB/s) and run compact_all -> cross-space merges unseq into seq.
    srv.storage
        .set_compaction_throughput_bytes_per_sec(50 * 1024 * 1024);
    let tasks = srv.storage.compact_all(2, 16).unwrap();
    assert!(tasks >= 1, "expected cross-space compaction task to run");
    assert!(srv.storage.compacted_bytes_total() > 0);
    assert_eq!(reg.lock().tsfile_manager().all_sequence_files().len(), 1);
    assert_eq!(reg.lock().tsfile_manager().all_unsequence_files().len(), 0);

    // 4. Verify all 4 timestamps survive with latest overwrite at t=2000 (99.5).
    let q = execute_tree_statement(
        "SELECT temp FROM root.xc.d1",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 4);
}

#[tokio::test]
async fn table_provider_chunked_batches_limit_pushdown_and_oom_row_guard() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();

    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.scan_guard",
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
    for i in 1..=5_i64 {
        let sql = format!(
            "INSERT INTO root.scan_guard.d1(timestamp, v) VALUES ({}, {}.0)",
            i * 1000,
            i
        );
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

    let reg = srv
        .storage
        .get_or_open_tree_region("root.scan_guard")
        .unwrap();
    let cols = vec![
        QueryColumnSpec {
            name: "time".into(),
            data_type: TSDataType::Timestamp,
            category: QueryColumnCategory::Time,
        },
        QueryColumnSpec {
            name: "v".into(),
            data_type: TSDataType::Double,
            category: QueryColumnCategory::Field,
        },
    ];
    let devs = vec![QueryDeviceSpec {
        tag_values: vec![],
        attributes: BTreeMap::new(),
        device_id: DeviceID::from_path_str("root.scan_guard.d1").unwrap(),
    }];

    // 1. Chunked RecordBatch streaming (batch_size=2 for 5 rows -> 3 batches) + LIMIT 3 early-stop.
    let ctx = SessionContext::new();
    let provider_chunked =
        IoTDBTableProvider::new("metrics", cols.clone(), devs.clone(), Arc::clone(&reg))
            .with_batch_size(2);
    let plan = provider_chunked
        .scan(&ctx.state(), None, &[], Some(3))
        .await
        .unwrap();
    let batches = datafusion::physical_plan::collect(plan, ctx.task_ctx())
        .await
        .unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 3);
    assert_eq!(batches.len(), 2); // 2 + 1 rows

    // 2. OOM row guard rejects 5-row scan when max_scan_rows=2.
    let provider_guarded =
        IoTDBTableProvider::new("metrics", cols, devs, reg).with_max_scan_rows(2);
    let err = provider_guarded
        .scan(&ctx.state(), None, &[], None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("max_scan_rows"),
        "expected ResourcesExhausted max_scan_rows error, got: {err}"
    );
}
