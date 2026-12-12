// End-to-end verification tests for all 6 post-2.0.12 Apache IoTDB upstream fixes ported to Rust:
// 1. b8f49d4: TreeLastCache prevents poisoning by partial-region results
// 2. #19534 & #19395: LOAD & Pipe reject low-disk/read-only and validate TsFile integrity
// 3. #19508: TsFileManager pin/unpin protects historical TsFiles from concurrent Compaction
// 4. #19535: SubscriptionBroker fsync persistence & idempotent failover replay deduplication
// 5. #19522 & #19581: SHOW CREATE DATABASE/TIMESERIES & SELECT ... TZ('+08:00')
// 6. #19607 & #19577: RFC-4180 CSV parser preserving quotes & embedded commas

use iotdb_common::TSStatusCode;
use iotdb_datanode::{
    execute_tree_statement, import_tree_from_csv, load_tsfile_into_tree, ClientRpcServer,
    ClientSession, SqlDialect, TsBlock,
};
use iotdb_plugin_host::{
    PipeEvent, PipePayload, PipeSyncReceiver, SubscriptionBroker, TopicFormat, TopicMeta,
};
use iotdb_query::TreeLastCache;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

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
fn upstream_b8f49d4_last_cache_ignores_partial_region_results() {
    let cache = TreeLastCache::new();
    // Complete region result populates cache.
    assert!(cache.update_if_complete(
        "root.sg.d1.s1",
        1000,
        TsValue::Int64(10),
        TSDataType::Int64,
        true
    ));
    // Partial-region result with newer timestamp MUST NOT poison the cache!
    assert!(!cache.update_if_complete(
        "root.sg.d1.s1",
        2000,
        TsValue::Int64(999),
        TSDataType::Int64,
        false
    ));
    let (ts, val, _) = cache.get("root.sg.d1.s1").unwrap();
    assert_eq!(ts, 1000);
    assert_eq!(val, TsValue::Int64(10));
}

#[test]
fn upstream_19534_19395_load_and_pipe_disk_guard_and_tsfile_integrity() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();

    // 1. Corrupted TsFile fails with LoadFileError (1100) and clear diagnostics.
    let bad_tsfile = dir.path().join("corrupt.tsfile");
    std::fs::write(&bad_tsfile, b"NOT_A_TSFILE_BYTES").unwrap();
    let err = load_tsfile_into_tree(
        &bad_tsfile,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
    )
    .unwrap_err();
    assert_eq!(err.status_code(), TSStatusCode::LoadFileError);

    // 2. Read-only / low-disk mode rejects LOAD with SystemReadOnly (600).
    srv.storage.set_read_only(true);
    let ro_err = load_tsfile_into_tree(
        &bad_tsfile,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
    )
    .unwrap_err();
    assert_eq!(ro_err.status_code(), TSStatusCode::SystemReadOnly);

    // 3. PipeSyncReceiver rejects data transfers when read-only (low disk).
    let rx = PipeSyncReceiver::open(dir.path().join("pipe_stage"), "ms").unwrap();
    let hs = PipePayload::HandshakeV2 {
        timestamp_precision: "ms".into(),
        cluster_id: "c1".into(),
        username: "root".into(),
        password: "root".into(),
    }
    .to_frame();
    assert_eq!(rx.handle_frame(&hs).unwrap(), TSStatusCode::SuccessStatus);

    rx.set_read_only(true);
    let piece = PipePayload::TsFilePiece {
        file_name: "f1.tsfile".into(),
        start_offset: 0,
        piece_bytes: b"hello".to_vec(),
    }
    .to_frame();
    let pipe_err = rx.handle_frame(&piece).unwrap_err();
    assert_eq!(pipe_err.status_code(), TSStatusCode::SystemReadOnly);
}

#[test]
fn upstream_19508_compaction_skips_pinned_tsfiles() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();

    for (ts, v) in [(1000, 1), (2000, 2)] {
        let r = execute_tree_statement(
            &format!("INSERT INTO root.pin_db.d1(timestamp, s1) VALUES ({ts}, {v})"),
            &sess,
            &srv.auth,
            &srv.tree_schema,
            &srv.storage,
            &srv.tree_write_config,
            &srv.tree_last_cache,
        );
        assert_eq!(r.status.code, 200);
        srv.storage.flush_all().unwrap();
    }
    assert_eq!(srv.storage.total_tsfiles(), 2);

    // Pin one of the 2 TsFiles -> only 1 unpinned file remains, so compaction skips!
    let reg = srv.storage.get_or_open_tree_region("root.pin_db").unwrap();
    let pinned_path = reg.lock().tsfile_manager().all_sequence_files()[0]
        .tsfile_path
        .clone();
    reg.lock()
        .tsfile_manager_mut()
        .pin_file(pinned_path.clone());
    assert_eq!(srv.storage.compact_all(2, 16).unwrap(), 0);
    assert_eq!(srv.storage.total_tsfiles(), 2);

    // Unpin -> compaction now merges both TsFiles into 1!
    reg.lock().tsfile_manager_mut().unpin_file(&pinned_path);
    assert_eq!(srv.storage.compact_all(2, 16).unwrap(), 1);
    assert_eq!(srv.storage.total_tsfiles(), 1);
}

#[test]
fn upstream_19535_subscription_idempotent_replay_and_failover_persistence() {
    let dir = tempfile::tempdir().unwrap();
    let sub_dir = dir.path().join("subs");
    {
        let broker = SubscriptionBroker::open(&sub_dir).unwrap();
        broker
            .create_topic(TopicMeta {
                name: "t1".into(),
                path_pattern: "root.sg.**".into(),
                format: TopicFormat::TabletDataSet,
                attributes: Default::default(),
            })
            .unwrap();
        broker.subscribe("g1", "c1", "t1").unwrap();
        let ev1 = PipeEvent::Tablet {
            commit_index: 1,
            database: "root.sg".into(),
            device: "root.sg.d1".into(),
            payload: b"p1".to_vec(),
        };
        broker.publish("t1", ev1.clone()).unwrap();
        // Simulated failover duplicate replay of commit_index=1 must be deduplicated.
        broker.publish("t1", ev1).unwrap();
        broker
            .publish(
                "t1",
                PipeEvent::Tablet {
                    commit_index: 2,
                    database: "root.sg".into(),
                    device: "root.sg.d1".into(),
                    payload: b"p2".to_vec(),
                },
            )
            .unwrap();
        assert_eq!(broker.poll("g1", "t1", 10).unwrap().len(), 2);
        broker.commit("g1", "t1", 1).unwrap();
    }
    // Reopen after failover/restart: committed offset 1 survives, only commit_index=2 is polled.
    let reopened = SubscriptionBroker::open(&sub_dir).unwrap();
    assert_eq!(reopened.committed_offset("g1", "t1"), Some(1));
    let remaining = reopened.poll("g1", "t1", 10).unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].commit_index(), 2);
}

#[test]
fn upstream_19522_19581_19607_show_create_tz_clause_and_csv_quotes() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sess = root_session();

    // 1. Create DB + timeseries, verify SHOW CREATE DATABASE & SHOW CREATE TIMESERIES.
    assert_eq!(
        execute_tree_statement(
            "CREATE DATABASE root.meta_db",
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
    assert_eq!(
        execute_tree_statement(
            "CREATE TIMESERIES root.meta_db.d1.note WITH DATATYPE=TEXT, ENCODING=PLAIN",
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

    let sc_db = execute_tree_statement(
        "SHOW CREATE DATABASE root.meta_db",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(sc_db.status.code, 200);
    let blk_db = TsBlock::deserialize_from_bytes(&sc_db.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk_db.position_count(), 1);

    let sc_ts = execute_tree_statement(
        "SHOW CREATE TIMESERIES root.meta_db.d1.note",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(sc_ts.status.code, 200);
    let blk_ts = TsBlock::deserialize_from_bytes(&sc_ts.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk_ts.position_count(), 1);

    // 2. CSV import with quoted text preserving escaped double quotes & commas (#19607).
    let csv_path = dir.path().join("quoted.csv");
    std::fs::write(
        &csv_path,
        "Time,root.meta_db.d1.note\n1000,\"sensor \"\"A\"\", ok\"\n",
    )
    .unwrap();
    let imported = import_tree_from_csv(
        &csv_path,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
    )
    .unwrap();
    assert_eq!(imported, 1);

    // 3. Query with trailing TZ('+08:00') clause (#19581) and verify preserved quotes!
    let q = execute_tree_statement(
        "SELECT note FROM root.meta_db.d1 TZ('+08:00')",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(q.status.code, 200);
    let blk = TsBlock::deserialize_from_bytes(&q.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk.position_count(), 1);
    assert_eq!(
        blk.columns[0].values[0],
        Some(TsValue::Text(Binary::from_str_utf8("sensor \"A\", ok")))
    );
}
