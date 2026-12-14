use std::time::Instant;

use iotdb_datanode::{
    encode_tablet_column, execute_tree_insert_tablet, execute_tree_statement,
    parse_cgroup_memory_limit, resolve_effective_memory_budget_bytes, ClientRpcServer,
    ClientSession, SqlDialect, TsBlock, DEFAULT_MEMORY_BUDGET_BYTES,
};
use iotdb_plan_serde::{DeleteDataNode, WritePlanNode};
use iotdb_storage::COMPACTION_MAX_POINTS_PER_CHUNK;
use iotdb_thrift::client::TsInsertTabletReq;
use tempfile::tempdir;
use tsfile::device_id::DeviceID;
use tsfile::enums::TSDataType;
use tsfile::reader::query::Pagination;
use tsfile::reader::{TsFileSequenceReader, TsValue};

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
fn compaction_splits_large_history_into_bounded_chunks_and_limit_pushdown_is_exact() {
    let dir = tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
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

    // Write 150,000 points across 3 separate TsFiles (50,000 each) via binary Tablet API.
    let total_points: usize = 150_000;
    let batch_size: usize = 50_000;
    for batch in 0..3 {
        let base = (batch * batch_size) as i64;
        let mut ts_bytes = Vec::with_capacity(batch_size * 8);
        let mut vals = Vec::with_capacity(batch_size);
        for i in 0..batch_size {
            let ts = base + i as i64;
            ts_bytes.extend_from_slice(&ts.to_be_bytes());
            vals.push(Some(TsValue::Double(20.0 + (ts % 100) as f64 * 0.1)));
        }
        let col_bytes = encode_tablet_column(TSDataType::Double, &vals);
        let req = TsInsertTabletReq {
            session_id: 1,
            prefix_path: "root.soak.d0".into(),
            measurements: vec!["temp".into()],
            values: col_bytes.into(),
            timestamps: ts_bytes.into(),
            types: vec![TSDataType::Double as i32],
            size: batch_size as i32,
            is_aligned: Some(false),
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

    let reg = srv.storage.get_or_open_tree_region("root.soak").unwrap();
    assert_eq!(reg.lock().tsfile_manager().all_sequence_files().len(), 3);

    // Compact all 3 files into 1 TsFile; compaction must split chunks at COMPACTION_MAX_POINTS_PER_CHUNK.
    let compacted = srv.storage.compact_all(2, 10).unwrap();
    assert!(compacted >= 1);
    let tsfile_path = {
        let r = reg.lock();
        let seq_files = r.tsfile_manager().all_sequence_files();
        assert_eq!(seq_files.len(), 1);
        seq_files[0].tsfile_path.clone()
    };

    // Verify the compacted TsFile contains ceil(150_000 / 65_536) == 3 chunks (NOT 1 monolithic chunk).
    let dev = DeviceID::from_path_str("root.soak.d0").unwrap();
    let expected_chunks = total_points.div_ceil(COMPACTION_MAX_POINTS_PER_CHUNK);
    assert_eq!(expected_chunks, 3);
    let reader = TsFileSequenceReader::open(&tsfile_path).unwrap();
    let cm_map = reader.read_chunk_metadata_in_device(&dev).unwrap();
    let temp_chunks = cm_map.get("temp").expect("temp chunks must exist");
    assert_eq!(
        temp_chunks.len(),
        expected_chunks,
        "compaction should split {} points into {} bounded chunks",
        total_points,
        expected_chunks
    );

    // Verify TsFile-level Pagination early-stop only scans chunk 0 for LIMIT 20.
    let qres = reader
        .query_series(&dev, "temp", None, Pagination::new(0, Some(20)))
        .unwrap();
    assert_eq!(qres.points.len(), 20);
    assert_eq!(
        qres.stats.chunks_scanned, 1,
        "LIMIT 20 must stop after scanning only chunk 0"
    );
    assert_eq!(qres.points[0].0, 0);
    assert_eq!(qres.points[19].0, 19);

    // Verify DataRegion::query_series_with_limit returns exact first 20 points rapidly.
    let t0 = Instant::now();
    let limited = reg
        .lock()
        .query_series_with_limit(&dev, "temp", None, Some(20))
        .unwrap();
    let limit_elapsed = t0.elapsed();
    assert_eq!(limited.len(), 20);
    assert_eq!(limited[0].0, 0);
    assert_eq!(limited[19].0, 19);

    // Verify full scan still preserves 100% of all 150,000 points.
    let full = reg.lock().query_series(&dev, "temp", None).unwrap();
    assert_eq!(full.len(), total_points);
    assert_eq!(full.first().unwrap().0, 0);
    assert_eq!(full.last().unwrap().0, (total_points - 1) as i64);

    // Verify Tree SQL LIMIT + OFFSET pushdown and ORDER BY TIME DESC correctness.
    let t_sql = Instant::now();
    let resp_asc = execute_tree_statement(
        "SELECT temp FROM root.soak.d0 LIMIT 20 OFFSET 5",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    let sql_limit_elapsed = t_sql.elapsed();
    assert_eq!(resp_asc.status.code, 200);
    let blk_asc = TsBlock::deserialize_from_bytes(&resp_asc.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk_asc.position_count(), 20);
    assert_eq!(blk_asc.times[0], 5);
    assert_eq!(blk_asc.times[19], 24);

    let resp_desc = execute_tree_statement(
        "SELECT temp FROM root.soak.d0 ORDER BY TIME DESC LIMIT 5",
        &sess,
        &srv.auth,
        &srv.tree_schema,
        &srv.storage,
        &srv.tree_write_config,
        &srv.tree_last_cache,
    );
    assert_eq!(resp_desc.status.code, 200);
    let blk_desc = TsBlock::deserialize_from_bytes(&resp_desc.query_result.unwrap()[0]).unwrap();
    assert_eq!(blk_desc.position_count(), 5);
    assert_eq!(blk_desc.times[0], (total_points - 1) as i64);
    assert_eq!(blk_desc.times[4], (total_points - 5) as i64);

    // Verify `.mods2` deletion safety: deleting timestamps [0, 9] must NOT let LIMIT 20 return fewer than 20 rows.
    reg.lock()
        .write(&WritePlanNode::DeleteData(DeleteDataNode {
            plan_node_id: "del-1".to_string(),
            paths: vec!["root.soak.d0.temp".to_string()],
            start_time: 0,
            end_time: 9,
            search_index: 0,
        }))
        .unwrap();
    let after_del = reg
        .lock()
        .query_series_with_limit(&dev, "temp", None, Some(20))
        .unwrap();
    assert_eq!(after_del.len(), 20);
    assert_eq!(after_del[0].0, 10);
    assert_eq!(after_del[19].0, 29);

    eprintln!(
        "[REGRESSION] 150,000-point compacted TsFile -> {} chunks, region LIMIT 20 = {:?}, Tree SQL LIMIT 20 OFFSET 5 = {:?}",
        temp_chunks.len(),
        limit_elapsed,
        sql_limit_elapsed
    );
}

#[test]
fn cgroup_memory_limit_parsing_and_budget_resolution() {
    // cgroup v2 & v1 unlimited sentinels
    assert_eq!(parse_cgroup_memory_limit("max\n"), None);
    assert_eq!(parse_cgroup_memory_limit("MAX"), None);
    assert_eq!(parse_cgroup_memory_limit(""), None);
    assert_eq!(parse_cgroup_memory_limit("0\n"), None);
    assert_eq!(parse_cgroup_memory_limit("9223372036854771712\n"), None);

    // cgroup 256 MiB container limit
    let mib_256 = 256 * 1024 * 1024;
    assert_eq!(parse_cgroup_memory_limit("268435456\n"), Some(mib_256));

    // Auto-cap to 75% (192 MiB) when CLI flag is unset
    let (eff, capped) = resolve_effective_memory_budget_bytes(None, Some(mib_256));
    assert!(capped);
    assert_eq!(eff, 192 * 1024 * 1024);

    // Explicit CLI flag always honored
    let (eff_cli, capped_cli) = resolve_effective_memory_budget_bytes(Some(512), Some(mib_256));
    assert!(!capped_cli);
    assert_eq!(eff_cli, 512 * 1024 * 1024);

    // Large container (8 GiB) keeps default 2 GiB budget
    let gib_8 = 8 * 1024 * 1024 * 1024;
    let (eff_large, capped_large) = resolve_effective_memory_budget_bytes(None, Some(gib_8));
    assert!(!capped_large);
    assert_eq!(eff_large, DEFAULT_MEMORY_BUDGET_BYTES);

    // Tiny container (16 MiB) never exceeds cgroup limit itself
    let mib_16 = 16 * 1024 * 1024;
    let (eff_tiny, capped_tiny) = resolve_effective_memory_budget_bytes(None, Some(mib_16));
    assert!(capped_tiny);
    assert_eq!(eff_tiny, mib_16);
}
