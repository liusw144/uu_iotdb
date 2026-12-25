// End-to-end verification for M3.5:
// 1. `LOAD '<tsfile>'` (Tree & Table models, ON_SUCCESS='delete|none', DATABASE_LEVEL,
//    DATABASE_NAME with/without `root.` prefix, hard-link/copy staging)
// 2. Lock-free non-blocking `SHOW DISK_USAGE [FROM <pattern>]` (verified under held DataRegion lock)
// 3. Per-database `SET/SHOW/UNSET SPACE QUOTA` read-only enforcement (Tree & Table + restart persistence)
// 4. `LOAD CONFIGURATION` hot reload of `slow_query_ms`, `query_timeout_ms`, `memtable_flush_mb`,
//    and `memory_budget_mb` + RBAC enforcement

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, TsBlock};
use iotdb_thrift::client::{
    TsExecuteStatementReq, TsExecuteStatementResp, TsOpenSessionReq, TsProtocolVersion,
};
use iotdb_thrift::pilota::AHashMap;
use tempfile::TempDir;
use tsfile::reader::TsValue;

fn open_session(srv: &ClientRpcServer, user: &str, pass: &str, dialect: &str) -> i64 {
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), dialect.to_string().into());
    let resp = srv.open_session_req(TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "UTC".into(),
        username: user.to_string().into(),
        password: Some(pass.to_string().into()),
        configuration: Some(cfg),
    });
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    resp.session_id.unwrap()
}

fn exec_sql(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: sql.to_string().into(),
        statement_id: 1,
        ..Default::default()
    })
}

fn must_ok(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    let resp = exec_sql(srv, sid, sql);
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "SQL failed: {sql}\nstatus: {:?}",
        resp.status
    );
    resp
}

fn decode_rows(resp: &TsExecuteStatementResp) -> Vec<Vec<Option<TsValue>>> {
    let mut rows = Vec::new();
    for raw in resp.query_result.as_deref().unwrap_or(&[]) {
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
        let n = blk.times.len();
        for r in 0..n {
            let mut row = Vec::with_capacity(blk.columns.len());
            for c in &blk.columns {
                row.push(c.values[r].clone());
            }
            rows.push(row);
        }
    }
    rows
}

fn as_str(v: &Option<TsValue>) -> String {
    match v {
        Some(TsValue::String(b) | TsValue::Text(b)) => {
            String::from_utf8_lossy(b.values()).into_owned()
        }
        other => panic!("expected string, got {other:?}"),
    }
}

fn as_i64(v: &Option<TsValue>) -> i64 {
    match v {
        Some(TsValue::Int64(x) | TsValue::Timestamp(x)) => *x,
        Some(TsValue::Int32(x)) => *x as i64,
        other => panic!("expected i64, got {other:?}"),
    }
}

fn as_bool(v: &Option<TsValue>) -> bool {
    match v {
        Some(TsValue::Boolean(b)) => *b,
        other => panic!("expected bool, got {other:?}"),
    }
}

fn golden_tsfile(name: &str) -> PathBuf {
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let p = manifest
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("compat")
        .join("golden")
        .join("tsfile")
        .join(name);
    assert!(p.exists(), "missing golden TsFile: {}", p.display());
    p
}

fn sql_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

#[test]
fn ops_load_tsfile_tree_table_delete_and_root_prefix() {
    let dir = TempDir::new().unwrap();
    let src_dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();

    // 1. Tree LOAD with ON_SUCCESS='delete' and DATABASE_LEVEL=1.
    let tree_copy1 = src_dir.path().join("load_del.tsfile");
    fs::copy(golden_tsfile("nonaligned_basic.tsfile"), &tree_copy1).unwrap();
    assert!(tree_copy1.exists());

    let tree_sid = open_session(&srv, "root", "root", "tree");
    must_ok(
        &srv,
        tree_sid,
        &format!(
            "LOAD '{}' ON_SUCCESS='delete' DATABASE_LEVEL=1",
            sql_path(&tree_copy1)
        ),
    );
    assert!(
        !tree_copy1.exists(),
        "ON_SUCCESS='delete' must remove source .tsfile after successful LOAD"
    );
    let tree_rows = decode_rows(&must_ok(&srv, tree_sid, "SELECT * FROM root.**"));
    assert!(
        !tree_rows.is_empty(),
        "loaded Tree TsFile data must be queryable"
    );

    // 2. Tree LOAD with ON_SUCCESS='none' and existing `root.` prefix in DATABASE_NAME.
    let tree_copy2 = src_dir.path().join("load_keep.tsfile");
    fs::copy(golden_tsfile("nonaligned_basic.tsfile"), &tree_copy2).unwrap();
    must_ok(
        &srv,
        tree_sid,
        &format!(
            "LOAD '{}' ON_SUCCESS='none' DATABASE_NAME='root.prefixed_sg'",
            sql_path(&tree_copy2)
        ),
    );
    assert!(
        tree_copy2.exists(),
        "ON_SUCCESS='none' must preserve source .tsfile"
    );
    let dbs: Vec<String> = decode_rows(&must_ok(&srv, tree_sid, "SHOW DATABASES"))
        .iter()
        .map(|r| as_str(&r[0]))
        .collect();
    assert!(dbs.contains(&"root.prefixed_sg".to_string()));
    assert!(!dbs.iter().any(|d| d.starts_with("root.root.")));

    // 3. Table LOAD into target database.
    let tbl_copy = src_dir.path().join("table_load.tsfile");
    fs::copy(golden_tsfile("table_basic.tsfile"), &tbl_copy).unwrap();
    let tbl_sid = open_session(&srv, "root", "root", "table");
    must_ok(
        &srv,
        tbl_sid,
        &format!(
            "LOAD '{}' ON_SUCCESS='none' DATABASE_NAME='loaded_tbl_db'",
            sql_path(&tbl_copy)
        ),
    );
    must_ok(&srv, tbl_sid, "USE loaded_tbl_db");
    let tbls = decode_rows(&must_ok(&srv, tbl_sid, "SHOW TABLES"));
    assert!(
        !tbls.is_empty(),
        "Table LOAD must register table in Catalog"
    );
    let loaded_tbl = as_str(&tbls[0][0]);
    let cnt = decode_rows(&must_ok(
        &srv,
        tbl_sid,
        &format!("SELECT COUNT(*) FROM {loaded_tbl}"),
    ));
    assert!(as_i64(&cnt[0][0]) > 0, "Table LOAD must ingest rows");
}

#[test]
fn ops_show_disk_usage_is_nonblocking_under_held_region_lock() {
    let dir = TempDir::new().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let sid = open_session(&srv, "root", "root", "tree");

    must_ok(&srv, sid, "CREATE DATABASE root.du_a");
    must_ok(&srv, sid, "CREATE DATABASE root.du_b");
    must_ok(
        &srv,
        sid,
        "INSERT INTO root.du_a.d1(timestamp, s1) VALUES (1000, 1.5), (2000, 2.5)",
    );
    must_ok(
        &srv,
        sid,
        "INSERT INTO root.du_b.d1(timestamp, s1) VALUES (1000, 9.5)",
    );
    must_ok(&srv, sid, "FLUSH");

    // Hold root.du_a's DataRegion mutex explicitly (simulating a long Compaction/Flush)
    // and verify `SHOW DISK_USAGE` from another thread completes immediately without blocking!
    let reg_a = srv.storage.get_or_open_tree_region("root.du_a").unwrap();
    let _held = reg_a.lock();

    let srv_bg = Arc::clone(&srv);
    let t0 = Instant::now();
    let handle = std::thread::spawn(move || {
        let sid_bg = open_session(&srv_bg, "root", "root", "tree");
        let resp_a = must_ok(&srv_bg, sid_bg, "SHOW DISK_USAGE FROM root.du_a");
        let resp_all = must_ok(&srv_bg, sid_bg, "SHOW DISK_USAGE FROM root.**");
        (decode_rows(&resp_a), decode_rows(&resp_all))
    });
    let (rows_a, rows_all) = handle.join().unwrap();
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "SHOW DISK_USAGE must not block on DataRegion lock: {elapsed:?}"
    );

    assert_eq!(rows_a.len(), 1);
    assert_eq!(as_str(&rows_a[0][0]), "root.du_a");
    assert!(as_i64(&rows_a[0][1]) > 0, "expected positive TsFileBytes");
    assert!(as_i64(&rows_a[0][2]) >= 1, "expected >= 1 TsFileCount");
    assert!(rows_all.len() >= 2);
}

#[test]
fn ops_space_quota_enforcement_and_restart_persistence() {
    let dir = TempDir::new().unwrap();
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        let tree_sid = open_session(&srv, "root", "root", "tree");
        let tbl_sid = open_session(&srv, "root", "root", "table");

        // Seed Tree DB and Table DB and flush so on-disk size exceeds 100 bytes.
        must_ok(&srv, tree_sid, "CREATE DATABASE root.q_tree");
        must_ok(
            &srv,
            tree_sid,
            "INSERT INTO root.q_tree.d1(timestamp, s1) VALUES (1000, 1.0), (2000, 2.0), (3000, 3.0)",
        );
        must_ok(&srv, tbl_sid, "CREATE DATABASE q_tbl");
        must_ok(&srv, tbl_sid, "USE q_tbl");
        must_ok(
            &srv,
            tbl_sid,
            "CREATE TABLE t1 (dev STRING TAG, v DOUBLE FIELD)",
        );
        must_ok(
            &srv,
            tbl_sid,
            "INSERT INTO t1(time, dev, v) VALUES (1000, 'd1', 1.0), (2000, 'd1', 2.0)",
        );
        must_ok(&srv, tree_sid, "FLUSH");

        // Configure tight 100B disk space quotas on both databases.
        must_ok(
            &srv,
            tree_sid,
            "SET SPACE QUOTA DISK_SIZE=100B ON root.q_tree",
        );
        must_ok(&srv, tbl_sid, "SET SPACE QUOTA DISK_SIZE=100B ON q_tbl");

        let quota_rows = decode_rows(&must_ok(&srv, tree_sid, "SHOW SPACE QUOTA root.q_tree"));
        assert_eq!(quota_rows.len(), 1);
        assert_eq!(as_str(&quota_rows[0][0]), "root.q_tree");
        assert_eq!(as_str(&quota_rows[0][1]), "100");
        assert!(as_i64(&quota_rows[0][2]) >= 100);
        assert!(as_bool(&quota_rows[0][5]), "quota should be exceeded");

        // Subsequent writes must fail with SpaceQuotaExceeded (1700)!
        let tree_rej = exec_sql(
            &srv,
            tree_sid,
            "INSERT INTO root.q_tree.d1(timestamp, s1) VALUES (4000, 4.0)",
        );
        assert_eq!(
            tree_rej.status.code,
            TSStatusCode::SpaceQuotaExceeded.code()
        );

        let tbl_rej = exec_sql(
            &srv,
            tbl_sid,
            "INSERT INTO t1(time, dev, v) VALUES (3000, 'd1', 3.0)",
        );
        assert_eq!(tbl_rej.status.code, TSStatusCode::SpaceQuotaExceeded.code());
    }

    // Restart DataNode: quotas must persist and still block writes until lifted!
    let srv2 = ClientRpcServer::open(dir.path()).unwrap();
    let tree_sid2 = open_session(&srv2, "root", "root", "tree");
    let tbl_sid2 = open_session(&srv2, "root", "root", "table");
    must_ok(&srv2, tbl_sid2, "USE q_tbl");

    let tree_still_rej = exec_sql(
        &srv2,
        tree_sid2,
        "INSERT INTO root.q_tree.d1(timestamp, s1) VALUES (5000, 5.0)",
    );
    assert_eq!(
        tree_still_rej.status.code,
        TSStatusCode::SpaceQuotaExceeded.code()
    );

    // Lift quotas -> writes immediately succeed again!
    must_ok(&srv2, tree_sid2, "UNSET SPACE QUOTA ON root.q_tree");
    must_ok(&srv2, tbl_sid2, "SET SPACE QUOTA DISK_SIZE=10MB ON q_tbl");
    must_ok(
        &srv2,
        tree_sid2,
        "INSERT INTO root.q_tree.d1(timestamp, s1) VALUES (5000, 5.0)",
    );
    must_ok(
        &srv2,
        tbl_sid2,
        "INSERT INTO t1(time, dev, v) VALUES (3000, 'd1', 3.0)",
    );
}

#[test]
fn ops_load_configuration_hot_reload_and_rbac() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let root_sid = open_session(&srv, "root", "root", "table");

    // Write runtime properties file into DataNode directory.
    let props_path = dir.path().join("iotdb-system.properties");
    fs::write(
        &props_path,
        "# Hot-reloaded runtime parameters\n\
         slow_query_ms=123\n\
         query_timeout_ms=4567\n\
         memtable_flush_mb=32\n\
         memory_budget_mb=128\n\
         compaction_throughput_mb_per_sec=16\n",
    )
    .unwrap();

    // Unprivileged user must be rejected with NoPermission (803).
    must_ok(&srv, root_sid, "CREATE USER bob 'bob_pw'");
    let bob_sid = open_session(&srv, "bob", "bob_pw", "table");
    let denied = exec_sql(&srv, bob_sid, "LOAD CONFIGURATION");
    assert_eq!(denied.status.code, TSStatusCode::NoPermission.code());

    // Admin executes LOAD CONFIGURATION -> all live runtime knobs update immediately.
    must_ok(&srv, root_sid, "LOAD CONFIGURATION ON LOCAL");
    assert_eq!(srv.query_manager.slow_query_threshold_ms(), 123);
    assert_eq!(srv.query_manager.query_timeout_ms(), 4567);
    assert_eq!(srv.storage.memtable_flush_threshold(), 32 * 1024 * 1024);
    assert_eq!(srv.memory.max_bytes(), 128 * 1024 * 1024);

    // Update properties again and reload via Tree dialect too!
    fs::write(&props_path, "slow_query_ms=999\nmemory_budget_mb=256\n").unwrap();
    let tree_sid = open_session(&srv, "root", "root", "tree");
    must_ok(&srv, tree_sid, "LOAD CONFIGURATION");
    assert_eq!(srv.query_manager.slow_query_threshold_ms(), 999);
    assert_eq!(srv.memory.max_bytes(), 256 * 1024 * 1024);
}
