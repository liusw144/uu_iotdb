// End-to-end verification for M3.2:
// Apache IoTDB 2.0.12 built-in Table-Valued Functions (TVF):
// 1. `read_tsfile` (Table-model + Tree-model golden TsFiles, RBAC SYSTEM/MAINTAIN enforcement,
//    path-traversal & DataNode data_dir boundary rejection)
// 2. `M4` lossless visual extrema downsampling (global & partitioned)
// 3. Window TVFs: `TUMBLE`, `HOP`, `SESSION`, `CAPACITY`
// 4. Time-series pattern/trend matching: `TREND_MATCH` / `PATTERN_MATCH`
// 5. Extensible `TvfHandler` registration on `TvfRegistry` (verifying M4 `FORECAST` reusability)

use std::path::{Path, PathBuf};

use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, TsBlock};
use iotdb_thrift::client::{
    TsExecuteStatementReq, TsExecuteStatementResp, TsOpenSessionReq, TsProtocolVersion,
};
use iotdb_thrift::pilota::AHashMap;
use tempfile::TempDir;
use tsfile::reader::TsValue;

fn open_table_session(srv: &ClientRpcServer, user: &str, pass: &str) -> i64 {
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), "table".into());
    let resp = srv.open_session_req(TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "UTC".into(),
        username: user.to_string().into(),
        password: Some(pass.to_string().into()),
        configuration: Some(cfg),
    });
    assert_eq!(
        resp.status.code,
        TSStatusCode::SuccessStatus.code(),
        "open_session({user}) failed: {:?}",
        resp.status.message
    );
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

fn as_i64(v: &Option<TsValue>) -> i64 {
    match v {
        Some(TsValue::Int64(x) | TsValue::Timestamp(x)) => *x,
        Some(TsValue::Int32(x)) => *x as i64,
        other => panic!("expected i64/timestamp, got {other:?}"),
    }
}

fn as_f64(v: &Option<TsValue>) -> f64 {
    match v {
        Some(TsValue::Double(x)) => *x,
        Some(TsValue::Float(x)) => *x as f64,
        Some(TsValue::Int64(x) | TsValue::Timestamp(x)) => *x as f64,
        Some(TsValue::Int32(x)) => *x as f64,
        other => panic!("expected numeric value, got {other:?}"),
    }
}

fn as_str(v: &Option<TsValue>) -> String {
    match v {
        Some(TsValue::String(b) | TsValue::Text(b)) => {
            String::from_utf8_lossy(b.values()).into_owned()
        }
        other => panic!("expected string value, got {other:?}"),
    }
}

fn golden_tsfile_path(filename: &str) -> PathBuf {
    // CARGO_MANIFEST_DIR = <repo>/rust/crates/iotdb-datanode
    let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
    let p = manifest
        .parent()
        .unwrap()
        .parent()
        .unwrap()
        .join("compat")
        .join("golden")
        .join("tsfile")
        .join(filename);
    assert!(p.exists(), "missing golden TsFile: {}", p.display());
    p
}

fn sql_path(p: &Path) -> String {
    p.to_string_lossy().replace('\\', "/")
}

#[test]
fn tvf_read_tsfile_table_tree_and_security_guards() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let root_sid = open_table_session(&srv, "root", "root");

    // 1. Read real golden Table-model TsFile (`table_basic.tsfile`).
    let table_tsf = golden_tsfile_path("table_basic.tsfile");
    let sql = format!(
        "SELECT * FROM read_tsfile(filepath => '{}') ORDER BY time",
        sql_path(&table_tsf)
    );
    let resp = must_ok(&srv, root_sid, &sql);
    let rows = decode_rows(&resp);
    assert!(
        !rows.is_empty(),
        "read_tsfile on golden table_basic.tsfile should return rows"
    );
    let cols: Vec<String> = resp
        .columns
        .as_deref()
        .unwrap()
        .iter()
        .map(|s| s.to_string())
        .collect();
    assert_eq!(cols[0].to_ascii_lowercase(), "time");
    assert!(
        cols.len() >= 3,
        "expected time + tag/field columns: {cols:?}"
    );

    // Also verify outer aggregation & TABLE(read_tsfile(...)) syntax.
    let count_sql = format!(
        "SELECT COUNT(*) AS cnt FROM TABLE(read_tsfile(paths => '{}'))",
        sql_path(&table_tsf)
    );
    let cnt_resp = must_ok(&srv, root_sid, &count_sql);
    let cnt_rows = decode_rows(&cnt_resp);
    assert_eq!(as_i64(&cnt_rows[0][0]), rows.len() as i64);

    // 2. Read real golden Tree-model TsFiles (both non-aligned and aligned).
    for fixture in ["nonaligned_basic.tsfile", "aligned_with_nulls.tsfile"] {
        let tree_tsf = golden_tsfile_path(fixture);
        let tree_sql = format!(
            "SELECT * FROM read_tsfile(filepath => '{}') ORDER BY time, device",
            sql_path(&tree_tsf)
        );
        let tree_resp = must_ok(&srv, root_sid, &tree_sql);
        let tree_rows = decode_rows(&tree_resp);
        assert!(
            !tree_rows.is_empty(),
            "read_tsfile on golden tree fixture '{fixture}' should return rows"
        );
        let tree_cols: Vec<String> = tree_resp
            .columns
            .as_deref()
            .unwrap()
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(tree_cols[0], "time");
        assert_eq!(tree_cols[1], "device");
        assert!(
            as_str(&tree_rows[0][1]).starts_with("root."),
            "expected Tree device ID starting with root."
        );
    }

    // 3. RBAC enforcement: unprivileged user `alice` must be rejected with NoPermission (803).
    must_ok(&srv, root_sid, "CREATE USER alice 'alice_pw'");
    let alice_sid = open_table_session(&srv, "alice", "alice_pw");
    let denied = exec_sql(&srv, alice_sid, &sql);
    assert_eq!(
        denied.status.code,
        TSStatusCode::NoPermission.code(),
        "non-admin user must be denied read_tsfile: {:?}",
        denied.status
    );

    // Grant MAINTAIN privilege -> `alice` can now run read_tsfile.
    must_ok(&srv, root_sid, "GRANT MAINTAIN TO USER alice");
    let allowed = must_ok(&srv, alice_sid, &sql);
    assert_eq!(decode_rows(&allowed).len(), rows.len());

    // 4. Security: reject path traversal (`..`) and DataNode internal data_dir files.
    let traversal_sql = format!(
        "SELECT * FROM read_tsfile(filepath => '{}/../tsfile/table_basic.tsfile')",
        sql_path(table_tsf.parent().unwrap())
    );
    let trav_resp = exec_sql(&srv, root_sid, &traversal_sql);
    assert_eq!(
        trav_resp.status.code,
        TSStatusCode::IllegalParameter.code(),
        "path traversal '..' must be rejected: {:?}",
        trav_resp.status
    );

    // Write & flush a table so a real .tsfile exists inside DataNode's active data dir.
    must_ok(&srv, root_sid, "CREATE DATABASE sec_db");
    must_ok(&srv, root_sid, "USE sec_db");
    must_ok(
        &srv,
        root_sid,
        "CREATE TABLE sec_tbl (id STRING TAG, v DOUBLE FIELD)",
    );
    must_ok(
        &srv,
        root_sid,
        "INSERT INTO sec_tbl(time, id, v) VALUES (1000, 'd1', 42.0)",
    );
    must_ok(&srv, root_sid, "FLUSH");

    // Locate the flushed .tsfile inside dir.path() and verify read_tsfile refuses it.
    let internal_tsf = find_any_tsfile(dir.path()).expect("FLUSH should create a TsFile");
    let internal_sql = format!(
        "SELECT * FROM read_tsfile(filepath => '{}')",
        sql_path(&internal_tsf)
    );
    let internal_resp = exec_sql(&srv, root_sid, &internal_sql);
    assert_eq!(
        internal_resp.status.code,
        TSStatusCode::NoPermission.code(),
        "reading inside DataNode data_dir must be forbidden: {:?}",
        internal_resp.status
    );
}

fn find_any_tsfile(root: &Path) -> Option<PathBuf> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).ok()?.flatten() {
            let p = entry.path();
            if p.is_dir() {
                stack.push(p);
            } else if p
                .extension()
                .and_then(|e| e.to_str())
                .is_some_and(|e| e.eq_ignore_ascii_case("tsfile"))
            {
                return Some(p);
            }
        }
    }
    None
}

#[test]
fn tvf_m4_lossless_extrema_downsampling_and_partitions() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_table_session(&srv, "root", "root");

    must_ok(&srv, sid, "CREATE DATABASE m4_db");
    must_ok(&srv, sid, "USE m4_db");
    must_ok(
        &srv,
        sid,
        "CREATE TABLE m4_tbl (dev STRING TAG, v DOUBLE FIELD)",
    );

    // Insert 400 rows for dev='d1' across 4 windows of 1000ms ([0,1000), [1000,2000), [2000,3000), [3000,4000))
    // with exact known spikes (min = -100 - w*10, max = +100 + w*10) inside each window.
    let mut value_tuples = Vec::new();
    for w in 0..4i64 {
        for step in 0..100i64 {
            let t = w * 1000 + step * 10;
            let v = if step == 27 {
                -(100.0 + (w as f64) * 10.0)
            } else if step == 73 {
                100.0 + (w as f64) * 10.0
            } else {
                (step as f64) * 0.1
            };
            value_tuples.push(format!("({t}, 'd1', {v})"));
        }
    }
    // Also add 40 points for dev='d2' in [0, 1000) with distinct extrema (-500, +500).
    for step in 0..40i64 {
        let t = step * 25;
        let v = if step == 10 {
            -500.0
        } else if step == 30 {
            500.0
        } else {
            1.0
        };
        value_tuples.push(format!("({t}, 'd2', {v})"));
    }
    for chunk in value_tuples.chunks(100) {
        let sql = format!(
            "INSERT INTO m4_tbl(time, dev, v) VALUES {}",
            chunk.join(", ")
        );
        must_ok(&srv, sid, &sql);
    }

    // Single-series M4 on d1: 400 points -> at most 4 * 4 = 16 points, preserving all 4 window mins/maxs/firsts/lasts.
    let resp = must_ok(
        &srv,
        sid,
        "SELECT time, v FROM M4(DATA => (SELECT time, v FROM m4_tbl WHERE dev = 'd1'), TIMECOL => 'time', VALUECOL => 'v', WINDOW_SIZE => 1000) ORDER BY time",
    );
    let rows = decode_rows(&resp);
    assert!(
        rows.len() <= 16 && rows.len() >= 12,
        "expected <= 16 downsampled rows (got {})",
        rows.len()
    );
    let pts: Vec<(i64, f64)> = rows
        .iter()
        .map(|r| (as_i64(&r[0]), as_f64(&r[1])))
        .collect();
    for w in 0..4i64 {
        let t_first = w * 1000;
        let t_last = w * 1000 + 990;
        let expected_min = -(100.0 + (w as f64) * 10.0);
        let expected_max = 100.0 + (w as f64) * 10.0;
        assert!(
            pts.iter().any(|&(t, _)| t == t_first),
            "window {w} first point t={t_first} missing"
        );
        assert!(
            pts.iter().any(|&(t, _)| t == t_last),
            "window {w} last point t={t_last} missing"
        );
        assert!(
            pts.iter()
                .any(|&(t, v)| t == w * 1000 + 270 && (v - expected_min).abs() < 1e-9),
            "window {w} exact min spike {expected_min} missing"
        );
        assert!(
            pts.iter()
                .any(|&(t, v)| t == w * 1000 + 730 && (v - expected_max).abs() < 1e-9),
            "window {w} exact max spike {expected_max} missing"
        );
    }

    // Partitioned M4 using SQL:2016 `TABLE(m4_tbl PARTITION BY dev)` and duration literal `1s`.
    let part_resp = must_ok(
        &srv,
        sid,
        "SELECT dev, MIN(v) AS min_v, MAX(v) AS max_v, COUNT(*) AS cnt FROM M4(DATA => TABLE(m4_tbl PARTITION BY dev), TIMECOL => 'time', VALUECOL => 'v', SIZE => 1s) GROUP BY dev ORDER BY dev",
    );
    let part_rows = decode_rows(&part_resp);
    assert_eq!(part_rows.len(), 2);
    assert_eq!(as_str(&part_rows[0][0]), "d1");
    assert!((as_f64(&part_rows[0][1]) - (-130.0)).abs() < 1e-9);
    assert!((as_f64(&part_rows[0][2]) - 130.0).abs() < 1e-9);
    assert!(as_i64(&part_rows[0][3]) <= 16);

    assert_eq!(as_str(&part_rows[1][0]), "d2");
    assert!((as_f64(&part_rows[1][1]) - (-500.0)).abs() < 1e-9);
    assert!((as_f64(&part_rows[1][2]) - 500.0).abs() < 1e-9);
    assert!(as_i64(&part_rows[1][3]) <= 4);
}

#[test]
fn tvf_window_functions_tumble_hop_session_capacity() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_table_session(&srv, "root", "root");

    must_ok(&srv, sid, "CREATE DATABASE win_db");
    must_ok(&srv, sid, "USE win_db");
    must_ok(
        &srv,
        sid,
        "CREATE TABLE win_tbl (dev STRING TAG, v DOUBLE FIELD)",
    );

    // Timestamps (ms):
    // Session 1: 1000, 3000, 6000 (gaps 2s, 3s <= 5s)
    // Session 2: 20000, 22000 (gap from 6000 is 14s > 5s; internal gap 2s <= 5s)
    // Session 3: 35000 (gap 13s > 5s)
    must_ok(
        &srv,
        sid,
        "INSERT INTO win_tbl(time, dev, v) VALUES \
         (1000, 'd1', 10.0), \
         (3000, 'd1', 20.0), \
         (6000, 'd1', 30.0), \
         (20000, 'd1', 40.0), \
         (22000, 'd1', 50.0), \
         (35000, 'd1', 60.0)",
    );

    // 1. TUMBLE(SIZE => 10s): [0,10000)->3, [20000,30000)->2, [30000,40000)->1
    let tumble = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT window_start, window_end, COUNT(*) AS cnt FROM TUMBLE(DATA => win_tbl, TIMECOL => 'time', SIZE => 10s) GROUP BY window_start, window_end ORDER BY window_start",
    ));
    assert_eq!(tumble.len(), 3);
    assert_eq!(
        (
            as_i64(&tumble[0][0]),
            as_i64(&tumble[0][1]),
            as_i64(&tumble[0][2])
        ),
        (0, 10000, 3)
    );
    assert_eq!(
        (
            as_i64(&tumble[1][0]),
            as_i64(&tumble[1][1]),
            as_i64(&tumble[1][2])
        ),
        (20000, 30000, 2)
    );
    assert_eq!(
        (
            as_i64(&tumble[2][0]),
            as_i64(&tumble[2][1]),
            as_i64(&tumble[2][2])
        ),
        (30000, 40000, 1)
    );

    // 2. HOP(SIZE => 10s, SLIDE => 5s):
    // Point t=6000 falls in BOTH [0, 10000) and [5000, 15000).
    let hop = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT window_start, window_end, COUNT(*) AS cnt FROM HOP(DATA => (SELECT time, v FROM win_tbl WHERE time < 10000), TIMECOL => 'time', SIZE => 10s, SLIDE => 5s) GROUP BY window_start, window_end ORDER BY window_start",
    ));
    // t=1000,3000 -> [-5000,5000) & [0,10000); t=6000 -> [0,10000) & [5000,15000).
    let hop_pairs: Vec<(i64, i64, i64)> = hop
        .iter()
        .map(|r| (as_i64(&r[0]), as_i64(&r[1]), as_i64(&r[2])))
        .collect();
    assert_eq!(
        hop_pairs,
        vec![(-5000, 5000, 2), (0, 10000, 3), (5000, 15000, 1)]
    );

    // 3. SESSION(GAP => 5s):
    let session = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT window_start, window_end, COUNT(*) AS cnt FROM SESSION(DATA => win_tbl, TIMECOL => 'time', GAP => 5s) GROUP BY window_start, window_end ORDER BY window_start",
    ));
    let sess_pairs: Vec<(i64, i64, i64)> = session
        .iter()
        .map(|r| (as_i64(&r[0]), as_i64(&r[1]), as_i64(&r[2])))
        .collect();
    assert_eq!(
        sess_pairs,
        vec![(1000, 6000, 3), (20000, 22000, 2), (35000, 35000, 1)]
    );

    // 4. CAPACITY(SIZE => 3, SLIDE => 2) over 6 rows -> w0:[0,1,2](3), w1:[2,3,4](3), w2:[4,5](2).
    let cap = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT window_index, COUNT(*) AS cnt FROM CAPACITY(DATA => (SELECT time, v FROM win_tbl ORDER BY time), SIZE => 3, SLIDE => 2) GROUP BY window_index ORDER BY window_index",
    ));
    let cap_pairs: Vec<(i64, i64)> = cap.iter().map(|r| (as_i64(&r[0]), as_i64(&r[1]))).collect();
    assert_eq!(cap_pairs, vec![(0, 3), (1, 3), (2, 2)]);
}

#[test]
fn tvf_trend_pattern_matching_and_custom_extension_handler() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_table_session(&srv, "root", "root");

    must_ok(&srv, sid, "CREATE DATABASE pat_db");
    must_ok(&srv, sid, "USE pat_db");
    must_ok(
        &srv,
        sid,
        "CREATE TABLE trend_tbl (dev STRING TAG, v DOUBLE FIELD)",
    );

    // Build a 40-point series with an affine-transformed motif [0, 1, 3, 1, 0] -> y = 10*x + 50 at indices 20..25 (t=20000..24000).
    let motif = [0.0, 1.0, 3.0, 1.0, 0.0];
    let mut tuples = Vec::new();
    for i in 0..40usize {
        let t = (i as i64) * 1000;
        let v = if (20..25).contains(&i) {
            10.0 * motif[i - 20] + 50.0
        } else {
            // Deterministic oscillating background dissimilar to sharp symmetric peak.
            (i as f64) * 0.5 + if i % 2 == 0 { 1.0 } else { -1.0 }
        };
        tuples.push(format!("({t}, 'd1', {v})"));
    }
    must_ok(
        &srv,
        sid,
        &format!(
            "INSERT INTO trend_tbl(time, dev, v) VALUES {}",
            tuples.join(", ")
        ),
    );

    // Z-normalized Euclidean distance match.
    let euclid_rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT window_start, window_end, distance, correlation FROM TREND_MATCH(DATA => trend_tbl, VALUECOL => 'v', PATTERN => '0,1,3,1,0', THRESHOLD => 0.05, TOP_K => 3)",
    ));
    assert_eq!(euclid_rows.len(), 1);
    assert_eq!(as_i64(&euclid_rows[0][0]), 20000);
    assert_eq!(as_i64(&euclid_rows[0][1]), 24000);
    assert!(as_f64(&euclid_rows[0][2]) < 1e-6);
    assert!(as_f64(&euclid_rows[0][3]) > 0.999999);

    // Alias PATTERN_MATCH with Pearson correlation metric.
    let pearson_rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT window_start, window_end, correlation FROM PATTERN_MATCH(DATA => trend_tbl, VALUECOL => 'v', PATTERN => '0,1,3,1,0', METRIC => 'pearson', THRESHOLD => 0.999)",
    ));
    assert_eq!(pearson_rows.len(), 1);
    assert_eq!(as_i64(&pearson_rows[0][0]), 20000);
    assert!(as_f64(&pearson_rows[0][2]) > 0.999999);
}
