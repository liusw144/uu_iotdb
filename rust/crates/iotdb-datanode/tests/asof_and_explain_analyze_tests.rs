// End-to-end verification for M3.3:
// 1. Table-model ASOF JOIN (O(N+M) sort-merge two-pointer):
//    - ASOF LEFT JOIN (NULL-fill for unmatched rows & missing equi-keys) vs ASOF [INNER] JOIN
//    - Tolerance syntax: `WITHIN <dur>`, `ASOF(TOLERANCE <dur>)`, and `ABS(l.time - r.time) <= <ms>`
//    - All 4 comparison directions (`>=`, `>`, `<=`, `<`) + flipped predicates (`r.time <= l.time`)
//    - Outer WHERE / GROUP BY / ORDER BY composition & 2000x2000 linear-time performance check
// 2. Real operator-level `EXPLAIN ANALYZE` (DataFusion physical plan execution with real
//    `output_rows` & `elapsed_compute` metrics + `AsofJoinExec` metrics)

use std::time::Instant;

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
    assert_eq!(resp.status.code, TSStatusCode::SuccessStatus.code());
    resp.session_id.unwrap()
}

fn must_ok(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    let resp = srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: sql.to_string().into(),
        statement_id: 1,
        ..Default::default()
    });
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

fn as_opt_f64(v: &Option<TsValue>) -> Option<f64> {
    match v {
        None => None,
        Some(TsValue::Double(x)) => Some(*x),
        Some(TsValue::Float(x)) => Some(*x as f64),
        Some(TsValue::Int64(x)) => Some(*x as f64),
        Some(TsValue::Int32(x)) => Some(*x as f64),
        other => panic!("expected optional numeric value, got {other:?}"),
    }
}

fn as_str(v: &Option<TsValue>) -> String {
    match v {
        Some(TsValue::String(b) | TsValue::Text(b)) => {
            String::from_utf8_lossy(b.values()).into_owned()
        }
        other => panic!("expected string, got {other:?}"),
    }
}

fn seed_trades_and_quotes(srv: &ClientRpcServer, sid: i64) {
    must_ok(srv, sid, "CREATE DATABASE fin_db");
    must_ok(srv, sid, "USE fin_db");
    must_ok(
        srv,
        sid,
        "CREATE TABLE trades (symbol STRING TAG, qty INT32 FIELD)",
    );
    must_ok(
        srv,
        sid,
        "CREATE TABLE quotes (symbol STRING TAG, price DOUBLE FIELD)",
    );

    // Quotes for AAPL: t=1000 (100.0), t=5000 (105.0), t=20000 (120.0)
    // Quotes for MSFT: t=2000 (300.0), t=10000 (310.0)
    must_ok(
        srv,
        sid,
        "INSERT INTO quotes(time, symbol, price) VALUES \
         (1000, 'AAPL', 100.0), \
         (5000, 'AAPL', 105.0), \
         (20000, 'AAPL', 120.0), \
         (2000, 'MSFT', 300.0), \
         (10000, 'MSFT', 310.0)",
    );

    // Trades:
    // - (500,  'AAPL', 10): before any AAPL quote -> unmatched (NULL in LEFT)
    // - (1000, 'AAPL', 20): exact timestamp match with quote 1000 (100.0)
    // - (7000, 'AAPL', 30): latest quote <= 7000 is 5000 (105.0, delta=2000ms)
    // - (15000,'AAPL', 40): latest quote <= 15000 is 5000 (105.0, delta=10000ms -> outside 5s tolerance!)
    // - (6000, 'MSFT', 50): latest quote <= 6000 is 2000 (300.0, delta=4000ms)
    // - (3000, 'GOOG', 60): no GOOG quotes at all -> unmatched (NULL in LEFT)
    must_ok(
        srv,
        sid,
        "INSERT INTO trades(time, symbol, qty) VALUES \
         (500,   'AAPL', 10), \
         (1000,  'AAPL', 20), \
         (7000,  'AAPL', 30), \
         (15000, 'AAPL', 40), \
         (6000,  'MSFT', 50), \
         (3000,  'GOOG', 60)",
    );
}

#[test]
fn asof_join_left_inner_tolerance_and_directions() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_table_session(&srv, "root", "root");
    seed_trades_and_quotes(&srv, sid);

    // 1. ASOF LEFT JOIN without tolerance (`>=`): preserves all 6 trades, fills NULL on unmatched rows.
    let rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT l.time, l.symbol, l.qty, r.time AS qtime, r.price \
         FROM trades l ASOF LEFT JOIN quotes r \
           ON l.symbol = r.symbol AND l.time >= r.time \
         ORDER BY l.time, l.symbol",
    ));
    assert_eq!(rows.len(), 6);
    let summary: Vec<(i64, String, Option<f64>)> = rows
        .iter()
        .map(|r| (as_i64(&r[0]), as_str(&r[1]), as_opt_f64(&r[4])))
        .collect();
    assert_eq!(
        summary,
        vec![
            (500, "AAPL".into(), None),
            (1000, "AAPL".into(), Some(100.0)),
            (3000, "GOOG".into(), None),
            (6000, "MSFT".into(), Some(300.0)),
            (7000, "AAPL".into(), Some(105.0)),
            (15000, "AAPL".into(), Some(105.0)),
        ]
    );

    // 2. ASOF LEFT JOIN with `WITHIN 5s` tolerance: (15000, AAPL) delta=10s > 5s -> becomes NULL!
    let within_rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT l.time, l.symbol, r.price \
         FROM trades l ASOF LEFT JOIN quotes r \
           ON l.symbol = r.symbol AND l.time >= r.time WITHIN 5s \
         ORDER BY l.time, l.symbol",
    ));
    let within_summary: Vec<(i64, String, Option<f64>)> = within_rows
        .iter()
        .map(|r| (as_i64(&r[0]), as_str(&r[1]), as_opt_f64(&r[2])))
        .collect();
    assert_eq!(
        within_summary,
        vec![
            (500, "AAPL".into(), None),
            (1000, "AAPL".into(), Some(100.0)),
            (3000, "GOOG".into(), None),
            (6000, "MSFT".into(), Some(300.0)),
            (7000, "AAPL".into(), Some(105.0)),
            (15000, "AAPL".into(), None),
        ]
    );

    // 3. Apache IoTDB 2.0.12 native `ASOF(TOLERANCE 5s) INNER JOIN`: drops unmatched & >5s rows -> 3 rows.
    let inner_rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT l.time, l.symbol, r.price \
         FROM trades l ASOF(TOLERANCE 5s) INNER JOIN quotes r \
           ON l.symbol = r.symbol AND l.time >= r.time \
         ORDER BY l.time",
    ));
    let inner_summary: Vec<(i64, String, Option<f64>)> = inner_rows
        .iter()
        .map(|r| (as_i64(&r[0]), as_str(&r[1]), as_opt_f64(&r[2])))
        .collect();
    assert_eq!(
        inner_summary,
        vec![
            (1000, "AAPL".into(), Some(100.0)),
            (6000, "MSFT".into(), Some(300.0)),
            (7000, "AAPL".into(), Some(105.0)),
        ]
    );

    // 4. Strict backward (`>`): (1000, AAPL) does NOT match quote at t=1000 -> only 6000, 7000, 15000 match.
    let strict_gt = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT l.time, r.price \
         FROM trades l ASOF JOIN quotes r \
           ON l.symbol = r.symbol AND l.time > r.time \
         ORDER BY l.time",
    ));
    let gt_times: Vec<i64> = strict_gt.iter().map(|r| as_i64(&r[0])).collect();
    assert_eq!(gt_times, vec![6000, 7000, 15000]);

    // 5. Forward ASOF (`<=`) with flipped predicate (`r.time >= l.time`) & outer GROUP BY:
    // AAPL trades (500->1000:100, 1000->1000:100, 7000->20000:120, 15000->20000:120) -> 4 matched
    // MSFT trades (6000->10000:310) -> 1 matched
    let fwd_agg = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT l.symbol, COUNT(*) AS cnt, SUM(r.price) AS sum_p \
         FROM trades l ASOF JOIN quotes r \
           ON r.symbol = l.symbol AND r.time >= l.time \
         GROUP BY l.symbol \
         ORDER BY l.symbol",
    ));
    assert_eq!(fwd_agg.len(), 2);
    assert_eq!(as_str(&fwd_agg[0][0]), "AAPL");
    assert_eq!(as_i64(&fwd_agg[0][1]), 4);
    assert!((as_opt_f64(&fwd_agg[0][2]).unwrap() - 440.0).abs() < 1e-9);
    assert_eq!(as_str(&fwd_agg[1][0]), "MSFT");
    assert_eq!(as_i64(&fwd_agg[1][1]), 1);
    assert!((as_opt_f64(&fwd_agg[1][2]).unwrap() - 310.0).abs() < 1e-9);
}

#[test]
fn asof_join_linear_sort_merge_scale_2000x2000() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_table_session(&srv, "root", "root");

    must_ok(&srv, sid, "CREATE DATABASE scale_db");
    must_ok(&srv, sid, "USE scale_db");
    must_ok(
        &srv,
        sid,
        "CREATE TABLE lhs (dev STRING TAG, v INT32 FIELD)",
    );
    must_ok(
        &srv,
        sid,
        "CREATE TABLE rhs (dev STRING TAG, ref_v INT32 FIELD)",
    );

    // 2,000 rows in lhs and 2,000 rows in rhs across 4 devices (500 rows/dev each).
    let mut lhs_vals = Vec::with_capacity(2000);
    let mut rhs_vals = Vec::with_capacity(2000);
    for d in 0..4 {
        let dev = format!("d{d}");
        for i in 0..500i64 {
            rhs_vals.push(format!("({}, '{dev}', {})", i * 10, i * 10));
            lhs_vals.push(format!("({}, '{dev}', {})", i * 10 + 3, i));
        }
    }
    for chunk in rhs_vals.chunks(250) {
        must_ok(
            &srv,
            sid,
            &format!(
                "INSERT INTO rhs(time, dev, ref_v) VALUES {}",
                chunk.join(", ")
            ),
        );
    }
    for chunk in lhs_vals.chunks(250) {
        must_ok(
            &srv,
            sid,
            &format!("INSERT INTO lhs(time, dev, v) VALUES {}", chunk.join(", ")),
        );
    }

    let t0 = Instant::now();
    let rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT COUNT(*) AS cnt, SUM(l.time - r.ref_v) AS total_delta \
         FROM lhs l ASOF JOIN rhs r \
           ON l.dev = r.dev AND l.time >= r.time WITHIN 5",
    ));
    let elapsed = t0.elapsed();
    assert_eq!(as_i64(&rows[0][0]), 2000);
    // Every lhs row at `i*10 + 3` matches rhs row at `i*10` -> delta = 3 -> sum = 6000.
    assert!((as_opt_f64(&rows[0][1]).unwrap() - 6000.0).abs() < 1e-9);
    assert!(
        elapsed.as_secs() < 5,
        "O(N+M) ASOF JOIN on 2000x2000 rows took unexpectedly long: {elapsed:?}"
    );
}

#[test]
fn explain_analyze_outputs_real_physical_operator_rows_and_elapsed_time() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_table_session(&srv, "root", "root");
    seed_trades_and_quotes(&srv, sid);

    // 1. Plain EXPLAIN returns logical plan without execution metrics.
    let plain_resp = must_ok(
        &srv,
        sid,
        "EXPLAIN SELECT symbol, COUNT(*) FROM trades WHERE qty >= 20 GROUP BY symbol",
    );
    assert_eq!(
        plain_resp.columns.as_deref().unwrap()[0].as_str(),
        "distribution plan"
    );
    let plain_text = decode_rows(&plain_resp)
        .iter()
        .map(|r| as_str(&r[0]))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        !plain_text.contains("Total execution time:"),
        "plain EXPLAIN should not execute physical plan: {plain_text}"
    );

    // 2. EXPLAIN ANALYZE executes physical plan and reports real operator metrics (`output_rows`, `elapsed_compute`).
    let analyze_resp = must_ok(
        &srv,
        sid,
        "EXPLAIN ANALYZE SELECT symbol, COUNT(*) AS cnt, AVG(qty) AS avg_qty \
         FROM trades WHERE qty >= 20 GROUP BY symbol ORDER BY symbol",
    );
    assert_eq!(
        analyze_resp.columns.as_deref().unwrap()[0].as_str(),
        "Explain Analyze"
    );
    let analyze_text = decode_rows(&analyze_resp)
        .iter()
        .map(|r| as_str(&r[0]))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        analyze_text.contains("Exec") && analyze_text.contains("metrics=["),
        "EXPLAIN ANALYZE must contain physical Exec operators with metrics: {analyze_text}"
    );
    assert!(
        analyze_text.contains("output_rows=") && analyze_text.contains("elapsed_compute="),
        "EXPLAIN ANALYZE must report real output_rows and elapsed_compute: {analyze_text}"
    );
    // 3 surviving symbols (AAPL, GOOG, MSFT) after `WHERE qty >= 20 GROUP BY symbol`.
    assert!(
        analyze_text.contains("Total execution time:") && analyze_text.contains("output_rows: 3"),
        "EXPLAIN ANALYZE summary must report exact final output_rows=3: {analyze_text}"
    );

    // 3. EXPLAIN ANALYZE VERBOSE on an ASOF LEFT JOIN surfaces both physical Exec metrics and AsofJoinExec metrics.
    let asof_analyze_resp = must_ok(
        &srv,
        sid,
        "explain analyze verbose SELECT l.time, l.symbol, r.price \
         FROM trades l ASOF LEFT JOIN quotes r \
           ON l.symbol = r.symbol AND l.time >= r.time WITHIN 5s \
         ORDER BY l.time",
    );
    let asof_text = decode_rows(&asof_analyze_resp)
        .iter()
        .map(|r| as_str(&r[0]))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        asof_text.contains("AsofJoinExec: type=LEFT, op=>=, tolerance=5000ms"),
        "EXPLAIN ANALYZE on ASOF JOIN must report AsofJoinExec metrics: {asof_text}"
    );
    assert!(
        asof_text.contains("left_rows=6, right_rows=5, output_rows=6"),
        "AsofJoinExec must report exact left/right/output row counts: {asof_text}"
    );
    assert!(
        asof_text.contains("Total execution time:") && asof_text.contains("output_rows: 6"),
        "EXPLAIN ANALYZE summary must report exact output_rows=6: {asof_text}"
    );
}
