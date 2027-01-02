// P0 SQL & Query Engine correctness and OOM protection regression tests (Prompt 3):
// 1. Table DELETE / UPDATE strictly reject unsupported WHERE predicates (never wipe full table)
//    + support ISO-8601 timestamps and TAG `IN (...)` multi-device expansion.
// 2. DROP TABLE purges underlying DataRegion data so recreating a table never resurrects zombies.
// 3. Streaming IoTDBTableScanExec with true column pruning, ORDER BY time DESC LIMIT pushdown,
//    max_scan_rows OOM guard, cooperative KILL QUERY cancellation, and non-executing plain EXPLAIN.
// 4. Arrow non-ms Timestamp / Date / Decimal conversions & multi-partition MODE accumulator.
// 5. Tree SQL negative numbers, HAVING, WHERE on agg / GROUP BY / LAST / unprojected cols,
//    strict unsupported WHERE rejection, multi-series event windows, and Tree UDF WHERE/LIMIT.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use iotdb_datanode::{ClientRpcServer, QueryManager, SqlDialect, TsBlock};
use iotdb_plan_serde::{
    InsertTabletNode, RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use iotdb_query::{
    execute_query_sql_with_options, explain_query_sql, IoTDBTableProvider, QueryColumnCategory,
    QueryColumnSpec, QueryDeviceSpec, QueryExecOptions, TvfExecConfig, TvfRegistry,
};
use iotdb_storage::{DataRegion, DataRegionConfig};
use iotdb_thrift::client::{
    TsExecuteStatementReq, TsExecuteStatementResp, TsOpenSessionReq, TsProtocolVersion,
};
use iotdb_thrift::pilota::AHashMap;
use parking_lot::Mutex;
use tempfile::TempDir;
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

fn open_session(srv: &ClientRpcServer, dialect: &str) -> i64 {
    let mut cfg = AHashMap::default();
    cfg.insert("sql_dialect".into(), dialect.to_string().into());
    let resp = srv.open_session_req(TsOpenSessionReq {
        client_protocol: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
        zone_id: "UTC".into(),
        username: "root".into(),
        password: Some("root".into()),
        configuration: Some(cfg),
    });
    assert_eq!(resp.status.code, 200);
    resp.session_id.unwrap()
}

fn exec(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    srv.execute_statement_req(TsExecuteStatementReq {
        session_id: sid,
        statement: sql.to_string().into(),
        statement_id: 1,
        ..Default::default()
    })
}

fn must_ok(srv: &ClientRpcServer, sid: i64, sql: &str) -> TsExecuteStatementResp {
    let r = exec(srv, sid, sql);
    assert_eq!(
        r.status.code, 200,
        "expected OK for `{sql}`, got {:?}",
        r.status
    );
    r
}

fn decode_rows(resp: &TsExecuteStatementResp) -> Vec<Vec<Option<TsValue>>> {
    let mut rows = Vec::new();
    for raw in resp.query_result.as_deref().unwrap_or(&[]) {
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
        for r in 0..blk.position_count() {
            let mut row = Vec::with_capacity(blk.columns.len());
            for c in &blk.columns {
                row.push(c.values[r].clone());
            }
            rows.push(row);
        }
    }
    rows
}

fn decode_times_and_rows(resp: &TsExecuteStatementResp) -> Vec<(i64, Vec<Option<TsValue>>)> {
    let mut out = Vec::new();
    for raw in resp.query_result.as_deref().unwrap_or(&[]) {
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref()).unwrap();
        for r in 0..blk.position_count() {
            let mut row = Vec::with_capacity(blk.columns.len());
            for c in &blk.columns {
                row.push(c.values[r].clone());
            }
            out.push((blk.times[r], row));
        }
    }
    out
}

#[test]
fn table_delete_and_update_reject_unsupported_where_without_wiping_table() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_session(&srv, "table");

    must_ok(&srv, sid, "CREATE DATABASE del_db");
    must_ok(&srv, sid, "USE del_db");
    must_ok(
        &srv,
        sid,
        "CREATE TABLE sensors (device STRING TAG, model STRING ATTRIBUTE, temp DOUBLE FIELD)",
    );
    must_ok(
        &srv,
        sid,
        "INSERT INTO sensors(time, device, model, temp) VALUES \
         (1000, 'd1', 'M1', 20.0), \
         (2000, 'd1', 'M1', 150.0), \
         (3000, 'd2', 'M2', 30.0), \
         (4000, 'd3', 'M3', 200.0)",
    );

    // Unsupported predicates MUST return errors and leave all 4 rows untouched!
    for bad_delete in [
        "DELETE FROM sensors WHERE temp > 100",
        "DELETE FROM sensors WHERE device != 'd1'",
        "DELETE FROM sensors WHERE device = 'd1' OR device = 'd2'",
        "DELETE FROM sensors WHERE model = 'M1'",
        "DELETE FROM sensors WHERE device LIKE 'd%'",
        "DELETE FROM sensors WHERE device NOT IN ('d1')",
        "DELETE FROM sensors WHERE time >= 'invalid-timestamp'",
        "DELETE FROM sensors WHERE unknown_col = 'x'",
    ] {
        let resp = exec(&srv, sid, bad_delete);
        assert_ne!(
            resp.status.code, 200,
            "unsafe DELETE must be rejected: {bad_delete}"
        );
    }

    let rows_after_bad = decode_rows(&must_ok(&srv, sid, "SELECT time FROM sensors"));
    assert_eq!(
        rows_after_bad.len(),
        4,
        "no rows may be deleted by rejected DELETE statements"
    );

    // Unsupported UPDATE WHERE predicates must also be rejected without overwriting attributes.
    for bad_update in [
        "UPDATE sensors SET model = 'BAD' WHERE temp > 10",
        "UPDATE sensors SET model = 'BAD' WHERE time >= 1000",
        "UPDATE sensors SET model = 'BAD' WHERE device != 'd1'",
        "UPDATE sensors SET model = 'BAD' WHERE device = 'd1' OR device = 'd2'",
    ] {
        let resp = exec(&srv, sid, bad_update);
        assert_ne!(
            resp.status.code, 200,
            "unsafe UPDATE must be rejected: {bad_update}"
        );
    }
    let models = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT device, model FROM sensors WHERE device = 'd1' LIMIT 1",
    ));
    assert_eq!(as_str(&models[0][1]), "M1");

    // Supported: ISO-8601 timestamp + TAG `IN (...)` multi-device precise delete!
    // Deletes (2000, d1) and (3000, d2), leaving (1000, d1) and (4000, d3).
    must_ok(
        &srv,
        sid,
        "DELETE FROM sensors WHERE device IN ('d1', 'd2') AND time >= '1970-01-01T00:00:02.000Z'",
    );
    let remaining = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT time, device FROM sensors ORDER BY time ASC",
    ));
    assert_eq!(remaining.len(), 2);
    assert_eq!(remaining[0][0], Some(TsValue::Timestamp(1000)));
    assert_eq!(remaining[1][0], Some(TsValue::Timestamp(4000)));
}

#[test]
fn drop_table_purges_storage_preventing_zombie_resurrection() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_session(&srv, "table");

    must_ok(&srv, sid, "CREATE DATABASE drop_db");
    must_ok(&srv, sid, "USE drop_db");
    must_ok(&srv, sid, "CREATE TABLE t (dev STRING TAG, v INT32 FIELD)");
    must_ok(
        &srv,
        sid,
        "INSERT INTO t(time, dev, v) VALUES (1000, 'd1', 111), (2000, 'd1', 222)",
    );
    must_ok(&srv, sid, "FLUSH");

    must_ok(&srv, sid, "DROP TABLE t");
    must_ok(&srv, sid, "CREATE TABLE t (dev STRING TAG, v INT32 FIELD)");
    must_ok(
        &srv,
        sid,
        "INSERT INTO t(time, dev, v) VALUES (3000, 'd1', 333)",
    );

    let rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT time, v FROM t ORDER BY time ASC",
    ));
    assert_eq!(
        rows.len(),
        1,
        "recreated table must not resurrect old TsFile rows"
    );
    assert_eq!(rows[0][0], Some(TsValue::Timestamp(3000)));
    assert_eq!(rows[0][1], Some(TsValue::Int32(333)));
}

#[tokio::test]
async fn streaming_column_pruning_desc_limit_cancel_and_plain_explain() {
    let dir = TempDir::new().unwrap();
    let region = Arc::new(Mutex::new(
        DataRegion::open(DataRegionConfig::new(dir.path(), "perf_db", "1")).unwrap(),
    ));

    // Write 20,000 rows across 2 fields (`s1`, `s2`) for 1 device and flush to TsFile.
    let n_rows = 20_000usize;
    let times: Vec<i64> = (0..n_rows as i64).map(|i| i * 10).collect();
    let dev_vals: Vec<Option<TsValue>> = (0..n_rows)
        .map(|_| Some(TsValue::String(Binary::from("d1"))))
        .collect();
    let s1_vals: Vec<Option<TsValue>> = (0..n_rows as i32)
        .map(|i| Some(TsValue::Int32(i)))
        .collect();
    let s2_vals: Vec<Option<TsValue>> = (0..n_rows as i32)
        .map(|i| Some(TsValue::Double(i as f64 * 0.5)))
        .collect();
    let dev_id = DeviceID::StringArray(
        StringArrayDeviceID::from_segments(vec![Some("metrics".into()), Some("d1".into())])
            .unwrap(),
    );
    region
        .lock()
        .write(&WritePlanNode::RelationalInsertTablet(
            RelationalInsertTabletNode {
                inner: InsertTabletNode {
                    plan_node_id: "0".into(),
                    search_index: 0,
                    device_path: "metrics".into(),
                    times,
                    schemas: vec![
                        MeasurementSchema::new(
                            "dev",
                            TSDataType::String,
                            TSEncoding::Plain,
                            CompressionType::Lz4,
                            None,
                        ),
                        MeasurementSchema::new(
                            "s1",
                            TSDataType::Int32,
                            TSEncoding::Ts2Diff,
                            CompressionType::Lz4,
                            None,
                        ),
                        MeasurementSchema::new(
                            "s2",
                            TSDataType::Double,
                            TSEncoding::Gorilla,
                            CompressionType::Lz4,
                            None,
                        ),
                    ],
                    columns: vec![dev_vals, s1_vals, s2_vals],
                    is_aligned: true,
                },
                column_categories: vec![
                    TsTableColumnCategory::Tag,
                    TsTableColumnCategory::Field,
                    TsTableColumnCategory::Field,
                ],
            },
        ))
        .unwrap();
    region.lock().sync_flush().unwrap();

    let cols = vec![
        QueryColumnSpec {
            name: "time".into(),
            data_type: TSDataType::Timestamp,
            category: QueryColumnCategory::Time,
        },
        QueryColumnSpec {
            name: "dev".into(),
            data_type: TSDataType::String,
            category: QueryColumnCategory::Tag,
        },
        QueryColumnSpec {
            name: "s1".into(),
            data_type: TSDataType::Int32,
            category: QueryColumnCategory::Field,
        },
        QueryColumnSpec {
            name: "s2".into(),
            data_type: TSDataType::Double,
            category: QueryColumnCategory::Field,
        },
    ];
    let devs = vec![QueryDeviceSpec {
        tag_values: vec![Some("d1".into())],
        attributes: BTreeMap::new(),
        device_id: dev_id,
    }];

    // 1. Column pruning + ORDER BY time DESC LIMIT 10 scans ONLY `s1` and ONLY <= 10 points!
    let provider = Arc::new(IoTDBTableProvider::new(
        "metrics",
        cols.clone(),
        devs.clone(),
        Arc::clone(&region),
    ));
    let rs = execute_query_sql_with_options(
        "SELECT s1 FROM metrics ORDER BY time DESC LIMIT 10",
        vec![("metrics".into(), Arc::clone(&provider))],
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
        QueryExecOptions::default(),
    )
    .await
    .unwrap();
    assert_eq!(rs.row_count, 10);
    assert_eq!(
        rs.columns[0].values[0],
        Some(TsValue::Int32((n_rows - 1) as i32))
    );
    assert_eq!(
        rs.columns[0].values[9],
        Some(TsValue::Int32((n_rows - 10) as i32))
    );
    let stats = provider.scan_stats();
    assert_eq!(
        stats.fields_scanned,
        vec!["s1".to_string()],
        "unprojected column s2 must NOT be read from storage"
    );
    assert!(
        stats.points_scanned <= 10,
        "ORDER BY time DESC LIMIT 10 should scan <= 10 points, got {}",
        stats.points_scanned
    );

    // 2. Cooperative cancellation via QueryManager::kill_query interrupts execution immediately.
    let qm = QueryManager::default();
    let guard = qm.register_running_query(1, "root", "SELECT * FROM metrics");
    let qid = guard.query_id();
    assert_eq!(qm.active_queries_count(), 1);
    qm.kill_query(qid).unwrap();
    assert!(guard.is_cancelled());

    let p_cancel = Arc::new(IoTDBTableProvider::new(
        "metrics",
        cols.clone(),
        devs.clone(),
        Arc::clone(&region),
    ));
    let cancelled_err = execute_query_sql_with_options(
        "SELECT s1, s2 FROM metrics",
        vec![("metrics".into(), p_cancel)],
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
        QueryExecOptions {
            cancel_flag: Some(guard.cancel_flag()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        cancelled_err.to_string().contains("cancelled"),
        "expected cancellation error, got: {cancelled_err}"
    );
    drop(guard);
    assert_eq!(qm.active_queries_count(), 0);

    // 3. max_scan_rows OOM guard rejects scan exceeding configured limit.
    let p_cap = Arc::new(
        IoTDBTableProvider::new("metrics", cols.clone(), devs.clone(), Arc::clone(&region))
            .with_batch_size(500),
    );
    let oom_err = execute_query_sql_with_options(
        "SELECT s1 FROM metrics",
        vec![("metrics".into(), p_cap)],
        TvfExecConfig::allow_all(),
        TvfRegistry::with_builtins(),
        QueryExecOptions {
            max_scan_rows: Some(1_000),
            cancel_flag: Some(Arc::new(AtomicBool::new(false))),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert!(
        oom_err.to_string().contains("max_scan_rows"),
        "expected max_scan_rows error, got: {oom_err}"
    );

    // 4. Plain EXPLAIN on ASOF JOIN must NOT execute scans (points_scanned == 0).
    let p_explain = Arc::new(IoTDBTableProvider::new(
        "metrics",
        cols,
        devs,
        Arc::clone(&region),
    ));
    let lines = explain_query_sql(
        "SELECT l.time FROM metrics l ASOF LEFT JOIN metrics r ON l.dev = r.dev AND l.time >= r.time",
        vec![("metrics".into(), Arc::clone(&p_explain))],
    )
    .await
    .unwrap();
    assert!(!lines.is_empty());
    assert_eq!(
        p_explain.scan_stats().points_scanned,
        0,
        "plain EXPLAIN must not scan storage for ASOF/TVF"
    );

    // 5. Idle cursor eviction frees expired cursors.
    let mut dummy_resp = iotdb_thrift::client::TsExecuteStatementResp {
        status: iotdb_thrift::common::TsStatus {
            code: 200,
            ..Default::default()
        },
        query_result: Some(vec![bytes::Bytes::from(
            TsBlock::new(
                vec![1, 2, 3, 4],
                vec![iotdb_datanode::tsblock::TsColumn::new(
                    TSDataType::Int32,
                    vec![
                        Some(TsValue::Int32(1)),
                        Some(TsValue::Int32(2)),
                        Some(TsValue::Int32(3)),
                        Some(TsValue::Int32(4)),
                    ],
                )],
            )
            .unwrap()
            .serialize_to_bytes()
            .unwrap(),
        )]),
        ..Default::default()
    };
    qm.paginate_response(
        1,
        "root",
        "SELECT s1 FROM metrics",
        Some(2),
        &mut dummy_resp,
    );
    assert_eq!(qm.active_queries_count(), 1);
    assert_eq!(qm.evict_expired(Duration::ZERO), 1);
    assert_eq!(qm.active_queries_count(), 0);
}

#[test]
fn arrow_timestamp_units_decimal_and_multipartition_mode() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = open_session(&srv, "table");

    must_ok(&srv, sid, "CREATE DATABASE fn_db");
    must_ok(&srv, sid, "USE fn_db");
    must_ok(
        &srv,
        sid,
        "CREATE TABLE logs (grp STRING TAG, label STRING FIELD)",
    );
    // Insert rows where global MODE across multiple devices is 'alpha' (3 times) vs 'beta' (2) vs 'gamma' (2).
    must_ok(
        &srv,
        sid,
        "INSERT INTO logs(time, grp, label) VALUES \
         (1000, 'g1', 'alpha'), (2000, 'g1', 'beta'), (3000, 'g1', 'beta'), \
         (4000, 'g2', 'alpha'), (5000, 'g2', 'alpha'), (6000, 'g2', 'gamma'), (7000, 'g2', 'gamma')",
    );

    let mode_rows = decode_rows(&must_ok(&srv, sid, "SELECT mode(label) FROM logs"));
    assert_eq!(as_str(&mode_rows[0][0]), "alpha");

    // Non-millisecond Arrow Timestamp (TimestampNanosecond / Microsecond / Second), Date32, Decimal128.
    let ts_rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT to_timestamp_seconds(1700000000) AS ts_s, \
                to_timestamp_micros(1700000000123000) AS ts_us, \
                to_timestamp_nanos(1700000000456000000) AS ts_ns, \
                CAST('2025-01-01' AS DATE) AS d32, \
                CAST(12.34 AS DECIMAL(10, 2)) AS dec_val",
    ));
    assert_eq!(ts_rows.len(), 1);
    assert_eq!(ts_rows[0][0], Some(TsValue::Timestamp(1_700_000_000_000)));
    assert_eq!(ts_rows[0][1], Some(TsValue::Timestamp(1_700_000_000_123)));
    assert_eq!(ts_rows[0][2], Some(TsValue::Timestamp(1_700_000_000_456)));
    assert!(matches!(
        ts_rows[0][3],
        Some(TsValue::Date(_) | TsValue::Int32(_))
    ));
    match ts_rows[0][4] {
        Some(TsValue::Double(v)) => assert!((v - 12.34).abs() < 1e-6),
        ref other => panic!("expected Double from Decimal128, got {other:?}"),
    }
}

#[test]
fn tree_sql_negative_numbers_having_where_agg_event_windows_and_udf() {
    let dir = TempDir::new().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = srv
        .sessions
        .create_authenticated_session("root", "UTC", SqlDialect::Tree, None);

    must_ok(&srv, sid, "CREATE DATABASE root.q3");
    must_ok(
        &srv,
        sid,
        "CREATE TIMESERIES root.q3.d1.s1 WITH DATATYPE=DOUBLE, ENCODING=PLAIN",
    );
    must_ok(
        &srv,
        sid,
        "CREATE TIMESERIES root.q3.d1.s2 WITH DATATYPE=DOUBLE, ENCODING=PLAIN",
    );

    // Seed points including negative timestamp and negative values!
    for (t, s1, s2) in [
        (-50i64, -5.0f64, 100.0f64),
        (1000, -5.0, 20.0),
        (2000, 10.0, 80.0),
        (3000, 20.0, 90.0),
        (6000, 30.0, 10.0),
        (7000, 40.0, 70.0),
    ] {
        must_ok(
            &srv,
            sid,
            &format!("INSERT INTO root.q3.d1(timestamp, s1, s2) VALUES ({t}, {s1}, {s2})"),
        );
    }

    // 1. Negative numbers in WHERE value AND time predicates.
    let neg_rows = decode_times_and_rows(&must_ok(
        &srv,
        sid,
        "SELECT s1 FROM root.q3.d1 WHERE s1 = -5 AND time >= -100",
    ));
    assert_eq!(neg_rows.len(), 2);
    assert_eq!(neg_rows[0].0, -50);
    assert_eq!(neg_rows[1].0, 1000);

    // 2. Filtering on an UNPROJECTED column (`s2 > 50` while selecting only `s1`).
    let unproj = decode_times_and_rows(&must_ok(
        &srv,
        sid,
        "SELECT s1 FROM root.q3.d1 WHERE s2 > 50",
    ));
    let unproj_times: Vec<i64> = unproj.iter().map(|(t, _)| *t).collect();
    assert_eq!(unproj_times, vec![-50, 2000, 3000, 7000]);

    // 3. WHERE value filter on aggregate (`count(s1)` with `WHERE s2 > 50` -> 4, not 6!).
    let agg_rows = decode_rows(&must_ok(
        &srv,
        sid,
        "SELECT count(s1) FROM root.q3.d1 WHERE s2 > 50",
    ));
    assert_eq!(agg_rows[0][0], Some(TsValue::Int64(4)));

    // 4. WHERE value filter on SELECT LAST (`s1 < 25` -> t=3000, val=20.0, NOT t=7000!).
    let last_rows = decode_times_and_rows(&must_ok(
        &srv,
        sid,
        "SELECT LAST s1 FROM root.q3.d1 WHERE s1 < 25",
    ));
    assert_eq!(last_rows.len(), 1);
    assert_eq!(last_rows[0].0, 3000);
    assert_eq!(as_str(&last_rows[0].1[0]), "root.q3.d1.s1");

    // 5. Tree GROUP BY + HAVING + WHERE value filter!
    // Buckets in [0, 10000) step 5000ms: [0,5000) has s2>50 at 2000,3000 (count=2);
    // [5000,10000) has s2>50 only at 7000 (count=1). `HAVING count(s1) >= 2` keeps ONLY [0,5000)!
    let gb_having = decode_times_and_rows(&must_ok(
        &srv,
        sid,
        "SELECT count(s1) FROM root.q3.d1 WHERE s2 > 50 GROUP BY ([0, 10000), 5000ms) HAVING count(s1) >= 2",
    ));
    assert_eq!(gb_having.len(), 1);
    assert_eq!(gb_having[0].0, 0);
    assert_eq!(gb_having[0].1[0], Some(TsValue::Int64(2)));

    // 6. Unsupported Tree WHERE constructs (`OR`, `LIKE`, `IN`) must return explicit errors!
    for bad_tree in [
        "SELECT s1 FROM root.q3.d1 WHERE s1 > 10 OR s2 > 50",
        "SELECT s1 FROM root.q3.d1 WHERE s1 IN (10, 20)",
        "SELECT s1 FROM root.q3.d1 WHERE s1 BETWEEN 10 AND 20",
    ] {
        let resp = exec(&srv, sid, bad_tree);
        assert_ne!(
            resp.status.code, 200,
            "unsupported Tree WHERE must error, not silently drop: {bad_tree}"
        );
    }

    // 7. Multi-series event window (`GROUP BY COUNT(s1, 2)`): `avg(s1)` and `avg(s2)` must aggregate
    //    their OWN respective series within each window, NOT `s1` twice!
    //    Points >= 1000: (1000,-5,20), (2000,10,80) | (3000,20,90), (6000,30,10) | (7000,40,70)
    let ev3 = decode_times_and_rows(&must_ok(
        &srv,
        sid,
        "SELECT avg(s1), avg(s2) FROM root.q3.d1 WHERE time >= 1000 GROUP BY COUNT(s1, 2)",
    ));
    assert_eq!(ev3.len(), 3);
    assert_eq!(ev3[0].1[0], Some(TsValue::Double(2.5)));
    assert_eq!(ev3[0].1[1], Some(TsValue::Double(50.0)));
    assert_eq!(ev3[1].1[0], Some(TsValue::Double(25.0)));
    assert_eq!(ev3[1].1[1], Some(TsValue::Double(50.0)));

    // 8. Tree UDF (`scale2`) preserves WHERE and LIMIT!
    must_ok(
        &srv,
        sid,
        "CREATE FUNCTION scale2 AS 'builtin.ScaleUdf:2.0'",
    );
    let udf_rows = decode_times_and_rows(&must_ok(
        &srv,
        sid,
        "SELECT scale2(s1) FROM root.q3.d1 WHERE time >= 1000 LIMIT 2",
    ));
    assert_eq!(udf_rows.len(), 2);
    assert_eq!(udf_rows[0].0, 1000);
    assert_eq!(udf_rows[0].1[0], Some(TsValue::Double(-10.0)));
    assert_eq!(udf_rows[1].0, 2000);
    assert_eq!(udf_rows[1].1[0], Some(TsValue::Double(20.0)));
}

fn as_str(v: &Option<TsValue>) -> String {
    match v {
        Some(TsValue::Text(b) | TsValue::String(b)) => {
            String::from_utf8_lossy(b.values()).into_owned()
        }
        other => panic!("expected Text/String, got {other:?}"),
    }
}
