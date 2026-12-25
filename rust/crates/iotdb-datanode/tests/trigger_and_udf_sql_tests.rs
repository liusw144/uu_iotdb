// Integration tests for M5.3 (Trigger & UDF/UDAF/UDTF SQL Runtime):
// - `CREATE/DROP/SHOW TRIGGERS` with RBAC, persistence across restart, Tree & Table BEFORE/AFTER
//   INSERT hooks, `Optimistic` vs `Pessimistic` semantics, and per-trigger timeout protection.
// - `CREATE/DROP/SHOW FUNCTIONS` with RBAC, built-in `library-udf` (`moving_average`, `zscore`,
//   etc.), custom native Rust UDF registration (`builtin.ScaleUdf:3.0`), Tree SQL evaluation,
//   and persistence across restart.

use std::sync::Arc;
use std::time::{Duration, Instant};

use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, RestServer};
use serde_json::Value;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn b64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((n >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((n >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(n & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}

async fn rest_post(
    addr: std::net::SocketAddr,
    path: &str,
    user: &str,
    pass: &str,
    body_json: &str,
) -> Value {
    let creds = b64_encode(format!("{user}:{pass}").as_bytes());
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic {creds}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body_json}",
        body_json.len()
    );
    let mut s = TcpStream::connect(addr).await.unwrap();
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    s.read_to_end(&mut buf).await.unwrap();
    let raw = String::from_utf8_lossy(&buf);
    let (_, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("invalid HTTP response: {raw}"));
    serde_json::from_str(body).unwrap_or_else(|e| panic!("invalid JSON `{body}`: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn trigger_sql_lifecycle_before_after_hooks_timeout_and_table_writes() {
    let dir = tempdir().unwrap();

    // --- Phase 1: RBAC, Optimistic/Pessimistic Tree & Table triggers, timeout protection ---
    {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        server.auth.create_user("guest", "guest123").unwrap();
        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h_rest = tokio::spawn({
            let r = Arc::new(RestServer::new(Arc::clone(&server)));
            let rx = rx.clone();
            async move {
                let _ = r.serve(rest_l, rx).await;
            }
        });

        // 1. RBAC: unprivileged guest denied.
        let denied = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "guest",
            "guest123",
            r#"{"sql":"CREATE TRIGGER t_bad AFTER INSERT ON root.trig.** AS 'builtin.AlertThresholdTrigger'"}"#,
        )
        .await;
        assert_eq!(denied["code"], TSStatusCode::NoPermission.code());

        // 2. Create Optimistic AFTER INSERT alert trigger + Pessimistic BEFORE INSERT guard trigger.
        for sql in [
            "CREATE DATABASE root.trig",
            "CREATE DATABASE root.slow",
            "CREATE STATELESS TRIGGER t_alert AFTER INSERT ON root.trig.** AS 'builtin.AlertThresholdTrigger' WITH ('max'='50.0', 'failure_strategy'='optimistic')",
            "CREATE STATEFUL TRIGGER t_guard BEFORE INSERT ON root.trig.d1.s1 AS 'builtin.AlertThresholdTrigger' WITH ('max'='100.0', 'failure_strategy'='pessimistic')",
            "CREATE STATELESS TRIGGER t_slow BEFORE INSERT ON root.slow.** AS 'builtin.SleepTrigger' WITH ('sleep_ms'='2000', 'timeout_ms'='80', 'failure_strategy'='optimistic')",
        ] {
            let r = rest_post(
                rest_addr,
                "/rest/v2/nonQuery",
                "root",
                "root",
                &serde_json::json!({ "sql": sql }).to_string(),
            )
            .await;
            assert_eq!(r["code"], 200, "sql={sql} resp={r}");
        }

        // SHOW TRIGGERS returns all 3 triggers.
        let show = rest_post(
            rest_addr,
            "/rest/table/v1/query",
            "root",
            "root",
            r#"{"sql":"SHOW TRIGGERS"}"#,
        )
        .await;
        assert_eq!(show["dataset"].as_array().unwrap().len(), 3, "{show}");

        // Normal write (25.0): passes both triggers with 0 alerts.
        let w1 = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"INSERT INTO root.trig.d1(timestamp, s1) VALUES (1000, 25.0)"}"#,
        )
        .await;
        assert_eq!(w1["code"], 200);
        assert!(server.storage.triggers.recorded_alerts().is_empty());

        // Above 50.0 but <= 100.0 (75.0): passes pessimistic guard, triggers optimistic alert.
        let w2 = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"INSERT INTO root.trig.d1(timestamp, s1) VALUES (2000, 75.0)"}"#,
        )
        .await;
        assert_eq!(w2["code"], 200);
        assert_eq!(server.storage.triggers.recorded_alerts().len(), 1);

        // Above 100.0 (150.0): rejected by pessimistic BEFORE INSERT trigger; must NOT be stored!
        let w3 = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"INSERT INTO root.trig.d1(timestamp, s1) VALUES (3000, 150.0)"}"#,
        )
        .await;
        assert_ne!(w3["code"], 200, "pessimistic trigger must reject write");
        assert!(server.storage.triggers.rejected_total() >= 1);

        let q = rest_post(
            rest_addr,
            "/rest/v2/query",
            "root",
            "root",
            r#"{"sql":"SELECT s1 FROM root.trig.d1"}"#,
        )
        .await;
        assert_eq!(
            q["timestamps"],
            serde_json::json!([1000, 2000]),
            "rejected row at 3000 must not be written: {q}"
        );

        // Slow trigger timeout protection: 2000ms sleep bounded by 80ms timeout (< 600ms total).
        let t0 = Instant::now();
        let ws = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"INSERT INTO root.slow.d1(timestamp, s1) VALUES (1000, 1.0)"}"#,
        )
        .await;
        assert_eq!(
            ws["code"], 200,
            "optimistic timed-out trigger must not fail write"
        );
        assert!(
            t0.elapsed() < Duration::from_millis(600),
            "timeout protection failed: elapsed {:?}",
            t0.elapsed()
        );
        assert!(server.storage.triggers.timed_out_total() >= 1);

        // Table-model write trigger hook.
        for sql in [
            "CREATE DATABASE mydb",
            "CREATE TABLE mydb.sensors (time TIMESTAMP TIME, dev STRING TAG, temp DOUBLE FIELD)",
            "CREATE TRIGGER t_tbl AFTER INSERT ON mydb.sensors.** AS 'builtin.AlertThresholdTrigger' WITH ('max'='10.0', 'failure_strategy'='optimistic')",
            "INSERT INTO mydb.sensors (time, dev, temp) VALUES (1000, 'd1', 99.5)",
        ] {
            let r = rest_post(
                rest_addr,
                "/rest/table/v1/nonQuery",
                "root",
                "root",
                &serde_json::json!({ "sql": sql }).to_string(),
            )
            .await;
            assert_eq!(r["code"], 200, "table sql={sql} resp={r}");
        }
        assert!(
            server
                .storage
                .triggers
                .recorded_alerts()
                .iter()
                .any(|a| a.contains("mydb.sensors")),
            "table trigger must fire on Table INSERT"
        );

        // Drop slow trigger before restart.
        let dr = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"DROP TRIGGER t_slow"}"#,
        )
        .await;
        assert_eq!(dr["code"], 200);

        let _ = tx.send(true);
        let _ = h_rest.await;
    }

    // --- Phase 2: Restart DataNode and verify persisted triggers remain active ---
    {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        let names: Vec<String> = server
            .storage
            .triggers
            .show_triggers()
            .into_iter()
            .map(|t| t.name)
            .collect();
        assert!(names.contains(&"t_alert".to_string()));
        assert!(names.contains(&"t_guard".to_string()));
        assert!(names.contains(&"t_tbl".to_string()));
        assert!(!names.contains(&"t_slow".to_string()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn udf_sql_lifecycle_library_and_custom_execution_with_rbac() {
    let dir = tempdir().unwrap();

    // --- Phase 1: Register custom UDF, run built-in + custom UDFs over real Tree data ---
    {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        server.auth.create_user("guest", "guest123").unwrap();
        let rest_l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest_addr = rest_l.local_addr().unwrap();
        let (tx, rx) = tokio::sync::watch::channel(false);
        let h_rest = tokio::spawn({
            let r = Arc::new(RestServer::new(Arc::clone(&server)));
            let rx = rx.clone();
            async move {
                let _ = r.serve(rest_l, rx).await;
            }
        });

        // 1. RBAC: unprivileged guest denied CREATE FUNCTION & SHOW FUNCTIONS.
        let denied = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "guest",
            "guest123",
            r#"{"sql":"CREATE FUNCTION my_fn AS 'builtin.ScaleUdf:3.0'"}"#,
        )
        .await;
        assert_eq!(denied["code"], TSStatusCode::NoPermission.code());

        // 2. SHOW FUNCTIONS includes built-in `library-udf` entries; built-in cannot be dropped.
        let show = rest_post(
            rest_addr,
            "/rest/table/v1/query",
            "root",
            "root",
            r#"{"sql":"SHOW FUNCTIONS"}"#,
        )
        .await;
        let rows = show["dataset"].as_array().unwrap();
        assert!(
            rows.iter().any(|r| r[0] == "moving_average") && rows.iter().any(|r| r[0] == "zscore"),
            "{show}"
        );

        let drop_builtin = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"DROP FUNCTION zscore"}"#,
        )
        .await;
        assert_ne!(drop_builtin["code"], 200);

        // 3. Seed Tree series and register custom UDF `scale3`.
        for sql in [
            "CREATE DATABASE root.udf",
            "INSERT INTO root.udf.d1(timestamp, s1) VALUES (1000, 10.0)",
            "INSERT INTO root.udf.d1(timestamp, s1) VALUES (2000, 20.0)",
            "INSERT INTO root.udf.d1(timestamp, s1) VALUES (3000, 30.0)",
            "INSERT INTO root.udf.d1(timestamp, s1) VALUES (4000, 40.0)",
            "CREATE FUNCTION scale3 AS 'builtin.ScaleUdf:3.0'",
        ] {
            let r = rest_post(
                rest_addr,
                "/rest/v2/nonQuery",
                "root",
                "root",
                &serde_json::json!({ "sql": sql }).to_string(),
            )
            .await;
            assert_eq!(r["code"], 200, "sql={sql} resp={r}");
        }

        // 4. Execute built-in `moving_average(s1)` (window=3 -> [20.0, 30.0]).
        let q_ma = rest_post(
            rest_addr,
            "/rest/v2/query",
            "root",
            "root",
            r#"{"sql":"SELECT moving_average(s1) FROM root.udf.d1"}"#,
        )
        .await;
        assert_eq!(
            q_ma["timestamps"],
            serde_json::json!([3000, 4000]),
            "{q_ma}"
        );
        assert_eq!(q_ma["values"][0], serde_json::json!([20.0, 30.0]), "{q_ma}");

        // 5. Execute custom registered UDF `scale3(s1)` -> [30.0, 60.0, 90.0, 120.0].
        let q_custom = rest_post(
            rest_addr,
            "/rest/v2/query",
            "root",
            "root",
            r#"{"sql":"SELECT scale3(s1) FROM root.udf.d1"}"#,
        )
        .await;
        assert_eq!(
            q_custom["timestamps"],
            serde_json::json!([1000, 2000, 3000, 4000]),
            "{q_custom}"
        );
        assert_eq!(
            q_custom["values"][0],
            serde_json::json!([30.0, 60.0, 90.0, 120.0]),
            "{q_custom}"
        );

        let _ = tx.send(true);
        let _ = h_rest.await;
    }

    // --- Phase 2: Restart DataNode and verify custom UDF persisted ---
    {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
        assert!(server.udf_runtime.has_function("scale3"));
        server.udf_runtime.drop_function("scale3").unwrap();
        assert!(!server.udf_runtime.has_function("scale3"));
    }
}
