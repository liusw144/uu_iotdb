// Integration tests for M5.4 (Continuous Query):
// - `CREATE CONTINUOUS QUERY ... RESAMPLE EVERY ... FOR ... BEGIN SELECT ... INTO ... END`
// - Automatic periodic Tokio background materialization into target timeseries
// - `SHOW CONTINUOUS QUERIES`, `DROP CONTINUOUS QUERY [IF EXISTS]`, RBAC, and restart persistence.

use std::sync::Arc;
use std::time::Duration;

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
async fn continuous_query_lifecycle_periodic_scheduler_rbac_and_restart() {
    let dir = tempdir().unwrap();

    // --- Phase 1: RBAC, CREATE CQ, auto-materialization by background Tokio scheduler ---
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

        // 1. RBAC: unprivileged guest denied CREATE & SHOW CONTINUOUS QUERIES.
        let denied = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "guest",
            "guest123",
            r#"{"sql":"CREATE CONTINUOUS QUERY cq_bad RESAMPLE EVERY 100ms BEGIN SELECT s1 INTO root.out.d1(s1) FROM root.in.d1 END"}"#,
        )
        .await;
        assert_eq!(denied["code"], TSStatusCode::NoPermission.code());

        // 2. Seed source & target databases and raw points.
        for sql in [
            "CREATE DATABASE root.cq_in",
            "CREATE DATABASE root.cq_out",
            "INSERT INTO root.cq_in.d1(timestamp, s1) VALUES (1000, 10.0)",
            "INSERT INTO root.cq_in.d1(timestamp, s1) VALUES (2000, 30.0)",
            "INSERT INTO root.cq_in.d1(timestamp, s1) VALUES (6000, 50.0)",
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

        // 3. Create Continuous Query with 50ms periodic cadence materializing GROUP BY avg into root.cq_out.d1(avg_s1).
        let cq_sql = "CREATE CONTINUOUS QUERY cq_rollup RESAMPLE EVERY 50ms FOR 10s TIMEOUT POLICY DISCARD BEGIN SELECT avg(s1) INTO root.cq_out.d1(avg_s1) FROM root.cq_in.d1 GROUP BY ([0, 10000), 5s) END";
        let r = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            &serde_json::json!({ "sql": cq_sql }).to_string(),
        )
        .await;
        assert_eq!(r["code"], 200, "{r}");

        // 4. SHOW CONTINUOUS QUERIES returns cq_rollup.
        let show = rest_post(
            rest_addr,
            "/rest/table/v1/query",
            "root",
            "root",
            r#"{"sql":"SHOW CONTINUOUS QUERIES"}"#,
        )
        .await;
        assert_eq!(show["dataset"][0][0], "cq_rollup", "{show}");
        assert_eq!(show["dataset"][0][3], "50ms", "{show}");
        assert_eq!(show["dataset"][0][5], "DISCARD", "{show}");

        // 5. Wait for Tokio periodic scheduler to materialize results into root.cq_out.d1.avg_s1.
        let mut materialized = false;
        for _ in 0..40 {
            let q = rest_post(
                rest_addr,
                "/rest/v2/query",
                "root",
                "root",
                r#"{"sql":"SELECT avg_s1 FROM root.cq_out.d1"}"#,
            )
            .await;
            if q.get("timestamps")
                .and_then(|v| v.as_array())
                .map(|a| a.len())
                == Some(2)
            {
                assert_eq!(q["timestamps"], serde_json::json!([0, 5000]), "{q}");
                assert_eq!(q["values"][0], serde_json::json!([20.0, 50.0]), "{q}");
                materialized = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        assert!(
            materialized,
            "CQ background scheduler did not materialize results (execs={})",
            server.cq_runtime.executions_total()
        );

        server.cq_runtime.shutdown_all();
        let _ = tx.send(true);
        let _ = h_rest.await;
    }

    // --- Phase 2: Restart DataNode, verify CQ persists & resumes automatic scheduling, then DROP ---
    {
        let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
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

        // Write another point in the second window (6000..10000): 50.0 and 70.0 -> avg = 60.0.
        let w = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"INSERT INTO root.cq_in.d1(timestamp, s1) VALUES (7000, 70.0)"}"#,
        )
        .await;
        assert_eq!(w["code"], 200, "{w}");

        let mut updated = false;
        for _ in 0..40 {
            let q = rest_post(
                rest_addr,
                "/rest/v2/query",
                "root",
                "root",
                r#"{"sql":"SELECT avg_s1 FROM root.cq_out.d1"}"#,
            )
            .await;
            if q["values"][0] == serde_json::json!([20.0, 60.0]) {
                updated = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
        assert!(
            updated,
            "restarted CQ scheduler did not update materialized average"
        );

        // DROP CONTINUOUS QUERY + IF EXISTS.
        let dr = rest_post(
            rest_addr,
            "/rest/v2/nonQuery",
            "root",
            "root",
            r#"{"sql":"DROP CONTINUOUS QUERY cq_rollup"}"#,
        )
        .await;
        assert_eq!(dr["code"], 200, "{dr}");
        let dr2 = rest_post(
            rest_addr,
            "/rest/table/v1/nonQuery",
            "root",
            "root",
            r#"{"sql":"DROP CONTINUOUS QUERY IF EXISTS cq_rollup"}"#,
        )
        .await;
        assert_eq!(dr2["code"], 200, "{dr2}");

        let show_after = rest_post(
            rest_addr,
            "/rest/table/v1/query",
            "root",
            "root",
            r#"{"sql":"SHOW CONTINUOUS QUERIES"}"#,
        )
        .await;
        assert_eq!(show_after["dataset"], serde_json::json!([]));

        server.cq_runtime.shutdown_all();
        let _ = tx.send(true);
        let _ = h_rest.await;
    }
}
