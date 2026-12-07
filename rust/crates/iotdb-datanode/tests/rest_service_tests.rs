use std::sync::Arc;

use iotdb_datanode::{ClientRpcServer, RestServer};
use serde_json::Value;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn http_request(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    auth: Option<&str>,
    body: Option<&str>,
) -> (u16, Value) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let payload = body.unwrap_or("");
    let auth_line = auth
        .map(|a| format!("Authorization: {a}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth_line}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let text = String::from_utf8_lossy(&resp);
    let (hdr, body_str) = text.split_once("\r\n\r\n").unwrap();
    let status: u16 = hdr
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let json: Value = serde_json::from_str(body_str).unwrap();
    (status, json)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_service_ping_auth_tree_v2_and_table_v1_end_to_end() {
    let dir = TempDir::new().unwrap();
    let rpc = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest = Arc::new(RestServer::new(rpc));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn(Arc::clone(&rest).serve(listener, rx));

    // "root:root" base64 = "cm9vdDpyb290"
    let basic_root = Some("Basic cm9vdDpyb290");

    // 1. GET /ping (no auth required)
    let (st, j) = http_request(addr, "GET", "/ping", None, None).await;
    assert_eq!(st, 200);
    assert_eq!(j["code"], 200);

    // 2. Unauthorized -> 401
    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/v2/nonQuery",
        None,
        Some(r#"{"sql":"CREATE DATABASE root.rest"}"#),
    )
    .await;
    assert_eq!(st, 401);
    assert_eq!(j["code"], 801);

    // 3. Tree REST v2: nonQuery + insertTablet + query
    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/v2/nonQuery",
        basic_root,
        Some(r#"{"sql":"CREATE DATABASE root.rest"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["code"], 200);

    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/v2/insertTablet",
        basic_root,
        Some(
            r#"{"device":"root.rest.d1","timestamps":[100,200],"measurements":["s1"],"data_types":["DOUBLE"],"values":[[12.5,25.0]],"is_aligned":false}"#,
        ),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["code"], 200);

    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/v2/query",
        basic_root,
        Some(r#"{"sql":"SELECT s1 FROM root.rest.d1"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["expressions"][0], "root.rest.d1.s1");
    assert_eq!(j["timestamps"], serde_json::json!([100, 200]));
    assert_eq!(j["values"][0], serde_json::json!([12.5, 25.0]));

    // 4. Table REST v1: nonQuery + query
    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/table/v1/nonQuery",
        basic_root,
        Some(r#"{"sql":"CREATE DATABASE tdb"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["code"], 200);

    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/table/v1/nonQuery",
        basic_root,
        Some(r#"{"database":"tdb","sql":"CREATE TABLE t1 (dev STRING TAG, temp DOUBLE FIELD)"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["code"], 200);

    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/table/v1/nonQuery",
        basic_root,
        Some(r#"{"database":"tdb","sql":"INSERT INTO t1(time, dev, temp) VALUES (1000, 'd1', 36.5)"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["code"], 200);

    let (st, j) = http_request(
        addr,
        "POST",
        "/rest/table/v1/query",
        basic_root,
        Some(r#"{"database":"tdb","sql":"SELECT dev, temp FROM t1"}"#),
    )
    .await;
    assert_eq!(st, 200);
    assert_eq!(j["column_names"], serde_json::json!(["dev", "temp"]));
    assert_eq!(j["dataset"][0][0], "d1");
    assert_eq!(j["dataset"][0][1], 36.5);

    let _ = tx.send(true);
    let _ = handle.await;
}
