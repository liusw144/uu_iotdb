// Integration tests for Phase 2 & Phase 4:
// 1. HTTP/1.1 Keep-Alive persistent connection reuse (multiple REST requests on 1 TCP stream)
// 2. HTTP/1.1 `Transfer-Encoding: chunked` request body decoding
// 3. Thrift `executeBatchStatement` & `fetchMetadata` (JDBC / DBeaver compatibility)

use std::sync::Arc;

use iotdb_common::TSStatusCode;
use iotdb_datanode::{ClientRpcServer, RestServer, SqlDialect};
use iotdb_thrift::client::{TsExecuteBatchStatementReq, TsFetchMetadataReq};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn read_one_http_response(stream: &mut TcpStream) -> String {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "unexpected EOF reading HTTP response");
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos + 4;
        }
    };
    let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let content_len: usize = header_str
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            if k.eq_ignore_ascii_case("content-length") {
                v.trim().parse().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while buf.len() < header_end + content_len {
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0);
        buf.extend_from_slice(&tmp[..n]);
    }
    String::from_utf8_lossy(&buf[..header_end + content_len]).to_string()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rest_http11_keep_alive_and_chunked_encoding_on_single_connection() {
    let dir = tempfile::tempdir().unwrap();
    let srv = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    let rest = Arc::new(RestServer::new(srv));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let r = Arc::clone(&rest);
        async move {
            let _ = r.serve(listener, rx).await;
        }
    });

    // Open ONE TCP connection and send 3 sequential requests (including 1 chunked POST).
    let mut stream = TcpStream::connect(addr).await.unwrap();

    // Request 1: GET /ping (Keep-Alive)
    stream
        .write_all(b"GET /ping HTTP/1.1\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n")
        .await
        .unwrap();
    let r1 = read_one_http_response(&mut stream).await;
    assert!(r1.contains("200 OK") && r1.contains("keep-alive"), "{r1}");

    // Request 2: POST /rest/v2/nonQuery with `Transfer-Encoding: chunked` on the SAME connection!
    let part1 = r#"{"sql":"INSERT INTO root.ka.d1(timestamp, s1) "#;
    let part2 = r#"VALUES (1000, 77.5)"}"#;
    let chunked_req = format!(
        "POST /rest/v2/nonQuery HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDpyb290\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n{:x}\r\n{}\r\n{:x}\r\n{}\r\n0\r\n\r\n",
        part1.len(),
        part1,
        part2.len(),
        part2
    );
    stream.write_all(chunked_req.as_bytes()).await.unwrap();
    let r2 = read_one_http_response(&mut stream).await;
    assert!(r2.contains("\"code\":200"), "{r2}");

    // Request 3: POST /rest/v2/query with `Connection: close` on the SAME connection!
    let qbody = r#"{"sql":"SELECT s1 FROM root.ka.d1"}"#;
    let qreq = format!(
        "POST /rest/v2/query HTTP/1.1\r\nHost: localhost\r\nAuthorization: Basic cm9vdDpyb290\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{qbody}",
        qbody.len()
    );
    stream.write_all(qreq.as_bytes()).await.unwrap();
    let r3 = read_one_http_response(&mut stream).await;
    assert!(
        r3.contains("77.5") && r3.contains("Connection: close"),
        "{r3}"
    );

    let _ = tx.send(true);
    let _ = handle.await;
}

#[test]
fn thrift_execute_batch_statement_and_fetch_metadata_for_jdbc() {
    let dir = tempfile::tempdir().unwrap();
    let srv = ClientRpcServer::open(dir.path()).unwrap();
    let sid = srv
        .sessions
        .create_authenticated_session("root", "UTC", SqlDialect::Tree, None);

    // 1. executeBatchStatement (JDBC Statement.executeBatch)
    let batch_status = srv.execute_batch_statement_req(TsExecuteBatchStatementReq {
        session_id: sid,
        statements: vec![
            "CREATE DATABASE root.jdbc_db".into(),
            "INSERT INTO root.jdbc_db.d1(timestamp, temp) VALUES (1000, 21.5)".into(),
            "INSERT INTO root.jdbc_db.d1(timestamp, temp) VALUES (2000, 22.5)".into(),
        ],
    });
    assert_eq!(batch_status.code, TSStatusCode::SuccessStatus.code());
    assert_eq!(batch_status.sub_status.unwrap().len(), 3);

    // 2. fetchMetadata: SHOW_DATABASES, COLUMNS, DATA_TYPE, METADATA_IN_JSON
    let dbs = srv.fetch_metadata_req(TsFetchMetadataReq {
        session_id: sid,
        r#type: "SHOW_DATABASES".into(),
        column_path: None,
    });
    assert_eq!(dbs.status.code, 200);
    assert!(dbs
        .columns_list
        .unwrap()
        .iter()
        .any(|d| d.as_str() == "root.jdbc_db"));

    let cols = srv.fetch_metadata_req(TsFetchMetadataReq {
        session_id: sid,
        r#type: "COLUMNS".into(),
        column_path: Some("root.jdbc_db.**".into()),
    });
    assert_eq!(cols.status.code, 200);
    assert!(cols
        .columns_list
        .unwrap()
        .iter()
        .any(|c| c.as_str() == "root.jdbc_db.d1.temp"));

    let dt = srv.fetch_metadata_req(TsFetchMetadataReq {
        session_id: sid,
        r#type: "DATA_TYPE".into(),
        column_path: Some("root.jdbc_db.d1.temp".into()),
    });
    assert_eq!(dt.status.code, 200);
    assert!(dt.data_type.is_some());
}
