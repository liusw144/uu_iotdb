use std::sync::Arc;

use iotdb_datanode::{Catalog, MetricsRegistry};
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[tokio::test]
async fn prometheus_metrics_http_endpoint_responds_200() {
    let dir = tempdir().unwrap();
    let catalog = Arc::new(Catalog::open(dir.path().join("catalog.redb")).unwrap());
    let metrics = Arc::new(MetricsRegistry::new(catalog));
    metrics.inc_rpc_requests();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);

    let srv = Arc::clone(&metrics);
    let handle = tokio::spawn(async move {
        let _ = srv.serve(listener, rx).await;
    });

    let mut client = TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut resp = String::new();
    client.read_to_string(&mut resp).await.unwrap();

    assert!(resp.starts_with("HTTP/1.1 200 OK"), "unexpected: {resp}");
    assert!(resp.contains("iotdb_rust_up 1"));
    assert!(resp.contains("iotdb_rust_rpc_requests_total 1"));

    let _ = tx.send(true);
    let _ = handle.await;
}
