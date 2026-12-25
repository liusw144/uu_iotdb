// Integration tests for Batch 3 production hardening:
// - Prometheus /metrics wiring (MemoryManager, StorageEngine read-only, AuditLogger, RPC count)
// - Kubernetes /healthz & /readyz HTTP probes (200 OK -> 503 Service Unavailable on read-only)
// - Crash-safe fsync atomic persistence roundtrip for Authorizer & SchemaRegion

use std::sync::Arc;

use iotdb_common::{PartialPath, TSStatusCode};
use iotdb_datanode::{ClientRpcServer, MetricsRegistry};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn http_get(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    String::from_utf8_lossy(&resp).to_string()
}

#[tokio::test]
async fn prometheus_metrics_and_k8s_health_probes() {
    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open_with_memory_budget(dir.path(), 4096).unwrap());

    // Trigger memory reservation + OOM rejection.
    let guard = server.memory.try_reserve(1024).unwrap();
    assert!(server.memory.try_reserve(4096).is_err());

    // Trigger audit events (1 success, 1 failure).
    server
        .audit
        .record("root", "LOGIN", "session", TSStatusCode::SuccessStatus);
    server.audit.record(
        "mallory",
        "LOGIN",
        "session",
        TSStatusCode::WrongLoginPassword,
    );

    let metrics = Arc::new(MetricsRegistry::from_server(Arc::clone(&server)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let m = Arc::clone(&metrics);
        async move {
            let _ = m.serve(listener, rx).await;
        }
    });

    // 1. /healthz always returns 200 OK.
    let health = http_get(addr, "/healthz").await;
    assert!(health.starts_with("HTTP/1.1 200 OK"), "{health}");
    assert!(health.contains("\"status\":\"ok\""), "{health}");

    // 2. /readyz returns 200 OK when writable.
    let ready = http_get(addr, "/readyz").await;
    assert!(ready.starts_with("HTTP/1.1 200 OK"), "{ready}");
    assert!(ready.contains("\"read_only\":false"), "{ready}");

    // 3. /metrics exposes live memory, audit, and read-only gauges.
    let prom = http_get(addr, "/metrics").await;
    assert!(prom.starts_with("HTTP/1.1 200 OK"), "{prom}");
    assert!(prom.contains("iotdb_rust_read_only 0"), "{prom}");
    assert!(prom.contains("iotdb_rust_memory_used_bytes 1024"), "{prom}");
    assert!(prom.contains("iotdb_rust_memory_peak_bytes 1024"), "{prom}");
    assert!(prom.contains("iotdb_rust_memory_max_bytes 4096"), "{prom}");
    assert!(
        prom.contains("iotdb_rust_memory_rejected_total 1"),
        "{prom}"
    );
    assert!(prom.contains("iotdb_rust_audit_events_total 2"), "{prom}");
    assert!(
        prom.contains("iotdb_rust_audit_auth_failures_total 1"),
        "{prom}"
    );

    // Drop reservation and switch to read-only mode.
    drop(guard);
    server.storage.set_read_only(true);

    // 4. /readyz flips to 503 Service Unavailable in read-only mode.
    let not_ready = http_get(addr, "/readyz").await;
    assert!(
        not_ready.starts_with("HTTP/1.1 503 Service Unavailable"),
        "{not_ready}"
    );
    assert!(not_ready.contains("\"read_only\":true"), "{not_ready}");

    let prom2 = http_get(addr, "/metrics").await;
    assert!(prom2.contains("iotdb_rust_read_only 1"), "{prom2}");
    assert!(prom2.contains("iotdb_rust_memory_used_bytes 0"), "{prom2}");

    let _ = tx.send(true);
    let _ = handle.await;
}

#[test]
fn crash_safe_fsync_persistence_roundtrip() {
    let dir = tempfile::tempdir().unwrap();
    let db = PartialPath::parse("root.prod_fsync").unwrap();
    {
        let srv = ClientRpcServer::open(dir.path()).unwrap();
        srv.auth.create_user("ops_user", "secret123").unwrap();
        srv.tree_schema.create_database(&db, None).unwrap();
        srv.tree_schema.snapshot().unwrap();
    }
    // Reopen from disk and verify both auth.snapshot and mtree-1.snapshot survived atomically.
    let reopened = ClientRpcServer::open(dir.path()).unwrap();
    reopened.auth.authenticate("ops_user", "secret123").unwrap();
    let dbs = reopened
        .tree_schema
        .list_databases(&PartialPath::parse("root.**").unwrap());
    assert!(dbs.iter().any(|d| d == "root.prod_fsync"), "{dbs:?}");
}

#[tokio::test]
async fn ainode_endpoint_and_prometheus_metrics_exposed() {
    let dir = tempfile::tempdir().unwrap();
    let server = Arc::new(ClientRpcServer::open(dir.path()).unwrap());
    assert_eq!(server.effective_ainode_endpoint(), None);
    assert_eq!(server.running_ainodes_count(), 0);

    server.set_ainode_endpoint(Some("127.0.0.1:10810".into()));
    assert_eq!(
        server.effective_ainode_endpoint().as_deref(),
        Some("127.0.0.1:10810")
    );
    assert_eq!(server.running_ainodes_count(), 1);

    server
        .ainode_inference_total
        .fetch_add(2, std::sync::atomic::Ordering::Relaxed);
    server
        .ainode_inference_latency
        .observe(std::time::Duration::from_millis(25));
    server
        .ainode_inference_latency
        .observe(std::time::Duration::from_millis(120));

    let metrics = Arc::new(MetricsRegistry::from_server(Arc::clone(&server)));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::watch::channel(false);
    let handle = tokio::spawn({
        let m = Arc::clone(&metrics);
        async move {
            let _ = m.serve(listener, rx).await;
        }
    });

    let prom = http_get(addr, "/metrics").await;
    assert!(prom.starts_with("HTTP/1.1 200 OK"), "{prom}");
    assert!(prom.contains("iotdb_rust_ainodes_running 1"), "{prom}");
    assert!(
        prom.contains("iotdb_rust_ainode_inference_total 2"),
        "{prom}"
    );
    assert!(
        prom.contains("iotdb_rust_ainode_inference_duration_seconds_count 2"),
        "{prom}"
    );

    let _ = tx.send(true);
    let _ = handle.await;
}
