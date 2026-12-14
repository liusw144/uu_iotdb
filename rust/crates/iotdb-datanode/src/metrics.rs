// Ported from:
// - iotdb-core/metrics/core/src/main/java/org/apache/iotdb/metrics/reporter/prometheus/PrometheusReporter.java

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{debug, info};

use crate::catalog::Catalog;
use crate::guard::{AuditLogger, DiskWatermarkMonitor, MemoryManager};
use crate::query_manager::QueryManager;
use crate::rpc::ClientRpcServer;
use crate::storage_engine::StorageEngine;

/// Production Prometheus metrics registry and Kubernetes health probe server
/// (`/metrics`, `/healthz`, `/readyz`) for the standalone Rust DataNode.
pub struct MetricsRegistry {
    start_time: Instant,
    rpc_requests_total: Arc<AtomicU64>,
    active_connections: Option<Arc<AtomicU64>>,
    catalog: Arc<Catalog>,
    storage: Option<Arc<StorageEngine>>,
    memory: Option<Arc<MemoryManager>>,
    audit: Option<Arc<AuditLogger>>,
    disk_monitor: Option<Arc<DiskWatermarkMonitor>>,
    query_manager: Option<Arc<QueryManager>>,
}

impl MetricsRegistry {
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Self {
            start_time: Instant::now(),
            rpc_requests_total: Arc::new(AtomicU64::new(0)),
            active_connections: None,
            catalog,
            storage: None,
            memory: None,
            audit: None,
            disk_monitor: None,
            query_manager: None,
        }
    }

    /// Creates a `MetricsRegistry` wired directly into a live `ClientRpcServer`
    /// to expose RPC traffic, active connections, memory watermarks, disk free space,
    /// read-only state, query governance, and audit counters.
    pub fn from_server(server: Arc<ClientRpcServer>) -> Self {
        Self {
            start_time: Instant::now(),
            rpc_requests_total: Arc::clone(&server.rpc_requests_total),
            active_connections: Some(Arc::clone(&server.active_connections)),
            catalog: Arc::clone(&server.catalog),
            storage: Some(Arc::clone(&server.storage)),
            memory: Some(Arc::clone(&server.memory)),
            audit: Some(Arc::clone(&server.audit)),
            disk_monitor: Some(Arc::clone(&server.disk_monitor)),
            query_manager: Some(Arc::clone(&server.query_manager)),
        }
    }

    pub fn inc_rpc_requests(&self) {
        self.rpc_requests_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns whether the node is currently in read-only protection mode.
    pub fn is_read_only(&self) -> bool {
        self.storage
            .as_ref()
            .map(|s| s.is_read_only())
            .unwrap_or(false)
    }

    /// Render Prometheus text exposition format (`text/plain; version=0.0.4`).
    pub fn render_prometheus(&self) -> String {
        let uptime = self.start_time.elapsed().as_secs_f64();
        let reqs = self.rpc_requests_total.load(Ordering::Relaxed);
        let dbs = self.catalog.list_databases().len();
        let read_only = if self.is_read_only() { 1 } else { 0 };
        let (mem_used, mem_peak, mem_max, mem_rej) = match &self.memory {
            Some(m) => (
                m.used_bytes(),
                m.peak_bytes(),
                m.max_bytes(),
                m.rejected_total(),
            ),
            None => (0, 0, 0, 0),
        };
        let (audit_events, audit_auth_fail, audit_rotations) = match &self.audit {
            Some(a) => (
                a.events_total(),
                a.auth_failures_total(),
                a.rotations_total(),
            ),
            None => (0, 0, 0),
        };
        let (tsfiles_total, compactions_total, ttl_purged_total, memtable_bytes, auto_flushes) =
            match &self.storage {
                Some(s) => (
                    s.total_tsfiles(),
                    s.compactions_total(),
                    s.ttl_purged_files_total(),
                    s.total_memtable_bytes(),
                    s.auto_flushes_total(),
                ),
                None => (0, 0, 0, 0, 0),
            };
        let (active_queries, slow_queries_total, timed_out_queries_total) =
            match &self.query_manager {
                Some(q) => (
                    q.active_queries_count(),
                    q.slow_queries_total(),
                    q.timed_out_queries_total(),
                ),
                None => (0, 0, 0),
            };
        let active_conns = self
            .active_connections
            .as_ref()
            .map(|c| c.load(Ordering::Relaxed))
            .unwrap_or(0);
        let disk_free = self
            .disk_monitor
            .as_ref()
            .map(|d| d.last_free_bytes())
            .unwrap_or(0);

        format!(
            "# HELP iotdb_rust_up Whether the Rust IoTDB DataNode is up.\n\
             # TYPE iotdb_rust_up gauge\n\
             iotdb_rust_up 1\n\
             # HELP iotdb_rust_uptime_seconds Process uptime in seconds.\n\
             # TYPE iotdb_rust_uptime_seconds gauge\n\
             iotdb_rust_uptime_seconds {uptime:.3}\n\
             # HELP iotdb_rust_databases_total Total databases registered in catalog.\n\
             # TYPE iotdb_rust_databases_total gauge\n\
             iotdb_rust_databases_total {dbs}\n\
             # HELP iotdb_rust_rpc_requests_total Total Thrift RPC requests handled.\n\
             # TYPE iotdb_rust_rpc_requests_total counter\n\
             iotdb_rust_rpc_requests_total {reqs}\n\
             # HELP iotdb_rust_read_only Whether StorageEngine is in read-only protection mode (1=read-only).\n\
             # TYPE iotdb_rust_read_only gauge\n\
             iotdb_rust_read_only {read_only}\n\
             # HELP iotdb_rust_memory_used_bytes Current reserved bytes in MemoryManager.\n\
             # TYPE iotdb_rust_memory_used_bytes gauge\n\
             iotdb_rust_memory_used_bytes {mem_used}\n\
             # HELP iotdb_rust_memory_peak_bytes Peak reserved bytes in MemoryManager.\n\
             # TYPE iotdb_rust_memory_peak_bytes gauge\n\
             iotdb_rust_memory_peak_bytes {mem_peak}\n\
             # HELP iotdb_rust_memory_max_bytes Configured global memory budget in bytes.\n\
             # TYPE iotdb_rust_memory_max_bytes gauge\n\
             iotdb_rust_memory_max_bytes {mem_max}\n\
             # HELP iotdb_rust_memory_rejected_total Total requests rejected by OOM MemoryManager.\n\
             # TYPE iotdb_rust_memory_rejected_total counter\n\
             iotdb_rust_memory_rejected_total {mem_rej}\n\
             # HELP iotdb_rust_audit_events_total Total security audit events recorded.\n\
             # TYPE iotdb_rust_audit_events_total counter\n\
             iotdb_rust_audit_events_total {audit_events}\n\
             # HELP iotdb_rust_audit_auth_failures_total Total authentication/authorization failures.\n\
             # TYPE iotdb_rust_audit_auth_failures_total counter\n\
             iotdb_rust_audit_auth_failures_total {audit_auth_fail}\n\
             # HELP iotdb_rust_active_connections Current active Thrift TCP connections.\n\
             # TYPE iotdb_rust_active_connections gauge\n\
             iotdb_rust_active_connections {active_conns}\n\
             # HELP iotdb_rust_disk_free_bytes Last observed free bytes on DataNode storage volume.\n\
             # TYPE iotdb_rust_disk_free_bytes gauge\n\
             iotdb_rust_disk_free_bytes {disk_free}\n\
             # HELP iotdb_rust_tsfiles_total Total managed TsFiles across all open DataRegions.\n\
             # TYPE iotdb_rust_tsfiles_total gauge\n\
             iotdb_rust_tsfiles_total {tsfiles_total}\n\
             # HELP iotdb_rust_compactions_total Total inner-space compaction tasks completed.\n\
             # TYPE iotdb_rust_compactions_total counter\n\
             iotdb_rust_compactions_total {compactions_total}\n\
             # HELP iotdb_rust_ttl_purged_files_total Total expired TsFiles purged by TTL maintenance.\n\
             # TYPE iotdb_rust_ttl_purged_files_total counter\n\
             iotdb_rust_ttl_purged_files_total {ttl_purged_total}\n\
             # HELP iotdb_rust_audit_rotations_total Total audit.log size-based rotations.\n\
             # TYPE iotdb_rust_audit_rotations_total counter\n\
             iotdb_rust_audit_rotations_total {audit_rotations}\n\
             # HELP iotdb_rust_active_queries Current active paginated server-side query cursors.\n\
             # TYPE iotdb_rust_active_queries gauge\n\
             iotdb_rust_active_queries {active_queries}\n\
             # HELP iotdb_rust_slow_queries_total Total queries exceeding slow_query_threshold_ms.\n\
             # TYPE iotdb_rust_slow_queries_total counter\n\
             iotdb_rust_slow_queries_total {slow_queries_total}\n\
             # HELP iotdb_rust_timed_out_queries_total Total queries cancelled by query_timeout_ms.\n\
             # TYPE iotdb_rust_timed_out_queries_total counter\n\
             iotdb_rust_timed_out_queries_total {timed_out_queries_total}\n\
             # HELP iotdb_rust_memtable_bytes Estimated bytes currently buffered in active MemTables.\n\
             # TYPE iotdb_rust_memtable_bytes gauge\n\
             iotdb_rust_memtable_bytes {memtable_bytes}\n\
             # HELP iotdb_rust_auto_flushes_total Total backpressure auto-flushes triggered by MemTable watermark.\n\
             # TYPE iotdb_rust_auto_flushes_total counter\n\
             iotdb_rust_auto_flushes_total {auto_flushes}\n"
        )
    }

    /// Dispatches an HTTP request path to `/metrics`, `/healthz`, or `/readyz`.
    pub fn route_http(&self, path: &str) -> (&'static str, &'static str, String) {
        let clean = path.split('?').next().unwrap_or(path);
        match clean {
            "/healthz" => (
                "200 OK",
                "application/json",
                "{\"status\":\"ok\"}".to_string(),
            ),
            "/readyz" => {
                if self.is_read_only() {
                    (
                        "503 Service Unavailable",
                        "application/json",
                        "{\"status\":\"read_only\",\"read_only\":true}".to_string(),
                    )
                } else {
                    (
                        "200 OK",
                        "application/json",
                        "{\"status\":\"ready\",\"read_only\":false}".to_string(),
                    )
                }
            }
            _ => (
                "200 OK",
                "text/plain; version=0.0.4; charset=utf-8",
                self.render_prometheus(),
            ),
        }
    }

    /// Serve HTTP `/metrics`, `/healthz`, and `/readyz` on `listener` until `shutdown` resolves.
    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let addr = listener.local_addr()?;
        info!(
            "Prometheus metrics & health probes listening on http://{addr} (/metrics, /healthz, /readyz)"
        );
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                res = listener.accept() => {
                    let (mut stream, peer) = res?;
                    let reg = Arc::clone(&self);
                    tokio::spawn(async move {
                        let mut buf = [0u8; 1024];
                        let n = stream.read(&mut buf).await.unwrap_or(0);
                        let req_line = String::from_utf8_lossy(&buf[..n]);
                        let path = req_line
                            .lines()
                            .next()
                            .and_then(|l| l.split_whitespace().nth(1))
                            .unwrap_or("/metrics");
                        let (status, content_type, body) = reg.route_http(path);
                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        if let Err(e) = stream.write_all(resp.as_bytes()).await {
                            debug!("metrics write error to {peer}: {e}");
                        }
                    });
                }
            }
        }
        Ok(())
    }
}
