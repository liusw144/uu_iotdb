// Ported from:
// - iotdb-core/metrics/core/src/main/java/org/apache/iotdb/metrics/reporter/prometheus/PrometheusReporter.java

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tracing::{debug, info};

use crate::catalog::Catalog;

/// Lightweight Prometheus metrics registry for the standalone Rust DataNode.
pub struct MetricsRegistry {
    start_time: Instant,
    rpc_requests_total: AtomicU64,
    catalog: Arc<Catalog>,
}

impl MetricsRegistry {
    pub fn new(catalog: Arc<Catalog>) -> Self {
        Self {
            start_time: Instant::now(),
            rpc_requests_total: AtomicU64::new(0),
            catalog,
        }
    }

    pub fn inc_rpc_requests(&self) {
        self.rpc_requests_total.fetch_add(1, Ordering::Relaxed);
    }

    /// Render Prometheus text exposition format (`text/plain; version=0.0.4`).
    pub fn render_prometheus(&self) -> String {
        let uptime = self.start_time.elapsed().as_secs_f64();
        let reqs = self.rpc_requests_total.load(Ordering::Relaxed);
        let dbs = self.catalog.list_databases().len();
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
             iotdb_rust_rpc_requests_total {reqs}\n"
        )
    }

    /// Serve HTTP `/metrics` on `listener` until `shutdown` resolves.
    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let addr = listener.local_addr()?;
        info!("Prometheus metrics endpoint listening on http://{addr}/metrics");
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
                        let _ = stream.read(&mut buf).await;
                        let body = reg.render_prometheus();
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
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
