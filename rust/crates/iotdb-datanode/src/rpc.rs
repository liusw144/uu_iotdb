// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/ClientRPCServiceImpl.java#ClientRPCServiceImpl
// - iotdb-client/session/src/main/java/org/apache/iotdb/session/SessionConnection.java

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::{TSStatusCode, IOTDB_VERSION};
use iotdb_query::TreeLastCache;
use iotdb_schema::SchemaRegion;
use iotdb_thrift::client::{
    ServerProperties, TsCloseOperationReq, TsCloseSessionReq, TsExecuteBatchStatementReq,
    TsExecuteStatementReq, TsExecuteStatementResp, TsFetchMetadataReq, TsFetchMetadataResp,
    TsFetchResultsReq, TsFetchResultsResp, TsGetTimeZoneResp, TsInsertRecordReq,
    TsInsertRecordsOfOneDeviceReq, TsInsertRecordsReq, TsInsertStringRecordReq,
    TsInsertStringRecordsOfOneDeviceReq, TsInsertStringRecordsReq, TsInsertTabletReq,
    TsInsertTabletsReq, TsOpenSessionReq, TsOpenSessionResp, TsProtocolVersion, TsSetTimeZoneReq,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::{TAsyncCompactProtocol, TCompactOutputProtocol};
use iotdb_thrift::pilota::thrift::{
    Message, TAsyncInputProtocol, TFieldIdentifier, TInputProtocol, TMessageIdentifier,
    TMessageType, TOutputProtocol, TStructIdentifier, TType,
};
use iotdb_thrift::pilota::AHashMap;
use parking_lot::RwLock;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

use crate::auth::{Authorizer, SystemPrivilege};
use crate::catalog::Catalog;
use crate::cluster::ClusterRuntime;
use crate::executor::execute_statement;
use crate::guard::{AuditLogger, DiskWatermarkMonitor, MemoryManager};
use crate::metrics::LatencyHistogram;
use crate::query_manager::QueryManager;
use crate::session::{SessionManager, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::tree_executor::execute_tree_statement;
use crate::tree_write::{
    execute_tree_insert_record, execute_tree_insert_records,
    execute_tree_insert_records_of_one_device, execute_tree_insert_string_record,
    execute_tree_insert_string_records, execute_tree_insert_string_records_of_one_device,
    execute_tree_insert_tablet, execute_tree_insert_tablets, TreeWriteConfig,
};
use crate::tsblock::{TsBlock, TsColumn};
use crate::write::handle_insert_tablet_rpc;

const MAX_FRAME_SIZE: usize = 64 * 1024 * 1024; // 64 MiB

/// Detected Thrift wire protocol for an incoming framed request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WireProtocol {
    Binary,
    Compact,
}

/// Shared state for the standalone Rust DataNode Thrift RPC server.
pub struct ClientRpcServer {
    pub sessions: Arc<SessionManager>,
    pub catalog: Arc<Catalog>,
    pub storage: Arc<StorageEngine>,
    pub tree_schema: Arc<SchemaRegion>,
    pub tree_write_config: TreeWriteConfig,
    pub tree_last_cache: Arc<TreeLastCache>,
    pub auth: Arc<Authorizer>,
    pub memory: Arc<MemoryManager>,
    pub audit: Arc<AuditLogger>,
    pub disk_monitor: Arc<DiskWatermarkMonitor>,
    pub query_manager: Arc<QueryManager>,
    pub rpc_requests_total: Arc<AtomicU64>,
    pub rest_requests_total: Arc<AtomicU64>,
    pub mqtt_messages_total: Arc<AtomicU64>,
    pub write_latency: Arc<LatencyHistogram>,
    pub query_latency: Arc<LatencyHistogram>,
    pub active_connections: Arc<AtomicU64>,
    pub cluster: RwLock<Option<Arc<ClusterRuntime>>>,
    conn_semaphore: Arc<tokio::sync::Semaphore>,
    idle_timeout: Duration,
}

impl Default for ClientRpcServer {
    fn default() -> Self {
        Self::new()
    }
}

impl ClientRpcServer {
    /// Creates an ephemeral `ClientRpcServer` backed by a unique temporary directory.
    pub fn new() -> Self {
        let tmp_dir = std::env::temp_dir().join(format!(
            "iotdb-rust-node-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        Self::open(&tmp_dir).expect("failed to open ephemeral DataNode")
    }

    /// Opens a persistent `ClientRpcServer` storing metadata and data under `data_dir`
    /// with the default 2 GiB global memory budget.
    pub fn open(data_dir: impl AsRef<Path>) -> anyhow::Result<Self> {
        Self::open_with_memory_budget(data_dir, 2 * 1024 * 1024 * 1024)
    }

    /// Opens a persistent `ClientRpcServer` with an explicit global memory ceiling in bytes.
    pub fn open_with_memory_budget(
        data_dir: impl AsRef<Path>,
        max_memory_bytes: u64,
    ) -> anyhow::Result<Self> {
        Self::open_with_limits(
            data_dir,
            max_memory_bytes,
            1024,
            Duration::from_secs(300),
            512 * 1024 * 1024,
        )
    }

    /// Opens a persistent `ClientRpcServer` with explicit memory, connection, idle-timeout,
    /// and disk-watermark limits.
    pub fn open_with_limits(
        data_dir: impl AsRef<Path>,
        max_memory_bytes: u64,
        max_connections: usize,
        idle_timeout: Duration,
        disk_min_free_bytes: u64,
    ) -> anyhow::Result<Self> {
        let root = data_dir.as_ref();
        std::fs::create_dir_all(root)?;
        let catalog_path = root.join("catalog.redb");
        let catalog = Catalog::open(&catalog_path)?;
        let storage = StorageEngine::new(root);
        let tree_schema = SchemaRegion::open(root.join("system").join("schema").join("tree"))?;
        let auth = Arc::new(Authorizer::open(root.join("system").join("users"))?);
        let audit = AuditLogger::open(root.join("system").join("audit.log"))?;
        let disk_monitor = DiskWatermarkMonitor::new(root, disk_min_free_bytes);
        Ok(Self {
            sessions: Arc::new(SessionManager::with_authorizer(Arc::clone(&auth))),
            catalog: Arc::new(catalog),
            storage: Arc::new(storage),
            tree_schema: Arc::new(tree_schema),
            tree_write_config: TreeWriteConfig::default(),
            tree_last_cache: Arc::new(TreeLastCache::new()),
            auth,
            memory: Arc::new(MemoryManager::new(max_memory_bytes)),
            audit: Arc::new(audit),
            disk_monitor: Arc::new(disk_monitor),
            query_manager: Arc::new(QueryManager::default()),
            rpc_requests_total: Arc::new(AtomicU64::new(0)),
            rest_requests_total: Arc::new(AtomicU64::new(0)),
            mqtt_messages_total: Arc::new(AtomicU64::new(0)),
            write_latency: Arc::new(LatencyHistogram::new()),
            query_latency: Arc::new(LatencyHistogram::new()),
            active_connections: Arc::new(AtomicU64::new(0)),
            cluster: RwLock::new(None),
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_connections.max(1))),
            idle_timeout,
        })
    }

    /// Binds to `addr` and serves framed Thrift RPC connections until `shutdown` resolves.
    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        self.serve_with_tls(listener, None, shutdown).await
    }

    /// Serves framed Thrift RPC connections (plain TCP or TLS/mTLS when `tls` is `Some`).
    pub async fn serve_with_tls(
        self: Arc<Self>,
        listener: TcpListener,
        tls: Option<TlsAcceptor>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        let local_addr = listener.local_addr()?;
        let proto = if tls.is_some() { "TLS" } else { "TCP" };
        info!("Rust IoTDB DataNode listening on {local_addr} ({proto})");
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        info!("DataNode shutting down");
                        break;
                    }
                }
                accept_res = listener.accept() => {
                    let (stream, peer) = accept_res?;
                    let _ = stream.set_nodelay(true);
                    let permit = match Arc::clone(&self.conn_semaphore).try_acquire_owned() {
                        Ok(p) => p,
                        Err(_) => {
                            warn!("max connections reached; rejecting TCP client {peer}");
                            drop(stream);
                            continue;
                        }
                    };
                    let srv = Arc::clone(&self);
                    let tls_acc = tls.clone();
                    srv.active_connections.fetch_add(1, Ordering::Relaxed);
                    tokio::spawn(async move {
                        let _permit = permit;
                        let res = match tls_acc {
                            Some(acceptor) => match acceptor.accept(stream).await {
                                Ok(tls_stream) => srv.handle_connection(tls_stream, peer).await,
                                Err(e) => Err(anyhow::anyhow!("TLS handshake failed: {e}")),
                            },
                            None => srv.handle_connection(stream, peer).await,
                        };
                        if let Err(e) = res {
                            debug!("connection {peer} closed: {e}");
                        }
                        srv.active_connections.fetch_sub(1, Ordering::Relaxed);
                    });
                }
            }
        }
        Ok(())
    }

    async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        mut stream: S,
        peer: SocketAddr,
    ) -> anyhow::Result<()> {
        let mut len_buf = [0u8; 4];
        loop {
            let read_res =
                tokio::time::timeout(self.idle_timeout, stream.read_exact(&mut len_buf)).await;
            match read_res {
                Ok(Ok(_)) => {}
                Ok(Err(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => {
                    debug!(
                        "closing idle RPC connection {peer} after {:?}",
                        self.idle_timeout
                    );
                    return Ok(());
                }
            }
            let frame_len = u32::from_be_bytes(len_buf) as usize;
            if frame_len == 0 || frame_len > MAX_FRAME_SIZE {
                anyhow::bail!("invalid Thrift frame length {frame_len} from {peer}");
            }
            let _mem_guard = self
                .memory
                .try_reserve(frame_len as u64)
                .map_err(|e| anyhow::anyhow!("OOM guard rejected frame from {peer}: {e}"))?;
            self.rpc_requests_total.fetch_add(1, Ordering::Relaxed);
            let mut frame = vec![0u8; frame_len];
            stream.read_exact(&mut frame).await?;

            let wire_proto = detect_wire_protocol(&frame);
            let reply_payload = match wire_proto {
                WireProtocol::Binary => self.dispatch_binary(Bytes::from(frame))?,
                WireProtocol::Compact => self.dispatch_compact(&frame).await?,
            };

            let mut framed_out = BytesMut::with_capacity(4 + reply_payload.len());
            framed_out.put_u32(reply_payload.len() as u32);
            framed_out.put_slice(&reply_payload);
            stream.write_all(&framed_out).await?;
            stream.flush().await?;
        }
    }

    fn dispatch_binary(&self, mut payload: Bytes) -> anyhow::Result<Bytes> {
        let mut iprot = TBinaryProtocol::new(&mut payload, true);
        let mut out_buf = BytesMut::with_capacity(256);
        let mut oprot = TBinaryProtocol::new(&mut out_buf, true);
        self.dispatch_with_protocols(&mut iprot, &mut oprot)?;
        Ok(out_buf.freeze())
    }

    async fn dispatch_compact(&self, mut payload: &[u8]) -> anyhow::Result<Bytes> {
        let mut iprot = TAsyncCompactProtocol::new(&mut payload);
        let mut out_buf = BytesMut::with_capacity(256);
        let mut oprot = TCompactOutputProtocol::new(&mut out_buf, true);
        let msg = iprot.read_message_begin().await?;
        let method = msg.name.to_string();
        let seq_id = msg.sequence_number;
        debug!("RPC call (compact): {method} (seq={seq_id})");

        match method.as_str() {
            "openSession" => {
                let req: TsOpenSessionReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_open_session(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "closeSession" => {
                let req: TsCloseSessionReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_close_session(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "requestStatementId" => {
                let session_id = read_single_i64_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let stmt_id = self.sessions.request_statement_id(session_id).unwrap_or(-1);
                write_i64_reply(&mut oprot, &method, seq_id, stmt_id)?;
            }
            "getTimeZone" => {
                let session_id = read_single_i64_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = match self.sessions.get_time_zone(session_id) {
                    Ok(tz) => TsGetTimeZoneResp {
                        status: ok_status(),
                        time_zone: tz.into(),
                    },
                    Err(e) => TsGetTimeZoneResp {
                        status: err_status(e.status_code(), e.to_string()),
                        time_zone: "UTC".into(),
                    },
                };
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "setTimeZone" => {
                let req: TsSetTimeZoneReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = match self
                    .sessions
                    .set_time_zone(req.session_id, req.time_zone.to_string())
                {
                    Ok(()) => ok_status(),
                    Err(e) => err_status(e.status_code(), e.to_string()),
                };
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "getProperties" => {
                skip_args_struct_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_get_properties();
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "testConnectionEmptyRPC" | "cancelOperation" => {
                skip_args_struct_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                write_struct_reply(&mut oprot, &method, seq_id, &ok_status())?;
            }
            "closeOperation" => {
                let req: TsCloseOperationReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                if let Some(qid) = req.query_id {
                    self.query_manager.close_query(qid);
                }
                write_struct_reply(&mut oprot, &method, seq_id, &ok_status())?;
            }
            "fetchResultsV2" | "fetchResults" => {
                let req: TsFetchResultsReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_fetch_results(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "executeBatchStatement" => {
                let req: TsExecuteBatchStatementReq =
                    read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_execute_batch_statement(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "fetchMetadata" => {
                let req: TsFetchMetadataReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_fetch_metadata(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "executeStatementV2"
            | "executeQueryStatementV2"
            | "executeUpdateStatementV2"
            | "executeStatement"
            | "executeQueryStatement"
            | "executeUpdateStatement" => {
                let req: TsExecuteStatementReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_execute_statement(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertTablet" => {
                let req: TsInsertTabletReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_tablet(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertTablets" => {
                let req: TsInsertTabletsReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_tablets(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertRecord" => {
                let req: TsInsertRecordReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_record(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertRecords" => {
                let req: TsInsertRecordsReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_records(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertRecordsOfOneDevice" => {
                let req: TsInsertRecordsOfOneDeviceReq =
                    read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_records_of_one_device(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertStringRecord" => {
                let req: TsInsertStringRecordReq = read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_string_record(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertStringRecords" => {
                let req: TsInsertStringRecordsReq =
                    read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_string_records(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            "insertStringRecordsOfOneDevice" => {
                let req: TsInsertStringRecordsOfOneDeviceReq =
                    read_single_struct_arg_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                let resp = self.handle_insert_string_records_of_one_device(req);
                write_struct_reply(&mut oprot, &method, seq_id, &resp)?;
            }
            other => {
                warn!("unimplemented RPC method (compact): {other}");
                skip_args_struct_async(&mut iprot).await?;
                iprot.read_message_end().await?;
                write_application_exception(
                    &mut oprot,
                    &method,
                    seq_id,
                    &format!("Unknown or unimplemented method: {other}"),
                )?;
            }
        }
        Ok(out_buf.freeze())
    }

    fn dispatch_with_protocols<I: TInputProtocol, O: TOutputProtocol>(
        &self,
        iprot: &mut I,
        oprot: &mut O,
    ) -> anyhow::Result<()> {
        let msg = iprot.read_message_begin()?;
        let method = msg.name.to_string();
        let seq_id = msg.sequence_number;
        debug!("RPC call: {method} (seq={seq_id})");

        match method.as_str() {
            "openSession" => {
                let req: TsOpenSessionReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_open_session(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "closeSession" => {
                let req: TsCloseSessionReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_close_session(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "requestStatementId" => {
                let session_id = read_single_i64_arg(iprot)?;
                iprot.read_message_end()?;
                let stmt_id = self.sessions.request_statement_id(session_id).unwrap_or(-1);
                write_i64_reply(oprot, &method, seq_id, stmt_id)?;
            }
            "getTimeZone" => {
                let session_id = read_single_i64_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = match self.sessions.get_time_zone(session_id) {
                    Ok(tz) => TsGetTimeZoneResp {
                        status: ok_status(),
                        time_zone: tz.into(),
                    },
                    Err(e) => TsGetTimeZoneResp {
                        status: err_status(e.status_code(), e.to_string()),
                        time_zone: "UTC".into(),
                    },
                };
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "setTimeZone" => {
                let req: TsSetTimeZoneReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = match self
                    .sessions
                    .set_time_zone(req.session_id, req.time_zone.to_string())
                {
                    Ok(()) => ok_status(),
                    Err(e) => err_status(e.status_code(), e.to_string()),
                };
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "getProperties" => {
                skip_args_struct(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_get_properties();
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "testConnectionEmptyRPC" => {
                skip_args_struct(iprot)?;
                iprot.read_message_end()?;
                let resp = ok_status();
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "cancelOperation" => {
                skip_args_struct(iprot)?;
                iprot.read_message_end()?;
                let resp = ok_status();
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "closeOperation" => {
                let req: TsCloseOperationReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                if let Some(qid) = req.query_id {
                    self.query_manager.close_query(qid);
                }
                let resp = ok_status();
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "fetchResultsV2" | "fetchResults" => {
                let req: TsFetchResultsReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_fetch_results(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "executeBatchStatement" => {
                let req: TsExecuteBatchStatementReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_execute_batch_statement(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "fetchMetadata" => {
                let req: TsFetchMetadataReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_fetch_metadata(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "executeStatementV2"
            | "executeQueryStatementV2"
            | "executeUpdateStatementV2"
            | "executeStatement"
            | "executeQueryStatement"
            | "executeUpdateStatement" => {
                let req: TsExecuteStatementReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_execute_statement(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertTablet" => {
                let req: TsInsertTabletReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_tablet(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertTablets" => {
                let req: TsInsertTabletsReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_tablets(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertRecord" => {
                let req: TsInsertRecordReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_record(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertRecords" => {
                let req: TsInsertRecordsReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_records(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertRecordsOfOneDevice" => {
                let req: TsInsertRecordsOfOneDeviceReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_records_of_one_device(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertStringRecord" => {
                let req: TsInsertStringRecordReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_string_record(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertStringRecords" => {
                let req: TsInsertStringRecordsReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_string_records(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            "insertStringRecordsOfOneDevice" => {
                let req: TsInsertStringRecordsOfOneDeviceReq = read_single_struct_arg(iprot)?;
                iprot.read_message_end()?;
                let resp = self.handle_insert_string_records_of_one_device(req);
                write_struct_reply(oprot, &method, seq_id, &resp)?;
            }
            other => {
                warn!("unimplemented RPC method: {other}");
                skip_args_struct(iprot)?;
                iprot.read_message_end()?;
                write_application_exception(
                    oprot,
                    &method,
                    seq_id,
                    &format!("Unknown or unimplemented method: {other}"),
                )?;
            }
        }
        Ok(())
    }

    fn handle_open_session(&self, req: TsOpenSessionReq) -> TsOpenSessionResp {
        if req.client_protocol != TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3 {
            return TsOpenSessionResp {
                status: err_status(
                    TSStatusCode::IncompatibleVersion,
                    format!(
                        "Unsupported protocol version {:?}, expected IOTDB_SERVICE_PROTOCOL_V3",
                        req.client_protocol
                    ),
                ),
                server_protocol_version: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
                session_id: None,
                configuration: None,
            };
        }

        let mut dialect = SqlDialect::Tree;
        let mut database: Option<String> = None;
        if let Some(ref cfg) = req.configuration {
            for (k, v) in cfg {
                if k.as_str() == "sql_dialect" {
                    dialect = SqlDialect::parse(v.as_str());
                } else if k.as_str() == "db" {
                    database = Some(v.to_string());
                }
            }
        }

        match self
            .auth
            .authenticate(req.username.as_str(), req.password.as_deref().unwrap_or(""))
        {
            Ok(()) => {
                self.audit.record(
                    req.username.as_str(),
                    "LOGIN",
                    dialect.as_str(),
                    TSStatusCode::SuccessStatus,
                );
                let session_id = self.sessions.create_authenticated_session(
                    req.username.as_str(),
                    req.zone_id.as_str(),
                    dialect,
                    database,
                );
                let mut cfg = AHashMap::default();
                cfg.insert("version".into(), IOTDB_VERSION.into());
                cfg.insert("timestamp_precision".into(), "ms".into());
                cfg.insert("sql_dialect".into(), dialect.as_str().into());
                TsOpenSessionResp {
                    status: ok_status(),
                    server_protocol_version: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
                    session_id: Some(session_id),
                    configuration: Some(cfg),
                }
            }
            Err(e) => {
                self.audit.record(
                    req.username.as_str(),
                    "LOGIN_FAILED",
                    dialect.as_str(),
                    e.status_code(),
                );
                TsOpenSessionResp {
                    status: err_status(e.status_code(), e.to_string()),
                    server_protocol_version: TsProtocolVersion::IOTDB_SERVICE_PROTOCOL_V3,
                    session_id: None,
                    configuration: None,
                }
            }
        }
    }

    fn handle_close_session(&self, req: TsCloseSessionReq) -> TsStatus {
        match self.sessions.close_session(req.session_id) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    /// Public entry point for Thrift `openSession` (RBAC authentication + audit logging).
    pub fn open_session_req(&self, req: TsOpenSessionReq) -> TsOpenSessionResp {
        self.handle_open_session(req)
    }

    /// Public entry point for executing a Thrift `TsExecuteStatementReq` (with pagination,
    /// `SHOW QUERIES` / `KILL QUERY`, RBAC, audit logging, and slow-query tracking).
    pub fn execute_statement_req(&self, req: TsExecuteStatementReq) -> TsExecuteStatementResp {
        self.handle_execute_statement(req)
    }

    /// Public entry point for fetching the next paginated `TsBlock` batch (`fetchResultsV2`).
    pub fn fetch_results_req(&self, req: TsFetchResultsReq) -> TsFetchResultsResp {
        self.handle_fetch_results(req)
    }

    /// Public entry point for JDBC `Statement.executeBatch()` (`executeBatchStatement`).
    pub fn execute_batch_statement_req(&self, req: TsExecuteBatchStatementReq) -> TsStatus {
        self.handle_execute_batch_statement(req)
    }

    /// Public entry point for JDBC `DatabaseMetaData` probes (`fetchMetadata`).
    pub fn fetch_metadata_req(&self, req: TsFetchMetadataReq) -> TsFetchMetadataResp {
        self.handle_fetch_metadata(req)
    }

    fn handle_execute_batch_statement(&self, req: TsExecuteBatchStatementReq) -> TsStatus {
        let mut sub_statuses = Vec::with_capacity(req.statements.len());
        let mut all_ok = true;
        for stmt in req.statements {
            let r = self.handle_execute_statement(TsExecuteStatementReq {
                session_id: req.session_id,
                statement: stmt,
                statement_id: 0,
                fetch_size: None,
                timeout: None,
                enable_redirect_query: None,
                jdbc_query: None,
            });
            if r.status.code != TSStatusCode::SuccessStatus.code() {
                all_ok = false;
            }
            sub_statuses.push(r.status);
        }
        if all_ok {
            TsStatus {
                code: TSStatusCode::SuccessStatus.code(),
                sub_status: Some(sub_statuses),
                ..Default::default()
            }
        } else {
            TsStatus {
                code: TSStatusCode::MultipleError.code(),
                message: Some("One or more batch statements failed".into()),
                sub_status: Some(sub_statuses),
                ..Default::default()
            }
        }
    }

    fn handle_fetch_metadata(&self, req: TsFetchMetadataReq) -> TsFetchMetadataResp {
        let kind = req.r#type.to_ascii_uppercase();
        let path_str = req
            .column_path
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("root.**");
        match kind.as_str() {
            "COLUMNS" | "ALL_COLUMNS" => {
                let pat = iotdb_common::PartialPath::parse(path_str)
                    .unwrap_or_else(|_| iotdb_common::PartialPath::parse("root.**").unwrap());
                let cols: Vec<_> = self
                    .tree_schema
                    .show_timeseries(&pat, false, None)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|s| s.full_path.into())
                    .collect();
                TsFetchMetadataResp {
                    status: ok_status(),
                    metadata_in_json: None,
                    columns_list: Some(cols),
                    data_type: None,
                }
            }
            "SHOW_STORAGE_GROUPS" | "SHOW_DATABASES" => {
                let pat = iotdb_common::PartialPath::parse("root.**").unwrap();
                let dbs: Vec<_> = self
                    .tree_schema
                    .list_databases(&pat)
                    .into_iter()
                    .map(|d| d.into())
                    .collect();
                TsFetchMetadataResp {
                    status: ok_status(),
                    metadata_in_json: None,
                    columns_list: Some(dbs),
                    data_type: None,
                }
            }
            "DATA_TYPE" => {
                let pat = iotdb_common::PartialPath::parse(path_str)
                    .unwrap_or_else(|_| iotdb_common::PartialPath::parse("root.**").unwrap());
                let dt = self
                    .tree_schema
                    .show_timeseries(&pat, false, None)
                    .unwrap_or_default()
                    .into_iter()
                    .next()
                    .map(|s| s.data_type.as_java_name().to_string().into());
                TsFetchMetadataResp {
                    status: ok_status(),
                    metadata_in_json: None,
                    columns_list: None,
                    data_type: dt,
                }
            }
            _ => {
                let pat = iotdb_common::PartialPath::parse("root.**").unwrap();
                let dbs = self.tree_schema.list_databases(&pat);
                let json = serde_json::json!({ "databases": dbs }).to_string();
                TsFetchMetadataResp {
                    status: ok_status(),
                    metadata_in_json: Some(json.into()),
                    columns_list: None,
                    data_type: None,
                }
            }
        }
    }

    fn handle_fetch_results(&self, req: TsFetchResultsReq) -> TsFetchResultsResp {
        self.query_manager.fetch_next(req.query_id)
    }

    fn handle_execute_statement(&self, req: TsExecuteStatementReq) -> TsExecuteStatementResp {
        let started = std::time::Instant::now();
        let session = self.sessions.get_session(req.session_id);
        let username = session
            .as_ref()
            .map(|s| s.username.clone())
            .unwrap_or_else(|| "anonymous".to_string());
        let upper = req
            .statement
            .trim()
            .trim_end_matches(';')
            .to_ascii_uppercase();

        if upper == "SHOW QUERIES" {
            return self.handle_show_queries();
        }
        if let Some(rest) = upper.strip_prefix("KILL QUERY ") {
            return self.handle_kill_query(&username, rest.trim(), &req.statement);
        }
        if let Some(rt) = self.cluster.read().as_ref().cloned() {
            if let Some(ov) = rt.cached_overview() {
                if let Some(cluster_resp) = ClusterRuntime::format_cluster_show(&upper, &ov) {
                    return TsExecuteStatementResp {
                        status: TsStatus {
                            code: cluster_resp.code,
                            message: Some(cluster_resp.message.into()),
                            ..Default::default()
                        },
                        query_id: Some(1),
                        columns: Some(cluster_resp.columns.into_iter().map(Into::into).collect()),
                        data_type_list: Some(
                            cluster_resp
                                .data_types
                                .into_iter()
                                .map(Into::into)
                                .collect(),
                        ),
                        ignore_time_stamp: Some(cluster_resp.ignore_time_stamp),
                        query_result: Some(
                            cluster_resp
                                .tsblock_frames
                                .into_iter()
                                .map(Bytes::from)
                                .collect(),
                        ),
                        more_data: Some(false),
                        ..Default::default()
                    };
                }
            }
        }

        let mut resp = if let Some(ref sess) = session {
            if sess.sql_dialect == SqlDialect::Tree {
                let r = execute_tree_statement(
                    &req.statement,
                    sess,
                    &self.auth,
                    &self.tree_schema,
                    &self.storage,
                    &self.tree_write_config,
                    &self.tree_last_cache,
                );
                if upper.starts_with("SET SYSTEM")
                    || upper.starts_with("FLUSH")
                    || upper.starts_with("CREATE USER")
                    || upper.starts_with("DROP USER")
                    || upper.starts_with("GRANT ")
                {
                    let code = TSStatusCode::from_code(r.status.code)
                        .unwrap_or(TSStatusCode::InternalServerError);
                    self.audit
                        .record(&sess.username, "ADMIN_SQL", &req.statement, code);
                }
                r
            } else {
                execute_statement(
                    &req.statement,
                    req.session_id,
                    req.statement_id,
                    &self.sessions,
                    &self.catalog,
                    &self.storage,
                )
            }
        } else {
            execute_statement(
                &req.statement,
                req.session_id,
                req.statement_id,
                &self.sessions,
                &self.catalog,
                &self.storage,
            )
        };

        let elapsed = started.elapsed();
        if resp.query_result.is_some() || resp.columns.is_some() {
            self.query_latency.observe(elapsed);
        } else {
            self.write_latency.observe(elapsed);
        }
        self.query_manager
            .observe_latency(&username, &req.statement, elapsed);
        if let Err(e) = self
            .query_manager
            .check_timeout(&username, &req.statement, elapsed)
        {
            return TsExecuteStatementResp {
                status: TsStatus {
                    code: TSStatusCode::QueryTimeout.code(),
                    message: Some(e.to_string().into()),
                    ..Default::default()
                },
                ..Default::default()
            };
        }
        if resp.status.code == TSStatusCode::SuccessStatus.code() {
            if let Err(e) = self
                .query_manager
                .check_response_memory(&self.memory, &resp)
            {
                return TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::QueryExecutionMemoryNotEnough.code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                };
            }
            self.query_manager.paginate_response(
                req.session_id,
                &username,
                &req.statement,
                req.fetch_size,
                &mut resp,
            );
        }
        resp
    }

    fn handle_show_queries(&self) -> TsExecuteStatementResp {
        use tsfile::enums::TSDataType;
        use tsfile::reader::TsValue;
        use tsfile::utils::Binary;

        let active = self.query_manager.list_active_queries();
        let row_cnt = active.len();
        let times = vec![0i64; row_cnt];
        let qids = active
            .iter()
            .map(|q| Some(TsValue::Int64(q.query_id)))
            .collect();
        let elapsed = active
            .iter()
            .map(|q| Some(TsValue::Int64(q.elapsed_ms as i64)))
            .collect();
        let stmts = active
            .iter()
            .map(|q| Some(TsValue::Text(Binary::from_str_utf8(&q.sql))))
            .collect();
        let pages = active
            .iter()
            .map(|q| Some(TsValue::Int64(q.remaining_pages as i64)))
            .collect();
        let blk = TsBlock::new(
            times,
            vec![
                TsColumn::new(TSDataType::Int64, qids),
                TsColumn::new(TSDataType::Int64, elapsed),
                TsColumn::new(TSDataType::Text, stmts),
                TsColumn::new(TSDataType::Int64, pages),
            ],
        )
        .and_then(|b| b.serialize_to_bytes())
        .unwrap_or_default();

        TsExecuteStatementResp {
            status: ok_status(),
            columns: Some(vec![
                "QueryId".into(),
                "ElapsedMs".into(),
                "Statement".into(),
                "RemainingPages".into(),
            ]),
            data_type_list: Some(vec![
                "INT64".into(),
                "INT64".into(),
                "TEXT".into(),
                "INT64".into(),
            ]),
            ignore_time_stamp: Some(true),
            query_result: Some(vec![Bytes::from(blk)]),
            more_data: Some(false),
            ..Default::default()
        }
    }

    fn handle_kill_query(
        &self,
        username: &str,
        id_str: &str,
        raw_sql: &str,
    ) -> TsExecuteStatementResp {
        if let Err(e) = self
            .auth
            .check_system_privilege(username, SystemPrivilege::Maintain)
        {
            self.audit
                .record(username, "ADMIN_SQL", raw_sql, e.status_code());
            return TsExecuteStatementResp {
                status: err_status(e.status_code(), e.to_string()),
                ..Default::default()
            };
        }
        let qid = match id_str.parse::<i64>() {
            Ok(v) => v,
            Err(_) => {
                return TsExecuteStatementResp {
                    status: err_status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid query id: {id_str}"),
                    ),
                    ..Default::default()
                };
            }
        };
        match self.query_manager.kill_query(qid) {
            Ok(()) => {
                self.audit
                    .record(username, "ADMIN_SQL", raw_sql, TSStatusCode::SuccessStatus);
                TsExecuteStatementResp {
                    status: ok_status(),
                    ..Default::default()
                }
            }
            Err(e) => {
                self.audit
                    .record(username, "ADMIN_SQL", raw_sql, e.status_code());
                TsExecuteStatementResp {
                    status: err_status(e.status_code(), e.to_string()),
                    ..Default::default()
                }
            }
        }
    }

    fn handle_insert_tablet(&self, req: TsInsertTabletReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let is_tree = req.write_to_table != Some(true)
            && (session.sql_dialect == SqlDialect::Tree || req.prefix_path.starts_with("root."));
        let res = if is_tree {
            execute_tree_insert_tablet(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        } else {
            handle_insert_tablet_rpc(&req, &session, &self.catalog, &self.storage)
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_tablets(&self, req: TsInsertTabletsReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        let res = execute_tree_insert_tablets(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        );
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_record(&self, req: TsInsertRecordReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        let res = execute_tree_insert_record(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        );
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_records(&self, req: TsInsertRecordsReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        let res = execute_tree_insert_records(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        );
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_records_of_one_device(&self, req: TsInsertRecordsOfOneDeviceReq) -> TsStatus {
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        match execute_tree_insert_records_of_one_device(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        ) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_string_record(&self, req: TsInsertStringRecordReq) -> TsStatus {
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        match execute_tree_insert_string_record(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        ) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_string_records(&self, req: TsInsertStringRecordsReq) -> TsStatus {
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        match execute_tree_insert_string_records(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        ) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_insert_string_records_of_one_device(
        &self,
        req: TsInsertStringRecordsOfOneDeviceReq,
    ) -> TsStatus {
        if self.sessions.get_session(req.session_id).is_none() {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        }
        match execute_tree_insert_string_records_of_one_device(
            &req,
            &self.tree_schema,
            &self.storage,
            &self.tree_write_config,
        ) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_get_properties(&self) -> ServerProperties {
        ServerProperties {
            version: IOTDB_VERSION.into(),
            supported_time_aggregation_operations: vec![
                "count".into(),
                "sum".into(),
                "avg".into(),
                "min_value".into(),
                "max_value".into(),
                "first_value".into(),
                "last_value".into(),
            ],
            timestamp_precision: "ms".into(),
            max_concurrent_client_num: Some(65535),
            is_read_only: Some(false),
            build_info: Some(format!("iotdb-rust-{IOTDB_VERSION}").into()),
            thrift_max_frame_size: Some(MAX_FRAME_SIZE as i32),
            ..Default::default()
        }
    }
}

fn detect_wire_protocol(frame: &[u8]) -> WireProtocol {
    if frame.first() == Some(&0x82) {
        WireProtocol::Compact
    } else {
        WireProtocol::Binary
    }
}

fn ok_status() -> TsStatus {
    TsStatus {
        code: TSStatusCode::SuccessStatus.code(),
        message: Some("Login successfully".into()),
        ..Default::default()
    }
}

fn err_status(code: TSStatusCode, msg: String) -> TsStatus {
    TsStatus {
        code: code.code(),
        message: Some(msg.into()),
        ..Default::default()
    }
}

async fn read_single_struct_arg_async<I: TAsyncInputProtocol, T: Message + Default>(
    iprot: &mut I,
) -> anyhow::Result<T> {
    iprot.read_struct_begin().await?;
    let mut val = T::default();
    loop {
        let field = iprot.read_field_begin().await?;
        if field.field_type == TType::Stop {
            break;
        }
        if field.id == Some(1) && field.field_type == TType::Struct {
            val = T::decode_async(iprot).await?;
        } else {
            iprot.skip(field.field_type).await?;
        }
        iprot.read_field_end().await?;
    }
    iprot.read_struct_end().await?;
    Ok(val)
}

async fn read_single_i64_arg_async<I: TAsyncInputProtocol>(iprot: &mut I) -> anyhow::Result<i64> {
    iprot.read_struct_begin().await?;
    let mut val = 0i64;
    loop {
        let field = iprot.read_field_begin().await?;
        if field.field_type == TType::Stop {
            break;
        }
        if field.id == Some(1) && field.field_type == TType::I64 {
            val = iprot.read_i64().await?;
        } else {
            iprot.skip(field.field_type).await?;
        }
        iprot.read_field_end().await?;
    }
    iprot.read_struct_end().await?;
    Ok(val)
}

async fn skip_args_struct_async<I: TAsyncInputProtocol>(iprot: &mut I) -> anyhow::Result<()> {
    iprot.read_struct_begin().await?;
    loop {
        let field = iprot.read_field_begin().await?;
        if field.field_type == TType::Stop {
            break;
        }
        iprot.skip(field.field_type).await?;
        iprot.read_field_end().await?;
    }
    iprot.read_struct_end().await?;
    Ok(())
}

fn read_single_struct_arg<I: TInputProtocol, T: Message + Default>(
    iprot: &mut I,
) -> anyhow::Result<T> {
    iprot.read_struct_begin()?;
    let mut val = T::default();
    loop {
        let field = iprot.read_field_begin()?;
        if field.field_type == TType::Stop {
            break;
        }
        if field.id == Some(1) && field.field_type == TType::Struct {
            val = T::decode(iprot)?;
        } else {
            iprot.skip(field.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn read_single_i64_arg<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<i64> {
    iprot.read_struct_begin()?;
    let mut val = 0i64;
    loop {
        let field = iprot.read_field_begin()?;
        if field.field_type == TType::Stop {
            break;
        }
        if field.id == Some(1) && field.field_type == TType::I64 {
            val = iprot.read_i64()?;
        } else {
            iprot.skip(field.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn skip_args_struct<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<()> {
    iprot.read_struct_begin()?;
    loop {
        let field = iprot.read_field_begin()?;
        if field.field_type == TType::Stop {
            break;
        }
        iprot.skip(field.field_type)?;
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(())
}

fn write_struct_reply<O: TOutputProtocol, T: Message>(
    oprot: &mut O,
    method: &str,
    seq_id: i32,
    resp: &T,
) -> anyhow::Result<()> {
    oprot.write_message_begin(&TMessageIdentifier {
        name: method.to_string().into(),
        message_type: TMessageType::Reply,
        sequence_number: seq_id,
    })?;
    oprot.write_struct_begin(&TStructIdentifier { name: "result" })?;
    oprot.write_field_begin(TType::Struct, 0)?;
    resp.encode(oprot)?;
    oprot.write_field_end()?;
    oprot.write_field_stop()?;
    oprot.write_struct_end()?;
    oprot.write_message_end()?;
    Ok(())
}

fn write_i64_reply<O: TOutputProtocol>(
    oprot: &mut O,
    method: &str,
    seq_id: i32,
    val: i64,
) -> anyhow::Result<()> {
    oprot.write_message_begin(&TMessageIdentifier {
        name: method.to_string().into(),
        message_type: TMessageType::Reply,
        sequence_number: seq_id,
    })?;
    oprot.write_struct_begin(&TStructIdentifier { name: "result" })?;
    oprot.write_field_begin(TType::I64, 0)?;
    oprot.write_i64(val)?;
    oprot.write_field_end()?;
    oprot.write_field_stop()?;
    oprot.write_struct_end()?;
    oprot.write_message_end()?;
    Ok(())
}

fn write_application_exception<O: TOutputProtocol>(
    oprot: &mut O,
    method: &str,
    seq_id: i32,
    message: &str,
) -> anyhow::Result<()> {
    oprot.write_message_begin(&TMessageIdentifier {
        name: method.to_string().into(),
        message_type: TMessageType::Exception,
        sequence_number: seq_id,
    })?;
    oprot.write_struct_begin(&TStructIdentifier {
        name: "TApplicationException",
    })?;
    oprot.write_field_begin(TType::Binary, 1)?;
    oprot.write_string(message)?;
    oprot.write_field_end()?;
    oprot.write_field_begin(TType::I32, 2)?;
    oprot.write_i32(1)?; // UNKNOWN_METHOD
    oprot.write_field_end()?;
    oprot.write_field_stop()?;
    oprot.write_struct_end()?;
    oprot.write_message_end()?;
    let _ = TFieldIdentifier {
        name: None,
        field_type: TType::Stop,
        id: None,
    };
    Ok(())
}
