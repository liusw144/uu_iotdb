// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/ClientRPCServiceImpl.java#ClientRPCServiceImpl
// - iotdb-client/session/src/main/java/org/apache/iotdb/session/SessionConnection.java

use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::{PartialPath, TSStatusCode, IOTDB_VERSION};
use iotdb_query::TreeLastCache;
use iotdb_schema::{decode_client_serialized_template, MeasurementSpec, SchemaRegion};
use iotdb_thrift::client::{
    ServerProperties, TCreateTimeseriesUsingSchemaTemplateReq, TPipeSubscribeReq,
    TPipeSubscribeResp, TPipeTransferReq, TPipeTransferResp, TSyncTransportMetaInfo,
    TsAggregationQueryReq, TsAppendSchemaTemplateReq, TsBackupConfigurationResp,
    TsCloseOperationReq, TsCloseSessionReq, TsConnectionInfo, TsConnectionInfoResp,
    TsConnectionType, TsCreateAlignedTimeseriesReq, TsCreateMultiTimeseriesReq,
    TsCreateSchemaTemplateReq, TsCreateTimeseriesReq, TsDeallocatePreparedReq, TsDeleteDataReq,
    TsDropSchemaTemplateReq, TsExecuteBatchStatementReq, TsExecutePreparedReq,
    TsExecuteStatementReq, TsExecuteStatementResp, TsFastLastDataQueryForOneDeviceReq,
    TsFastLastDataQueryForOnePrefixPathReq, TsFetchMetadataReq, TsFetchMetadataResp,
    TsFetchResultsReq, TsFetchResultsResp, TsGetTimeZoneResp, TsInsertRecordReq,
    TsInsertRecordsOfOneDeviceReq, TsInsertRecordsReq, TsInsertStringRecordReq,
    TsInsertStringRecordsOfOneDeviceReq, TsInsertStringRecordsReq, TsInsertTabletReq,
    TsInsertTabletsReq, TsLastDataQueryReq, TsOpenSessionReq, TsOpenSessionResp, TsPrepareReq,
    TsPrepareResp, TsProtocolVersion, TsPruneSchemaTemplateReq, TsQueryTemplateReq,
    TsQueryTemplateResp, TsRawDataQueryReq, TsSetSchemaTemplateReq, TsSetTimeZoneReq,
    TsUnsetSchemaTemplateReq,
};
use iotdb_thrift::common::{TAggregationType, TsStatus};
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::{
    new_protocol_exception, Message, ProtocolExceptionKind, TFieldIdentifier, TInputProtocol,
    TLengthProtocol, TListIdentifier, TMapIdentifier, TMessageIdentifier, TMessageType,
    TOutputProtocol, TSetIdentifier, TStructIdentifier, TType, ThriftException,
};
use iotdb_thrift::pilota::{AHashMap, FastStr};
use parking_lot::RwLock;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tracing::{debug, info, warn};

use crate::ainode_ops::{
    try_execute_ainode_sql_async, try_execute_ainode_sql_sync,
    try_execute_standalone_show_cluster_with_ainode, try_execute_tree_inference_or_forecast_async,
    try_execute_tree_inference_or_forecast_sync, DataNodeForecastBackend, LocalAINodeRegistry,
};
use crate::auth::{Authorizer, SystemPrivilege, TablePrivilege, TreePrivilege};
use crate::catalog::{normalize_ident, Catalog};
use crate::cluster::{encode_thrift_msg, ClusterRuntime};
use crate::cq::{try_execute_cq_sql, ContinuousQueryRuntime};
use crate::executor::{execute_statement_with_options, DEFAULT_MAX_SCAN_ROWS};
use crate::guard::{
    reload_runtime_configuration_with_override, AuditLogger, DiskWatermarkMonitor, MemoryManager,
};
use crate::metrics::LatencyHistogram;
use crate::pipe_runtime::{
    handle_pipe_transfer, handle_send_file, handle_send_pipe_data, try_execute_pipe_sql,
    PipeRuntime,
};
use crate::prepared::{bind_prepared_sql, decode_prepared_parameters, prepare_sql_template};
use crate::query_manager::QueryManager;
use crate::session::{ClientSession, SessionManager, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::subscription_runtime::{
    handle_pipe_subscribe, try_execute_subscription_sql, SubscriptionRuntime,
};
use crate::tree_executor::execute_tree_statement;
use crate::tree_write::{
    execute_tree_create_aligned_timeseries, execute_tree_create_multi_timeseries,
    execute_tree_create_timeseries, execute_tree_delete_data, execute_tree_insert_record,
    execute_tree_insert_records, execute_tree_insert_records_of_one_device,
    execute_tree_insert_string_record, execute_tree_insert_string_records,
    execute_tree_insert_string_records_of_one_device, execute_tree_insert_tablet,
    execute_tree_insert_tablets, TreeWriteConfig,
};
use crate::trigger_udf_runtime::{try_execute_trigger_udf_sql, UdfRuntime};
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
    pub mqtt_errors_total: Arc<AtomicU64>,
    pub write_latency: Arc<LatencyHistogram>,
    pub query_latency: Arc<LatencyHistogram>,
    pub ainode_inference_total: Arc<AtomicU64>,
    pub ainode_inference_latency: Arc<LatencyHistogram>,
    pub ainode_endpoint: RwLock<Option<String>>,
    pub config_path: RwLock<Option<std::path::PathBuf>>,
    pub local_ainode: Arc<LocalAINodeRegistry>,
    pub pipe_runtime: Arc<PipeRuntime>,
    pub subscription_runtime: Arc<SubscriptionRuntime>,
    pub udf_runtime: Arc<UdfRuntime>,
    pub cq_runtime: Arc<ContinuousQueryRuntime>,
    pub active_connections: Arc<AtomicU64>,
    pub cluster: RwLock<Option<Arc<ClusterRuntime>>>,
    conn_semaphore: Arc<tokio::sync::Semaphore>,
    max_connections: usize,
    idle_timeout: Duration,
}

impl Default for ClientRpcServer {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Debug, Default)]
struct RpcConnState {
    bound_sessions: std::collections::HashSet<i64>,
    pipe_authed_user: Option<String>,
    sub_authed_user: Option<String>,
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
        let pipe_runtime = Arc::new(PipeRuntime::open_with_hub(
            root,
            Arc::clone(&storage.pipe_hub),
        )?);
        let subscription_runtime = Arc::new(SubscriptionRuntime::open_with_hub(
            root,
            Arc::clone(&storage.pipe_hub),
        )?);
        let udf_runtime = Arc::new(UdfRuntime::open(root)?);
        let cq_runtime = Arc::new(ContinuousQueryRuntime::open(root)?);
        let tree_schema = Arc::new(SchemaRegion::open(
            root.join("system").join("schema").join("tree"),
        )?);
        let storage = Arc::new(storage);
        let tree_last_cache = Arc::new(TreeLastCache::new());
        cq_runtime.start_all_schedulers(
            Arc::clone(&tree_schema),
            Arc::clone(&storage),
            Arc::clone(&tree_last_cache),
        );
        let auth = Arc::new(Authorizer::open(root.join("system").join("users"))?);
        let sessions = Arc::new(SessionManager::with_authorizer(Arc::clone(&auth)));
        let query_manager = Arc::new(QueryManager::default());
        {
            let sess_hook = Arc::clone(&sessions);
            let qm_hook = Arc::clone(&query_manager);
            auth.set_user_revocation_hook(Some(Arc::new(
                move |username: &str, preserve_sid: Option<i64>| {
                    let revoked = sess_hook.revoke_user_sessions_except(username, preserve_sid);
                    for sid in revoked {
                        qm_hook.close_session_queries(sid);
                    }
                    if preserve_sid.is_none() {
                        qm_hook.close_user_queries(username);
                    }
                },
            )));
        }
        let audit = AuditLogger::open(root.join("system").join("audit.log"))?;
        let disk_monitor = DiskWatermarkMonitor::new(root, disk_min_free_bytes);
        let max_conns = max_connections.max(1);
        Ok(Self {
            sessions,
            catalog: Arc::new(catalog),
            storage,
            tree_schema,
            tree_write_config: TreeWriteConfig::default(),
            tree_last_cache,
            auth,
            memory: Arc::new(MemoryManager::new(max_memory_bytes)),
            audit: Arc::new(audit),
            disk_monitor: Arc::new(disk_monitor),
            query_manager,
            rpc_requests_total: Arc::new(AtomicU64::new(0)),
            rest_requests_total: Arc::new(AtomicU64::new(0)),
            mqtt_messages_total: Arc::new(AtomicU64::new(0)),
            mqtt_errors_total: Arc::new(AtomicU64::new(0)),
            write_latency: Arc::new(LatencyHistogram::new()),
            query_latency: Arc::new(LatencyHistogram::new()),
            ainode_inference_total: Arc::new(AtomicU64::new(0)),
            ainode_inference_latency: Arc::new(LatencyHistogram::new()),
            ainode_endpoint: RwLock::new(None),
            config_path: RwLock::new(None),
            local_ainode: Arc::new(LocalAINodeRegistry::open(root)),
            pipe_runtime,
            subscription_runtime,
            udf_runtime,
            cq_runtime,
            active_connections: Arc::new(AtomicU64::new(0)),
            cluster: RwLock::new(None),
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_conns)),
            max_connections: max_conns,
            idle_timeout,
        })
    }

    pub fn max_connections(&self) -> usize {
        self.max_connections
    }

    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }

    /// Configures an explicit standalone `--ainode-endpoint <host:port>` for direct AINode RPCs.
    pub fn set_ainode_endpoint(&self, endpoint: Option<String>) {
        *self.ainode_endpoint.write() = endpoint;
    }

    /// Configures an explicit `--config <path>` file checked first by `LOAD CONFIGURATION`.
    pub fn set_config_path(&self, path: Option<std::path::PathBuf>) {
        *self.config_path.write() = path;
    }

    /// Builds a [`iotdb_query::ForecastBackend`] bound to this DataNode's active AINode endpoint
    /// (or pure-Rust statistical fallback) and Prometheus inference metrics.
    pub fn forecast_backend(&self) -> Arc<dyn iotdb_query::ForecastBackend> {
        Arc::new(DataNodeForecastBackend::from_server(self))
    }

    /// Resolves the active AINode endpoint (explicit `--ainode-endpoint` if set, otherwise the
    /// first `Running` AINode registered on ConfigNode).
    pub fn effective_ainode_endpoint(&self) -> Option<String> {
        if let Some(ep) = self.ainode_endpoint.read().clone() {
            return Some(ep);
        }
        if let Some(rt) = self.cluster.read().as_ref() {
            if let Some(ov) = rt.cached_overview() {
                if let Some(ai) = ov
                    .ai_nodes
                    .iter()
                    .find(|a| a.status == iotdb_confignode::NodeStatus::Running)
                {
                    return Some(iotdb_common::format_host_port(
                        &ai.location.internal_ip,
                        ai.location.internal_port,
                    ));
                }
            }
        }
        None
    }

    /// Returns the number of running AINodes visible to this DataNode (cluster or standalone).
    pub fn running_ainodes_count(&self) -> usize {
        if let Some(rt) = self.cluster.read().as_ref() {
            if let Some(ov) = rt.cached_overview() {
                return ov
                    .ai_nodes
                    .iter()
                    .filter(|a| a.status == iotdb_confignode::NodeStatus::Running)
                    .count();
            }
        }
        usize::from(self.ainode_endpoint.read().is_some())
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
        PipeRuntime::resume_running_pipes(&self);
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        self.cq_runtime.shutdown_all();
                        self.pipe_runtime.shutdown_all();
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

    fn cleanup_conn_sessions(&self, conn_state: &mut RpcConnState) {
        for sid in conn_state.bound_sessions.drain() {
            let _ = self.sessions.close_session(sid);
            self.query_manager.close_session_queries(sid);
        }
    }

    #[allow(clippy::result_large_err)]
    fn verify_bound_session(
        &self,
        conn_state: &RpcConnState,
        session_id: i64,
    ) -> std::result::Result<crate::session::ClientSession, TsStatus> {
        if !conn_state.bound_sessions.contains(&session_id) {
            return Err(err_status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not bound to this connection"),
            ));
        }
        self.sessions.get_session(session_id).ok_or_else(|| {
            err_status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in or has been revoked"),
            )
        })
    }

    fn active_conn_session(
        &self,
        conn_state: &RpcConnState,
    ) -> Option<crate::session::ClientSession> {
        for &sid in &conn_state.bound_sessions {
            if let Some(sess) = self.sessions.get_session(sid) {
                return Some(sess);
            }
        }
        None
    }

    fn is_admin_user(&self, username: &str, priv_type: SystemPrivilege) -> bool {
        username == crate::auth::SUPER_USER
            || self
                .auth
                .check_system_privilege(username, priv_type)
                .is_ok()
    }

    async fn handle_connection<S: AsyncRead + AsyncWrite + Unpin>(
        self: &Arc<Self>,
        stream: S,
        peer: SocketAddr,
    ) -> anyhow::Result<()> {
        let mut conn_state = RpcConnState::default();
        let res = self
            .handle_connection_loop(stream, peer, &mut conn_state)
            .await;
        self.cleanup_conn_sessions(&mut conn_state);
        res
    }

    async fn handle_connection_loop<S: AsyncRead + AsyncWrite + Unpin>(
        self: &Arc<Self>,
        mut stream: S,
        peer: SocketAddr,
        conn_state: &mut RpcConnState,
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
                WireProtocol::Binary => {
                    self.dispatch_binary(Bytes::from(frame), conn_state).await?
                }
                WireProtocol::Compact => {
                    self.dispatch_compact(Bytes::from(frame), conn_state)
                        .await?
                }
            };

            let mut framed_out = BytesMut::with_capacity(4 + reply_payload.len());
            framed_out.put_u32(reply_payload.len() as u32);
            framed_out.put_slice(&reply_payload);
            stream.write_all(&framed_out).await?;
            stream.flush().await?;
        }
    }

    async fn dispatch_binary(
        self: &Arc<Self>,
        mut payload: Bytes,
        conn_state: &mut RpcConnState,
    ) -> anyhow::Result<Bytes> {
        let (method, seq_id, call) = {
            let mut iprot = TBinaryProtocol::new(&mut payload, true);
            decode_rpc_call_sync(&mut iprot)?
        };
        debug!("RPC call: {method} (seq={seq_id})");
        let reply = self.execute_decoded_rpc(call, conn_state).await;
        let mut out_buf = BytesMut::with_capacity(256);
        let mut oprot = TBinaryProtocol::new(&mut out_buf, true);
        encode_rpc_reply(&mut oprot, &method, seq_id, &reply)?;
        Ok(out_buf.freeze())
    }

    async fn dispatch_compact(
        self: &Arc<Self>,
        mut payload: Bytes,
        conn_state: &mut RpcConnState,
    ) -> anyhow::Result<Bytes> {
        let (method, seq_id, call) = {
            let mut iprot = CompactInputProtocol::new(&mut payload);
            decode_rpc_call_sync(&mut iprot)?
        };
        debug!("RPC call (compact): {method} (seq={seq_id})");
        let reply = self.execute_decoded_rpc(call, conn_state).await;
        let mut out_buf = BytesMut::with_capacity(256);
        let mut oprot = TCompactOutputProtocol::new(&mut out_buf, true);
        encode_rpc_reply(&mut oprot, &method, seq_id, &reply)?;
        Ok(out_buf.freeze())
    }

    async fn execute_decoded_rpc(
        self: &Arc<Self>,
        call: DecodedRpcCall,
        conn_state: &mut RpcConnState,
    ) -> RpcReply {
        match call {
            DecodedRpcCall::OpenSession(req) => {
                let resp = self.handle_open_session_async(req).await;
                if resp.status.code == TSStatusCode::SuccessStatus.code() {
                    if let Some(sid) = resp.session_id {
                        conn_state.bound_sessions.insert(sid);
                    }
                }
                RpcReply::OpenSession(resp)
            }
            DecodedRpcCall::CloseSession(req) => {
                if !conn_state.bound_sessions.remove(&req.session_id) {
                    return RpcReply::Status(err_status(
                        TSStatusCode::NotLogin,
                        format!("session {} is not bound to this connection", req.session_id),
                    ));
                }
                self.query_manager.close_session_queries(req.session_id);
                RpcReply::Status(self.handle_close_session(req))
            }
            DecodedRpcCall::RequestStatementId(session_id) => {
                if self.verify_bound_session(conn_state, session_id).is_err() {
                    return RpcReply::I64(-1);
                }
                let stmt_id = self.sessions.request_statement_id(session_id).unwrap_or(-1);
                RpcReply::I64(stmt_id)
            }
            DecodedRpcCall::GetTimeZone(session_id) => {
                if let Err(st) = self.verify_bound_session(conn_state, session_id) {
                    return RpcReply::GetTimeZone(TsGetTimeZoneResp {
                        status: st,
                        time_zone: "UTC".into(),
                    });
                }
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
                RpcReply::GetTimeZone(resp)
            }
            DecodedRpcCall::SetTimeZone(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                let resp = match self
                    .sessions
                    .set_time_zone(req.session_id, req.time_zone.to_string())
                {
                    Ok(()) => ok_status(),
                    Err(e) => err_status(e.status_code(), e.to_string()),
                };
                RpcReply::Status(resp)
            }
            DecodedRpcCall::GetProperties => {
                RpcReply::ServerProperties(self.handle_get_properties())
            }
            DecodedRpcCall::EmptyOk => RpcReply::Status(ok_status()),
            DecodedRpcCall::CloseOperation(req) => {
                let sess = match self.verify_bound_session(conn_state, req.session_id) {
                    Ok(s) => s,
                    Err(st) => return RpcReply::Status(st),
                };
                if let Some(stmt_id) = req.statement_id {
                    self.sessions.remove_statement_id(req.session_id, stmt_id);
                }
                if let Some(qid) = req.query_id {
                    let is_admin = self.is_admin_user(&sess.username, SystemPrivilege::Maintain);
                    if let Err(e) =
                        self.query_manager
                            .close_query_for_session(req.session_id, is_admin, qid)
                    {
                        return RpcReply::Status(err_status(e.status_code(), e.to_string()));
                    }
                }
                RpcReply::Status(ok_status())
            }
            DecodedRpcCall::FetchResults(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::FetchResults(TsFetchResultsResp {
                        status: st,
                        has_result_set: false,
                        is_align: true,
                        query_data_set: None,
                        non_align_query_data_set: None,
                        query_result: None,
                        more_data: Some(false),
                    });
                }
                RpcReply::FetchResults(self.handle_fetch_results(req))
            }
            DecodedRpcCall::ExecuteBatchStatement(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_execute_batch_statement_async(req).await)
            }
            DecodedRpcCall::FetchMetadata(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::FetchMetadata(TsFetchMetadataResp {
                        status: st,
                        metadata_in_json: None,
                        columns_list: None,
                        data_type: None,
                    });
                }
                RpcReply::FetchMetadata(self.handle_fetch_metadata(req))
            }
            DecodedRpcCall::ExecuteStatement(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(self.handle_execute_statement_async(req).await))
            }
            DecodedRpcCall::InsertTablet(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_tablet_async(req).await)
            }
            DecodedRpcCall::InsertTablets(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_tablets_async(req).await)
            }
            DecodedRpcCall::InsertRecord(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_record_async(req).await)
            }
            DecodedRpcCall::InsertRecords(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_records_async(req).await)
            }
            DecodedRpcCall::InsertRecordsOfOneDevice(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_records_of_one_device_async(req).await)
            }
            DecodedRpcCall::InsertStringRecord(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_string_record_async(req).await)
            }
            DecodedRpcCall::InsertStringRecords(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_insert_string_records_async(req).await)
            }
            DecodedRpcCall::InsertStringRecordsOfOneDevice(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(
                    self.handle_insert_string_records_of_one_device_async(req)
                        .await,
                )
            }
            DecodedRpcCall::SetStorageGroup {
                session_id,
                storage_group,
            } => {
                if let Err(st) = self.verify_bound_session(conn_state, session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(
                    self.handle_set_storage_group_async(session_id, storage_group)
                        .await,
                )
            }
            DecodedRpcCall::DeleteStorageGroups {
                session_id,
                storage_groups,
            } => {
                if let Err(st) = self.verify_bound_session(conn_state, session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(
                    self.handle_delete_storage_groups_async(session_id, storage_groups)
                        .await,
                )
            }
            DecodedRpcCall::CreateTimeseries(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_create_timeseries_async(req).await)
            }
            DecodedRpcCall::CreateAlignedTimeseries(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_create_aligned_timeseries_async(req).await)
            }
            DecodedRpcCall::CreateMultiTimeseries(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_create_multi_timeseries_async(req).await)
            }
            DecodedRpcCall::DeleteTimeseries { session_id, paths } => {
                if let Err(st) = self.verify_bound_session(conn_state, session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_delete_timeseries_async(session_id, paths).await)
            }
            DecodedRpcCall::DeleteData(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_delete_data_async(req).await)
            }
            DecodedRpcCall::ExecuteRawDataQuery(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(
                    self.handle_execute_raw_data_query_async(req).await,
                ))
            }
            DecodedRpcCall::ExecuteLastDataQuery(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(
                    self.handle_execute_last_data_query_async(req).await,
                ))
            }
            DecodedRpcCall::ExecuteFastLastDataQueryForOnePrefixPath(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(
                    self.handle_execute_fast_last_prefix_async(req).await,
                ))
            }
            DecodedRpcCall::ExecuteFastLastDataQueryForOneDevice(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(
                    self.handle_execute_fast_last_device_async(req).await,
                ))
            }
            DecodedRpcCall::ExecuteAggregationQuery(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(
                    self.handle_execute_aggregation_query_async(req).await,
                ))
            }
            DecodedRpcCall::FetchAllConnectionsInfo => {
                let Some(sess) = self.active_conn_session(conn_state) else {
                    self.audit.record(
                        "anonymous",
                        "FETCH_CONNECTIONS",
                        "fetchAllConnectionsInfo",
                        TSStatusCode::NotLogin,
                    );
                    return RpcReply::AppException(
                        "Not logged in: authentication required for fetchAllConnectionsInfo"
                            .to_string(),
                    );
                };
                RpcReply::ConnectionInfo(self.handle_fetch_all_connections_info(&sess))
            }
            DecodedRpcCall::GetBackupConfiguration => {
                let Some(sess) = self.active_conn_session(conn_state) else {
                    return RpcReply::BackupConfiguration(TsBackupConfigurationResp {
                        status: err_status(
                            TSStatusCode::NotLogin,
                            "authentication required for getBackupConfiguration".to_string(),
                        ),
                        enable_operation_sync: None,
                        secondary_address: None,
                        secondary_port: None,
                    });
                };
                if let Err(e) = self
                    .auth
                    .check_system_privilege(&sess.username, SystemPrivilege::Maintain)
                {
                    return RpcReply::BackupConfiguration(TsBackupConfigurationResp {
                        status: err_status(e.status_code(), e.to_string()),
                        enable_operation_sync: None,
                        secondary_address: None,
                        secondary_port: None,
                    });
                }
                RpcReply::BackupConfiguration(self.handle_get_backup_configuration())
            }
            DecodedRpcCall::PrepareStatement(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Prepare(TsPrepareResp {
                        status: st,
                        parameter_count: None,
                    });
                }
                RpcReply::Prepare(self.handle_prepare_statement(req))
            }
            DecodedRpcCall::ExecutePreparedStatement(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::ExecuteStatement(Box::new(TsExecuteStatementResp {
                        status: st,
                        ..Default::default()
                    }));
                }
                RpcReply::ExecuteStatement(Box::new(
                    self.handle_execute_prepared_statement_async(req).await,
                ))
            }
            DecodedRpcCall::DeallocatePreparedStatement(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_deallocate_prepared_statement(req))
            }
            DecodedRpcCall::CreateSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_create_schema_template_async(req).await)
            }
            DecodedRpcCall::AppendSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_append_schema_template_async(req).await)
            }
            DecodedRpcCall::PruneSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_prune_schema_template_async(req).await)
            }
            DecodedRpcCall::QuerySchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::QueryTemplate(TsQueryTemplateResp {
                        status: st,
                        query_type: req.query_type,
                        result: None,
                        count: None,
                        measurements: None,
                    });
                }
                RpcReply::QueryTemplate(self.handle_query_schema_template(req))
            }
            DecodedRpcCall::SetSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_set_schema_template_async(req).await)
            }
            DecodedRpcCall::UnsetSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_unset_schema_template_async(req).await)
            }
            DecodedRpcCall::DropSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(self.handle_drop_schema_template_async(req).await)
            }
            DecodedRpcCall::CreateTimeseriesUsingSchemaTemplate(req) => {
                if let Err(st) = self.verify_bound_session(conn_state, req.session_id) {
                    return RpcReply::Status(st);
                }
                RpcReply::Status(
                    self.handle_create_timeseries_using_schema_template_async(req)
                        .await,
                )
            }
            DecodedRpcCall::PipeTransfer(req) => RpcReply::PipeTransfer(handle_pipe_transfer(
                self,
                req,
                &mut conn_state.pipe_authed_user,
            )),
            DecodedRpcCall::SendPipeData(buff) => RpcReply::Status(handle_send_pipe_data(
                self,
                buff,
                &mut conn_state.pipe_authed_user,
            )),
            DecodedRpcCall::SendFile { meta, buff } => RpcReply::Status(handle_send_file(
                self,
                meta,
                buff,
                &mut conn_state.pipe_authed_user,
            )),
            DecodedRpcCall::PipeSubscribe(req) => RpcReply::PipeSubscribe(handle_pipe_subscribe(
                self,
                req,
                &mut conn_state.sub_authed_user,
            )),
            DecodedRpcCall::Unknown(name) => {
                warn!("unimplemented RPC method: {name}");
                RpcReply::AppException(format!("Unknown or unimplemented method: {name}"))
            }
        }
    }

    async fn handle_open_session_async(&self, req: TsOpenSessionReq) -> TsOpenSessionResp {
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
            .authenticate_async(
                req.username.to_string(),
                req.password.as_deref().unwrap_or("").to_string(),
            )
            .await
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

    async fn handle_execute_batch_statement_async(
        self: &Arc<Self>,
        req: TsExecuteBatchStatementReq,
    ) -> TsStatus {
        let mut sub_statuses = Vec::with_capacity(req.statements.len());
        let mut all_ok = true;
        for stmt in req.statements {
            let r = self
                .handle_execute_statement_async(TsExecuteStatementReq {
                    session_id: req.session_id,
                    statement: stmt,
                    statement_id: 0,
                    fetch_size: None,
                    timeout: None,
                    enable_redirect_query: None,
                    jdbc_query: None,
                })
                .await;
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

    #[allow(clippy::result_large_err)]
    fn check_tree_write_and_invalidate(
        &self,
        username: &str,
        device_str: &str,
    ) -> std::result::Result<(), TsStatus> {
        let dev_path = PartialPath::parse(device_str)
            .map_err(|e| err_status(e.status_code(), e.to_string()))?;
        self.auth
            .check_tree_privilege(username, &dev_path, TreePrivilege::WriteData)
            .map_err(|e| err_status(e.status_code(), e.to_string()))?;
        self.tree_last_cache.invalidate_prefix(device_str);
        Ok(())
    }

    fn handle_fetch_metadata(&self, req: TsFetchMetadataReq) -> TsFetchMetadataResp {
        let Some(sess) = self.sessions.get_session(req.session_id) else {
            return TsFetchMetadataResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {} is not logged in", req.session_id),
                ),
                metadata_in_json: None,
                columns_list: None,
                data_type: None,
            };
        };
        let username = sess.username.as_str();
        let kind = req.r#type.to_ascii_uppercase();
        let path_str = req
            .column_path
            .as_deref()
            .filter(|s| !s.is_empty())
            .unwrap_or("root.**");
        let is_super = username == crate::auth::SUPER_USER;
        match kind.as_str() {
            "COLUMNS" | "ALL_COLUMNS" => {
                let pat = iotdb_common::PartialPath::parse(path_str)
                    .unwrap_or_else(|_| iotdb_common::PartialPath::parse("root.**").unwrap());
                if !is_super
                    && req
                        .column_path
                        .as_deref()
                        .is_some_and(|p| !p.is_empty() && p != "root.**")
                    && self
                        .auth
                        .check_tree_privilege(username, &pat, TreePrivilege::ReadSchema)
                        .is_err()
                {
                    return TsFetchMetadataResp {
                        status: err_status(
                            TSStatusCode::NoPermission,
                            format!("No permissions for ReadSchema on {pat}"),
                        ),
                        metadata_in_json: None,
                        columns_list: None,
                        data_type: None,
                    };
                }
                let cols: Vec<_> = self
                    .tree_schema
                    .show_timeseries(&pat, false, None)
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|s| {
                        is_super
                            || iotdb_common::PartialPath::parse(&s.full_path).is_ok_and(|p| {
                                self.auth
                                    .check_tree_privilege(username, &p, TreePrivilege::ReadSchema)
                                    .is_ok()
                            })
                    })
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
                    .filter(|d| {
                        is_super
                            || iotdb_common::PartialPath::parse(&format!("{d}.**")).is_ok_and(|p| {
                                self.auth
                                    .check_tree_privilege(username, &p, TreePrivilege::ReadSchema)
                                    .is_ok()
                            })
                    })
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
                if !is_super
                    && self
                        .auth
                        .check_tree_privilege(username, &pat, TreePrivilege::ReadSchema)
                        .is_err()
                {
                    return TsFetchMetadataResp {
                        status: err_status(
                            TSStatusCode::NoPermission,
                            format!("No permissions for ReadSchema on {pat}"),
                        ),
                        metadata_in_json: None,
                        columns_list: None,
                        data_type: None,
                    };
                }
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
                let dbs: Vec<String> = self
                    .tree_schema
                    .list_databases(&pat)
                    .into_iter()
                    .filter(|d| {
                        is_super
                            || iotdb_common::PartialPath::parse(&format!("{d}.**")).is_ok_and(|p| {
                                self.auth
                                    .check_tree_privilege(username, &p, TreePrivilege::ReadSchema)
                                    .is_ok()
                            })
                    })
                    .collect();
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
        let Some(sess) = self.sessions.get_session(req.session_id) else {
            return TsFetchResultsResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {} is not logged in", req.session_id),
                ),
                has_result_set: false,
                is_align: true,
                query_data_set: None,
                non_align_query_data_set: None,
                query_result: None,
                more_data: Some(false),
            };
        };
        let is_admin = self.is_admin_user(&sess.username, SystemPrivilege::Maintain);
        self.query_manager
            .fetch_next_for_session(req.session_id, is_admin, req.query_id)
    }

    async fn handle_execute_statement_async(
        self: &Arc<Self>,
        req: TsExecuteStatementReq,
    ) -> TsExecuteStatementResp {
        let started = std::time::Instant::now();
        let Some(sess) = self.sessions.get_session(req.session_id) else {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {} is not logged in", req.session_id),
                ),
                ..Default::default()
            };
        };
        let session = Some(sess);
        let username = session
            .as_ref()
            .map(|s| s.username.clone())
            .unwrap_or_default();
        let upper = req
            .statement
            .trim()
            .trim_end_matches(';')
            .to_ascii_uppercase();

        if upper == "SHOW QUERIES" {
            return self.handle_show_queries(&username);
        }
        if let Some(rest) = upper.strip_prefix("KILL QUERY ") {
            return self.handle_kill_query(&username, rest.trim(), &req.statement);
        }
        if upper == "LOAD CONFIGURATION" || upper.starts_with("LOAD CONFIGURATION ") {
            return self.handle_load_configuration(&username, &req.statement);
        }

        let is_table_dialect = session
            .as_ref()
            .map(|s| s.sql_dialect == SqlDialect::Table)
            .unwrap_or(true);
        if let Some(mut ai_resp) =
            try_execute_ainode_sql_async(self, &req.statement, &username, is_table_dialect).await
        {
            return self
                .finalize_execute_statement_resp(
                    req.session_id,
                    &username,
                    &req.statement,
                    req.fetch_size,
                    started,
                    &mut ai_resp,
                )
                .unwrap_or(ai_resp);
        }
        if let Some(mut pipe_resp) = try_execute_pipe_sql(
            self,
            Some(self),
            &req.statement,
            &username,
            is_table_dialect,
        )
        .or_else(|| try_execute_subscription_sql(self, &req.statement, &username, is_table_dialect))
        .or_else(|| try_execute_trigger_udf_sql(self, &req.statement, &username, is_table_dialect))
        .or_else(|| try_execute_cq_sql(self, &req.statement, &username, is_table_dialect))
        {
            return self
                .finalize_execute_statement_resp(
                    req.session_id,
                    &username,
                    &req.statement,
                    req.fetch_size,
                    started,
                    &mut pipe_resp,
                )
                .unwrap_or(pipe_resp);
        }
        if let Some(mut sc_resp) = try_execute_standalone_show_cluster_with_ainode(
            self,
            &req.statement,
            &username,
            is_table_dialect,
        ) {
            return self
                .finalize_execute_statement_resp(
                    req.session_id,
                    &username,
                    &req.statement,
                    req.fetch_size,
                    started,
                    &mut sc_resp,
                )
                .unwrap_or(sc_resp);
        }

        if let Some(ref sess) = session {
            if sess.sql_dialect == SqlDialect::Tree {
                if let Some(mut inf_resp) =
                    try_execute_tree_inference_or_forecast_async(self, &req.statement, sess).await
                {
                    return self
                        .finalize_execute_statement_resp(
                            req.session_id,
                            &username,
                            &req.statement,
                            req.fetch_size,
                            started,
                            &mut inf_resp,
                        )
                        .unwrap_or(inf_resp);
                }
            }
        }

        let running_guard =
            self.query_manager
                .register_running_query(req.session_id, &username, &req.statement);
        let cancel_flag = running_guard.cancel_flag();
        let query_opts = iotdb_query::QueryExecOptions {
            memory_limit_bytes: (self.memory.max_bytes() as usize)
                .clamp(16 * 1024 * 1024, 2 * 1024 * 1024 * 1024),
            cancel_flag: Some(Arc::clone(&cancel_flag)),
            max_scan_rows: Some(DEFAULT_MAX_SCAN_ROWS),
        };
        let timeout_ms = self.query_manager.query_timeout_ms();
        let timeout_handle = if timeout_ms > 0 {
            let cf = Arc::clone(&cancel_flag);
            Some(tokio::spawn(async move {
                tokio::time::sleep(std::time::Duration::from_millis(timeout_ms)).await;
                cf.store(true, std::sync::atomic::Ordering::SeqCst);
            }))
        } else {
            None
        };

        let cluster_rt = self.cluster.read().clone();
        let mut resp = if let Some(rt) = cluster_rt {
            if let Some(ref sess) = session {
                if sess.sql_dialect == SqlDialect::Tree {
                    let r = rt
                        .execute_tree_statement_clustered(self, &req.statement, sess)
                        .await;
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
                    rt.execute_table_sql(
                        self,
                        &req.statement,
                        &sess.username,
                        sess.database.clone(),
                        Some(req.session_id),
                        req.statement_id,
                    )
                    .await
                }
            } else {
                execute_statement_with_options(
                    &req.statement,
                    req.session_id,
                    req.statement_id,
                    &self.sessions,
                    &self.catalog,
                    &self.storage,
                    Some(&self.auth),
                    Some(&self.audit),
                    Some(self.forecast_backend()),
                    query_opts,
                )
            }
        } else {
            if let Some(h) = timeout_handle {
                h.abort();
            }
            drop(running_guard);
            return self.handle_execute_statement(req);
        };
        if let Some(h) = timeout_handle {
            h.abort();
        }
        drop(running_guard);

        self.finalize_execute_statement_resp(
            req.session_id,
            &username,
            &req.statement,
            req.fetch_size,
            started,
            &mut resp,
        )
        .unwrap_or(resp)
    }

    fn finalize_execute_statement_resp(
        &self,
        session_id: i64,
        username: &str,
        statement: &str,
        fetch_size: Option<i32>,
        started: std::time::Instant,
        resp: &mut TsExecuteStatementResp,
    ) -> Option<TsExecuteStatementResp> {
        let elapsed = started.elapsed();
        if resp.query_result.is_some() || resp.columns.is_some() {
            self.query_latency.observe(elapsed);
        } else {
            self.write_latency.observe(elapsed);
        }
        self.query_manager
            .observe_latency(username, statement, elapsed);
        if let Err(e) = self
            .query_manager
            .check_timeout(username, statement, elapsed)
        {
            return Some(TsExecuteStatementResp {
                status: TsStatus {
                    code: TSStatusCode::QueryTimeout.code(),
                    message: Some(e.to_string().into()),
                    ..Default::default()
                },
                ..Default::default()
            });
        }
        if resp.status.code == TSStatusCode::SuccessStatus.code() {
            if let Err(e) = self.query_manager.check_response_memory(&self.memory, resp) {
                return Some(TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::QueryExecutionMemoryNotEnough.code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                });
            }
            self.query_manager
                .paginate_response(session_id, username, statement, fetch_size, resp);
        }
        None
    }

    fn handle_execute_statement(&self, req: TsExecuteStatementReq) -> TsExecuteStatementResp {
        let started = std::time::Instant::now();
        let Some(sess) = self.sessions.get_session(req.session_id) else {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {} is not logged in", req.session_id),
                ),
                ..Default::default()
            };
        };
        let session = Some(sess);
        let username = session
            .as_ref()
            .map(|s| s.username.clone())
            .unwrap_or_default();
        let upper = req
            .statement
            .trim()
            .trim_end_matches(';')
            .to_ascii_uppercase();

        if upper == "SHOW QUERIES" {
            return self.handle_show_queries(&username);
        }
        if let Some(rest) = upper.strip_prefix("KILL QUERY ") {
            return self.handle_kill_query(&username, rest.trim(), &req.statement);
        }
        if upper == "LOAD CONFIGURATION" || upper.starts_with("LOAD CONFIGURATION ") {
            return self.handle_load_configuration(&username, &req.statement);
        }
        let is_table_dialect = session
            .as_ref()
            .map(|s| s.sql_dialect == SqlDialect::Table)
            .unwrap_or(true);
        if let Some(mut ai_resp) =
            try_execute_ainode_sql_sync(self, &req.statement, &username, is_table_dialect)
        {
            return self
                .finalize_execute_statement_resp(
                    req.session_id,
                    &username,
                    &req.statement,
                    req.fetch_size,
                    started,
                    &mut ai_resp,
                )
                .unwrap_or(ai_resp);
        }
        if let Some(mut pipe_resp) =
            try_execute_pipe_sql(self, None, &req.statement, &username, is_table_dialect)
                .or_else(|| {
                    try_execute_subscription_sql(self, &req.statement, &username, is_table_dialect)
                })
                .or_else(|| {
                    try_execute_trigger_udf_sql(self, &req.statement, &username, is_table_dialect)
                })
                .or_else(|| try_execute_cq_sql(self, &req.statement, &username, is_table_dialect))
        {
            return self
                .finalize_execute_statement_resp(
                    req.session_id,
                    &username,
                    &req.statement,
                    req.fetch_size,
                    started,
                    &mut pipe_resp,
                )
                .unwrap_or(pipe_resp);
        }
        if let Some(mut sc_resp) = try_execute_standalone_show_cluster_with_ainode(
            self,
            &req.statement,
            &username,
            is_table_dialect,
        ) {
            return self
                .finalize_execute_statement_resp(
                    req.session_id,
                    &username,
                    &req.statement,
                    req.fetch_size,
                    started,
                    &mut sc_resp,
                )
                .unwrap_or(sc_resp);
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

        let running_guard =
            self.query_manager
                .register_running_query(req.session_id, &username, &req.statement);
        let query_opts = iotdb_query::QueryExecOptions {
            memory_limit_bytes: (self.memory.max_bytes() as usize)
                .clamp(16 * 1024 * 1024, 2 * 1024 * 1024 * 1024),
            cancel_flag: Some(running_guard.cancel_flag()),
            max_scan_rows: Some(DEFAULT_MAX_SCAN_ROWS),
        };

        let mut resp = if let Some(ref sess) = session {
            if sess.sql_dialect == SqlDialect::Tree {
                let r = if let Some(inf_resp) =
                    try_execute_tree_inference_or_forecast_sync(self, &req.statement, sess)
                {
                    inf_resp
                } else {
                    execute_tree_statement(
                        &req.statement,
                        sess,
                        &self.auth,
                        &self.tree_schema,
                        &self.storage,
                        &self.tree_write_config,
                        &self.tree_last_cache,
                    )
                };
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
                execute_statement_with_options(
                    &req.statement,
                    req.session_id,
                    req.statement_id,
                    &self.sessions,
                    &self.catalog,
                    &self.storage,
                    Some(&self.auth),
                    Some(&self.audit),
                    Some(self.forecast_backend()),
                    query_opts,
                )
            }
        } else {
            execute_statement_with_options(
                &req.statement,
                req.session_id,
                req.statement_id,
                &self.sessions,
                &self.catalog,
                &self.storage,
                Some(&self.auth),
                Some(&self.audit),
                Some(self.forecast_backend()),
                query_opts,
            )
        };
        drop(running_guard);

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

    pub(crate) fn handle_load_configuration(
        &self,
        username: &str,
        raw_sql: &str,
    ) -> TsExecuteStatementResp {
        let allowed = self
            .auth
            .check_system_privilege(username, SystemPrivilege::Maintain)
            .is_ok()
            || self
                .auth
                .check_system_privilege(username, SystemPrivilege::System)
                .is_ok();
        if !allowed {
            self.audit.record(
                username,
                "LOAD_CONFIGURATION",
                raw_sql,
                TSStatusCode::NoPermission,
            );
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::NoPermission,
                    format!("User '{username}' lacks MAINTAIN / SYSTEM privilege for LOAD CONFIGURATION"),
                ),
                ..Default::default()
            };
        }
        let explicit_cfg = self.config_path.read().clone();
        match reload_runtime_configuration_with_override(
            explicit_cfg.as_deref(),
            self.storage.datanode_dir(),
            &self.storage,
            &self.memory,
            &self.query_manager,
        ) {
            Ok(report) => {
                self.audit.record(
                    username,
                    "LOAD_CONFIGURATION",
                    raw_sql,
                    TSStatusCode::SuccessStatus,
                );
                TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: Some(
                            format!(
                                "Reloaded {} ({} keys updated)",
                                report.config_path.display(),
                                report.updated_keys.len()
                            )
                            .into(),
                        ),
                        ..Default::default()
                    },
                    ..Default::default()
                }
            }
            Err(e) => {
                self.audit
                    .record(username, "LOAD_CONFIGURATION", raw_sql, e.status_code());
                TsExecuteStatementResp {
                    status: err_status(e.status_code(), e.to_string()),
                    ..Default::default()
                }
            }
        }
    }

    fn handle_show_queries(&self, username: &str) -> TsExecuteStatementResp {
        use tsfile::enums::TSDataType;
        use tsfile::reader::TsValue;
        use tsfile::utils::Binary;

        let is_admin = self.is_admin_user(username, SystemPrivilege::Maintain);
        let active = self
            .query_manager
            .list_active_queries_for_user(username, is_admin);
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

    async fn handle_insert_tablet_async(&self, req: TsInsertTabletReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let is_tree = req.write_to_table != Some(true)
            && (session.sql_dialect == SqlDialect::Tree || req.prefix_path.starts_with("root."));
        if is_tree {
            match PartialPath::parse(req.prefix_path.as_str()) {
                Ok(dev_path) => {
                    if let Err(e) = self.auth.check_tree_privilege(
                        &session.username,
                        &dev_path,
                        TreePrivilege::WriteData,
                    ) {
                        return err_status(e.status_code(), e.to_string());
                    }
                    self.tree_last_cache
                        .invalidate_prefix(req.prefix_path.as_str());
                }
                Err(e) => return err_status(e.status_code(), e.to_string()),
            }
        } else {
            let db_tbl = if let Some((db, tbl)) = req.prefix_path.split_once('.') {
                Some((normalize_ident(db), normalize_ident(tbl)))
            } else {
                session
                    .database
                    .as_deref()
                    .map(|db| (normalize_ident(db), normalize_ident(&req.prefix_path)))
            };
            if let Some((db, tbl)) = db_tbl {
                if let Err(e) = self.auth.check_table_privilege(
                    &session.username,
                    &db,
                    Some(&tbl),
                    TablePrivilege::Insert,
                ) {
                    self.audit.record(
                        &session.username,
                        "TABLE_AUTH_DENIED",
                        &format!("insertTablet {db}.{tbl}"),
                        e.status_code(),
                    );
                    return err_status(e.status_code(), e.to_string());
                }
            }
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            rt.execute_thrift_insert_tablet(self, &req, &session).await
        } else if is_tree {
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

    async fn handle_insert_tablets_async(&self, req: TsInsertTabletsReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        for p in &req.prefix_paths {
            match PartialPath::parse(p.as_str()) {
                Ok(dev_path) => {
                    if let Err(e) = self.auth.check_tree_privilege(
                        &session.username,
                        &dev_path,
                        TreePrivilege::WriteData,
                    ) {
                        return err_status(e.status_code(), e.to_string());
                    }
                    self.tree_last_cache.invalidate_prefix(p.as_str());
                }
                Err(e) => return err_status(e.status_code(), e.to_string()),
            }
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            rt.execute_thrift_insert_tablets(self, &req, &session.username)
                .await
        } else {
            execute_tree_insert_tablets(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_insert_record_async(&self, req: TsInsertRecordReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Err(st) =
            self.check_tree_write_and_invalidate(&session.username, req.prefix_path.as_str())
        {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            let db = ClusterRuntime::tree_db_from_device(req.prefix_path.as_str());
            match encode_thrift_msg(&req) {
                Ok(bytes) => {
                    rt.execute_thrift_write(
                        "insertRecord",
                        false,
                        None,
                        &session.username,
                        &db,
                        req.prefix_path.as_str(),
                        req.timestamp,
                        bytes,
                        || {
                            execute_tree_insert_record(
                                &req,
                                &self.tree_schema,
                                &self.storage,
                                &self.tree_write_config,
                            )
                        },
                    )
                    .await
                }
                Err(e) => Err(e),
            }
        } else {
            execute_tree_insert_record(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_insert_records_async(&self, req: TsInsertRecordsReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        for p in &req.prefix_paths {
            if let Err(st) = self.check_tree_write_and_invalidate(&session.username, p.as_str()) {
                return st;
            }
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            rt.execute_thrift_insert_records(self, &req, &session.username)
                .await
        } else {
            execute_tree_insert_records(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_insert_records_of_one_device_async(
        &self,
        req: TsInsertRecordsOfOneDeviceReq,
    ) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Err(st) =
            self.check_tree_write_and_invalidate(&session.username, req.prefix_path.as_str())
        {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            let db = ClusterRuntime::tree_db_from_device(req.prefix_path.as_str());
            let ts0 = req.timestamps.first().copied().unwrap_or(0);
            match encode_thrift_msg(&req) {
                Ok(bytes) => {
                    rt.execute_thrift_write(
                        "insertRecordsOfOneDevice",
                        false,
                        None,
                        &session.username,
                        &db,
                        req.prefix_path.as_str(),
                        ts0,
                        bytes,
                        || {
                            execute_tree_insert_records_of_one_device(
                                &req,
                                &self.tree_schema,
                                &self.storage,
                                &self.tree_write_config,
                            )
                        },
                    )
                    .await
                }
                Err(e) => Err(e),
            }
        } else {
            execute_tree_insert_records_of_one_device(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_insert_string_record_async(&self, req: TsInsertStringRecordReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Err(st) =
            self.check_tree_write_and_invalidate(&session.username, req.prefix_path.as_str())
        {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            let db = ClusterRuntime::tree_db_from_device(req.prefix_path.as_str());
            match encode_thrift_msg(&req) {
                Ok(bytes) => {
                    rt.execute_thrift_write(
                        "insertStringRecord",
                        false,
                        None,
                        &session.username,
                        &db,
                        req.prefix_path.as_str(),
                        req.timestamp,
                        bytes,
                        || {
                            execute_tree_insert_string_record(
                                &req,
                                &self.tree_schema,
                                &self.storage,
                                &self.tree_write_config,
                            )
                        },
                    )
                    .await
                }
                Err(e) => Err(e),
            }
        } else {
            execute_tree_insert_string_record(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_insert_string_records_async(&self, req: TsInsertStringRecordsReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        for p in &req.prefix_paths {
            if let Err(st) = self.check_tree_write_and_invalidate(&session.username, p.as_str()) {
                return st;
            }
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            rt.execute_thrift_insert_string_records(self, &req, &session.username)
                .await
        } else {
            execute_tree_insert_string_records(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_insert_string_records_of_one_device_async(
        &self,
        req: TsInsertStringRecordsOfOneDeviceReq,
    ) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Err(st) =
            self.check_tree_write_and_invalidate(&session.username, req.prefix_path.as_str())
        {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            let db = ClusterRuntime::tree_db_from_device(req.prefix_path.as_str());
            let ts0 = req.timestamps.first().copied().unwrap_or(0);
            match encode_thrift_msg(&req) {
                Ok(bytes) => {
                    rt.execute_thrift_write(
                        "insertStringRecordsOfOneDevice",
                        false,
                        None,
                        &session.username,
                        &db,
                        req.prefix_path.as_str(),
                        ts0,
                        bytes,
                        || {
                            execute_tree_insert_string_records_of_one_device(
                                &req,
                                &self.tree_schema,
                                &self.storage,
                                &self.tree_write_config,
                            )
                        },
                    )
                    .await
                }
                Err(e) => Err(e),
            }
        } else {
            execute_tree_insert_string_records_of_one_device(
                &req,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_set_storage_group_async(
        &self,
        session_id: i64,
        storage_group: String,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            );
        };
        let pat = match PartialPath::parse(&storage_group) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) =
            self.auth
                .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteSchema)
        {
            return err_status(e.status_code(), e.to_string());
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            rt.execute_tree_non_query(self, &format!("CREATE DATABASE {storage_group}"))
                .await
        } else {
            self.tree_schema.create_database(&pat, None)
        };
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_delete_storage_groups_async(
        &self,
        session_id: i64,
        storage_groups: Vec<String>,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            );
        };
        if storage_groups.is_empty() {
            return ok_status();
        }
        for db in &storage_groups {
            let pat = match PartialPath::parse(db) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) =
                self.auth
                    .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteSchema)
            {
                return err_status(e.status_code(), e.to_string());
            }
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let sql = format!("DELETE DATABASE {}", storage_groups.join(", "));
            match rt.execute_tree_non_query(self, &sql).await {
                Ok(()) => {
                    for db in &storage_groups {
                        self.storage.drop_database_region(db);
                    }
                    ok_status()
                }
                Err(e) => err_status(e.status_code(), e.to_string()),
            }
        } else {
            for db in &storage_groups {
                let pat = match PartialPath::parse(db) {
                    Ok(p) => p,
                    Err(e) => return err_status(e.status_code(), e.to_string()),
                };
                if let Err(e) = self.tree_schema.delete_databases(&pat) {
                    return err_status(e.status_code(), e.to_string());
                }
                self.storage.drop_database_region(db);
            }
            ok_status()
        }
    }

    async fn handle_create_timeseries_async(&self, req: TsCreateTimeseriesReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let pat = match PartialPath::parse(req.path.as_str()) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) =
            self.auth
                .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteSchema)
        {
            return err_status(e.status_code(), e.to_string());
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "createTimeseries", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        match execute_tree_create_timeseries(&req, &self.tree_schema) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_create_aligned_timeseries_async(
        &self,
        req: TsCreateAlignedTimeseriesReq,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let pat = match PartialPath::parse(req.prefix_path.as_str()) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) =
            self.auth
                .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteSchema)
        {
            return err_status(e.status_code(), e.to_string());
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "createAlignedTimeseries", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        match execute_tree_create_aligned_timeseries(&req, &self.tree_schema) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_create_multi_timeseries_async(
        &self,
        req: TsCreateMultiTimeseriesReq,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        for p in &req.paths {
            let pat = match PartialPath::parse(p.as_str()) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) =
                self.auth
                    .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteSchema)
            {
                return err_status(e.status_code(), e.to_string());
            }
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "createMultiTimeseries", &session.username, bytes)
                .await
            {
                Ok(()) => TsStatus {
                    code: TSStatusCode::SuccessStatus.code(),
                    sub_status: Some(vec![ok_status(); req.paths.len()]),
                    ..Default::default()
                },
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        match execute_tree_create_multi_timeseries(&req, &self.tree_schema) {
            Ok((true, sub)) => TsStatus {
                code: TSStatusCode::SuccessStatus.code(),
                sub_status: Some(sub),
                ..Default::default()
            },
            Ok((false, sub)) => TsStatus {
                code: TSStatusCode::MultipleError.code(),
                message: Some("One or more timeseries creations failed".into()),
                sub_status: Some(sub),
                ..Default::default()
            },
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn handle_delete_timeseries_async(
        &self,
        session_id: i64,
        paths: Vec<String>,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {session_id} is not logged in"),
            );
        };
        if paths.is_empty() {
            return ok_status();
        }
        for p in &paths {
            let pat = match PartialPath::parse(p) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) =
                self.auth
                    .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteSchema)
            {
                return err_status(e.status_code(), e.to_string());
            }
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let sql = format!("DELETE TIMESERIES {}", paths.join(", "));
            match rt.execute_tree_non_query(self, &sql).await {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            }
        } else {
            for p in &paths {
                let pat = match PartialPath::parse(p) {
                    Ok(p) => p,
                    Err(e) => return err_status(e.status_code(), e.to_string()),
                };
                if let Err(e) = self.tree_schema.delete_timeseries(&pat) {
                    return err_status(e.status_code(), e.to_string());
                }
            }
            ok_status()
        }
    }

    fn check_template_rpc_priv(&self, username: &str) -> Option<TsStatus> {
        if self
            .auth
            .check_system_privilege(username, SystemPrivilege::ExtendTemplate)
            .is_ok()
            || self
                .auth
                .check_system_privilege(username, SystemPrivilege::Maintain)
                .is_ok()
            || self
                .auth
                .check_system_privilege(username, SystemPrivilege::System)
                .is_ok()
        {
            return None;
        }
        Some(err_status(
            TSStatusCode::NoPermission,
            format!("User '{username}' lacks EXTEND_TEMPLATE / MAINTAIN privilege"),
        ))
    }

    pub fn handle_create_schema_template(&self, req: TsCreateSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        let (decoded_name, is_aligned, specs) =
            match decode_client_serialized_template(req.serialized_template.as_ref()) {
                Ok(v) => v,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
        let final_name = if req.name.is_empty() {
            decoded_name
        } else {
            req.name.to_string()
        };
        match self
            .tree_schema
            .templates()
            .create_template(final_name, is_aligned, specs)
        {
            Ok(_) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    pub fn handle_append_schema_template(&self, req: TsAppendSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        let n = req.measurements.len();
        if req.data_types.len() != n || req.encodings.len() != n || req.compressors.len() != n {
            return err_status(
                TSStatusCode::IllegalParameter,
                "appendSchemaTemplate arrays have mismatched lengths".to_string(),
            );
        }
        let mut specs = Vec::with_capacity(n);
        for i in 0..n {
            let Ok(dt) = tsfile::enums::TSDataType::deserialize(req.data_types[i] as u8) else {
                return err_status(
                    TSStatusCode::IllegalParameter,
                    "invalid TSDataType".to_string(),
                );
            };
            let Ok(enc) = tsfile::enums::TSEncoding::deserialize(req.encodings[i] as u8) else {
                return err_status(
                    TSStatusCode::IllegalParameter,
                    "invalid TSEncoding".to_string(),
                );
            };
            let Ok(comp) = tsfile::enums::CompressionType::deserialize(req.compressors[i] as u8)
            else {
                return err_status(
                    TSStatusCode::IllegalParameter,
                    "invalid CompressionType".to_string(),
                );
            };
            specs.push(MeasurementSpec::new(
                req.measurements[i].to_string(),
                dt,
                enc,
                comp,
            ));
        }
        match self.tree_schema.templates().alter_template_append(
            req.name.as_str(),
            specs,
            &self.tree_schema,
        ) {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    pub fn handle_prune_schema_template(&self, req: TsPruneSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        match self
            .tree_schema
            .templates()
            .prune_template(req.name.as_str(), req.path.as_str())
        {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    pub fn handle_query_schema_template(&self, req: TsQueryTemplateReq) -> TsQueryTemplateResp {
        if self.sessions.get_session(req.session_id).is_none() {
            return TsQueryTemplateResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {} is not logged in", req.session_id),
                ),
                query_type: req.query_type,
                ..Default::default()
            };
        }
        let tpls = self.tree_schema.templates();
        let name = req.name.as_str();
        match req.query_type {
            0 => match tpls.get_template(name) {
                Some(t) => TsQueryTemplateResp {
                    status: ok_status(),
                    query_type: req.query_type,
                    count: Some(t.measurements.len() as i32),
                    ..Default::default()
                },
                None => TsQueryTemplateResp {
                    status: err_status(
                        TSStatusCode::UndefinedTemplate,
                        format!("template '{name}' does not exist"),
                    ),
                    query_type: req.query_type,
                    ..Default::default()
                },
            },
            1 | 2 => match tpls.get_template(name) {
                Some(t) => {
                    let exists = req
                        .measurement
                        .as_deref()
                        .is_some_and(|m| t.measurements.contains_key(m));
                    TsQueryTemplateResp {
                        status: ok_status(),
                        query_type: req.query_type,
                        result: Some(exists),
                        ..Default::default()
                    }
                }
                None => TsQueryTemplateResp {
                    status: err_status(
                        TSStatusCode::UndefinedTemplate,
                        format!("template '{name}' does not exist"),
                    ),
                    query_type: req.query_type,
                    ..Default::default()
                },
            },
            3 => match tpls.get_template(name) {
                Some(t) => TsQueryTemplateResp {
                    status: ok_status(),
                    query_type: req.query_type,
                    measurements: Some(
                        t.measurements
                            .keys()
                            .map(|k| FastStr::from(k.clone()))
                            .collect(),
                    ),
                    ..Default::default()
                },
                None => TsQueryTemplateResp {
                    status: err_status(
                        TSStatusCode::UndefinedTemplate,
                        format!("template '{name}' does not exist"),
                    ),
                    query_type: req.query_type,
                    ..Default::default()
                },
            },
            4 => TsQueryTemplateResp {
                status: ok_status(),
                query_type: req.query_type,
                measurements: Some(
                    tpls.show_paths_set_template(name)
                        .into_iter()
                        .map(FastStr::from)
                        .collect(),
                ),
                ..Default::default()
            },
            5 => TsQueryTemplateResp {
                status: ok_status(),
                query_type: req.query_type,
                measurements: Some(
                    tpls.show_paths_using_template(name)
                        .into_iter()
                        .map(FastStr::from)
                        .collect(),
                ),
                ..Default::default()
            },
            _ => TsQueryTemplateResp {
                status: ok_status(),
                query_type: req.query_type,
                measurements: Some(
                    tpls.show_templates()
                        .into_iter()
                        .map(|t| FastStr::from(t.name))
                        .collect(),
                ),
                ..Default::default()
            },
        }
    }

    pub fn handle_set_schema_template(&self, req: TsSetSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let mount_path = match PartialPath::parse(req.prefix_path.as_str()) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) = self.auth.check_tree_privilege(
            &session.username,
            &mount_path,
            TreePrivilege::WriteSchema,
        ) {
            return err_status(e.status_code(), e.to_string());
        }
        match self
            .tree_schema
            .templates()
            .set_template(req.template_name.as_str(), &mount_path)
        {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    pub fn handle_unset_schema_template(&self, req: TsUnsetSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let mount_path = match PartialPath::parse(req.prefix_path.as_str()) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) = self.auth.check_tree_privilege(
            &session.username,
            &mount_path,
            TreePrivilege::WriteSchema,
        ) {
            return err_status(e.status_code(), e.to_string());
        }
        match self
            .tree_schema
            .templates()
            .unset_template(req.template_name.as_str(), &mount_path)
        {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    pub fn handle_drop_schema_template(&self, req: TsDropSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        match self
            .tree_schema
            .templates()
            .drop_template(req.template_name.as_str())
        {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    pub fn handle_create_timeseries_using_schema_template(
        &self,
        req: TCreateTimeseriesUsingSchemaTemplateReq,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        for dev in &req.device_path_list {
            let dev_path = match PartialPath::parse(dev.as_str()) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) = self.auth.check_tree_privilege(
                &session.username,
                &dev_path,
                TreePrivilege::WriteSchema,
            ) {
                return err_status(e.status_code(), e.to_string());
            }
            if let Err(e) = self
                .tree_schema
                .templates()
                .activate_template(&dev_path, &self.tree_schema)
            {
                return err_status(e.status_code(), e.to_string());
            }
        }
        ok_status()
    }

    async fn handle_create_schema_template_async(
        &self,
        req: TsCreateSchemaTemplateReq,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "createSchemaTemplate", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_create_schema_template(req)
    }

    async fn handle_append_schema_template_async(
        &self,
        req: TsAppendSchemaTemplateReq,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "appendSchemaTemplate", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_append_schema_template(req)
    }

    async fn handle_prune_schema_template_async(&self, req: TsPruneSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "pruneSchemaTemplate", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_prune_schema_template(req)
    }

    async fn handle_set_schema_template_async(&self, req: TsSetSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let mount_path = match PartialPath::parse(req.prefix_path.as_str()) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) = self.auth.check_tree_privilege(
            &session.username,
            &mount_path,
            TreePrivilege::WriteSchema,
        ) {
            return err_status(e.status_code(), e.to_string());
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "setSchemaTemplate", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_set_schema_template(req)
    }

    async fn handle_unset_schema_template_async(&self, req: TsUnsetSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let mount_path = match PartialPath::parse(req.prefix_path.as_str()) {
            Ok(p) => p,
            Err(e) => return err_status(e.status_code(), e.to_string()),
        };
        if let Err(e) = self.auth.check_tree_privilege(
            &session.username,
            &mount_path,
            TreePrivilege::WriteSchema,
        ) {
            return err_status(e.status_code(), e.to_string());
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "unsetSchemaTemplate", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_unset_schema_template(req)
    }

    async fn handle_drop_schema_template_async(&self, req: TsDropSchemaTemplateReq) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        if let Some(st) = self.check_template_rpc_priv(&session.username) {
            return st;
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(self, "dropSchemaTemplate", &session.username, bytes)
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_drop_schema_template(req)
    }

    async fn handle_create_timeseries_using_schema_template_async(
        &self,
        req: TCreateTimeseriesUsingSchemaTemplateReq,
    ) -> TsStatus {
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        for dev in &req.device_path_list {
            let dev_path = match PartialPath::parse(dev.as_str()) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) = self.auth.check_tree_privilege(
                &session.username,
                &dev_path,
                TreePrivilege::WriteSchema,
            ) {
                return err_status(e.status_code(), e.to_string());
            }
        }
        let cluster_rt = self.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            let bytes = match crate::cluster::encode_thrift_msg(&req) {
                Ok(b) => b,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            return match rt
                .broadcast_thrift_ddl(
                    self,
                    "createTimeseriesUsingSchemaTemplate",
                    &session.username,
                    bytes,
                )
                .await
            {
                Ok(()) => ok_status(),
                Err(e) => err_status(e.status_code(), e.to_string()),
            };
        }
        self.handle_create_timeseries_using_schema_template(req)
    }

    async fn handle_delete_data_async(&self, req: TsDeleteDataReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let paths: Vec<String> = req.paths.iter().map(|s| s.to_string()).collect();
        for p in &paths {
            let pat = match PartialPath::parse(p) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) =
                self.auth
                    .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteData)
            {
                return err_status(e.status_code(), e.to_string());
            }
        }
        let cluster_rt = self.cluster.read().clone();
        let res = if let Some(rt) = cluster_rt {
            rt.execute_thrift_delete_data(self, &req, &session.username)
                .await
        } else {
            execute_tree_delete_data(
                &paths,
                req.start_time,
                req.end_time,
                &self.tree_schema,
                &self.storage,
                &self.tree_last_cache,
            )
        };
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    #[allow(dead_code)]
    fn handle_delete_data(&self, req: TsDeleteDataReq) -> TsStatus {
        let t0 = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(req.session_id) else {
            return err_status(
                TSStatusCode::NotLogin,
                format!("session {} is not logged in", req.session_id),
            );
        };
        let paths: Vec<String> = req.paths.iter().map(|s| s.to_string()).collect();
        for p in &paths {
            let pat = match PartialPath::parse(p) {
                Ok(p) => p,
                Err(e) => return err_status(e.status_code(), e.to_string()),
            };
            if let Err(e) =
                self.auth
                    .check_tree_privilege(&session.username, &pat, TreePrivilege::WriteData)
            {
                return err_status(e.status_code(), e.to_string());
            }
        }
        let res = execute_tree_delete_data(
            &paths,
            req.start_time,
            req.end_time,
            &self.tree_schema,
            &self.storage,
            &self.tree_last_cache,
        );
        self.write_latency.observe(t0.elapsed());
        match res {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    async fn execute_native_tree_query_async(
        &self,
        session_id: i64,
        fetch_size: Option<i32>,
        sql: &str,
    ) -> TsExecuteStatementResp {
        let started = std::time::Instant::now();
        let Some(session) = self.sessions.get_session(session_id) else {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {session_id} is not logged in"),
                ),
                ..Default::default()
            };
        };
        let tree_sess = ClientSession {
            sql_dialect: SqlDialect::Tree,
            ..session
        };
        let cluster_rt = self.cluster.read().clone();
        let mut resp = if let Some(rt) = cluster_rt {
            rt.execute_tree_query(self, sql, &tree_sess.username)
                .await
                .into_ts_execute_resp()
        } else {
            execute_tree_statement(
                sql,
                &tree_sess,
                &self.auth,
                &self.tree_schema,
                &self.storage,
                &self.tree_write_config,
                &self.tree_last_cache,
            )
        };
        self.finalize_execute_statement_resp(
            session_id,
            &tree_sess.username,
            sql,
            fetch_size,
            started,
            &mut resp,
        )
        .unwrap_or(resp)
    }

    async fn handle_execute_raw_data_query_async(
        &self,
        req: TsRawDataQueryReq,
    ) -> TsExecuteStatementResp {
        if req.paths.is_empty() {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::IllegalParameter,
                    "executeRawDataQuery paths cannot be empty".to_string(),
                ),
                ..Default::default()
            };
        }
        let suffixes: Vec<&str> = req
            .paths
            .iter()
            .map(|p| strip_root_prefix(p.as_str()))
            .collect();
        let mut conds = Vec::new();
        if req.start_time > i64::MIN {
            conds.push(format!("time >= {}", req.start_time));
        }
        if req.end_time < i64::MAX {
            conds.push(format!("time < {}", req.end_time));
        }
        let sql = if conds.is_empty() {
            format!("SELECT {} FROM root", suffixes.join(", "))
        } else {
            format!(
                "SELECT {} FROM root WHERE {}",
                suffixes.join(", "),
                conds.join(" AND ")
            )
        };
        self.execute_native_tree_query_async(req.session_id, req.fetch_size, &sql)
            .await
    }

    async fn handle_execute_last_data_query_async(
        &self,
        req: TsLastDataQueryReq,
    ) -> TsExecuteStatementResp {
        if req.paths.is_empty() {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::IllegalParameter,
                    "executeLastDataQuery paths cannot be empty".to_string(),
                ),
                ..Default::default()
            };
        }
        let suffixes: Vec<&str> = req
            .paths
            .iter()
            .map(|p| strip_root_prefix(p.as_str()))
            .collect();
        let sql = if req.time != i64::MIN {
            format!(
                "SELECT LAST {} FROM root WHERE time >= {}",
                suffixes.join(", "),
                req.time
            )
        } else {
            format!("SELECT LAST {} FROM root", suffixes.join(", "))
        };
        self.execute_native_tree_query_async(req.session_id, req.fetch_size, &sql)
            .await
    }

    async fn handle_execute_fast_last_prefix_async(
        &self,
        req: TsFastLastDataQueryForOnePrefixPathReq,
    ) -> TsExecuteStatementResp {
        if req.prefixes.is_empty() {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::IllegalParameter,
                    "executeFastLastDataQueryForOnePrefixPath prefixes cannot be empty".to_string(),
                ),
                ..Default::default()
            };
        }
        let prefix = req
            .prefixes
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(".");
        let sql = format!("SELECT LAST ** FROM {prefix}");
        self.execute_native_tree_query_async(req.session_id, req.fetch_size, &sql)
            .await
    }

    async fn handle_execute_fast_last_device_async(
        &self,
        req: TsFastLastDataQueryForOneDeviceReq,
    ) -> TsExecuteStatementResp {
        if req.sensors.is_empty() {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::IllegalParameter,
                    "executeFastLastDataQueryForOneDeviceV2 sensors cannot be empty".to_string(),
                ),
                ..Default::default()
            };
        }
        let dev_path = if req.device_id.starts_with("root.") {
            req.device_id.to_string()
        } else if req.db.starts_with("root.") {
            format!("{}.{}", req.db, req.device_id)
        } else if req.db.is_empty() {
            format!("root.{}", req.device_id)
        } else {
            format!("root.{}.{}", req.db, req.device_id)
        };
        let sensors = req
            .sensors
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT LAST {sensors} FROM {dev_path}");
        self.execute_native_tree_query_async(req.session_id, req.fetch_size, &sql)
            .await
    }

    async fn handle_execute_aggregation_query_async(
        &self,
        req: TsAggregationQueryReq,
    ) -> TsExecuteStatementResp {
        if req.paths.is_empty() || req.paths.len() != req.aggregations.len() {
            return TsExecuteStatementResp {
                status: err_status(
                    TSStatusCode::IllegalParameter,
                    "executeAggregationQuery paths and aggregations must be non-empty and equal length"
                        .to_string(),
                ),
                ..Default::default()
            };
        }
        let mut items = Vec::with_capacity(req.paths.len());
        for (p, agg) in req.paths.iter().zip(req.aggregations.iter()) {
            let Some(fn_name) = aggregation_type_sql_name(*agg) else {
                return TsExecuteStatementResp {
                    status: err_status(
                        TSStatusCode::UnsupportedOperation,
                        format!("unsupported TAggregationType: {agg:?}"),
                    ),
                    ..Default::default()
                };
            };
            items.push(format!("{fn_name}({})", strip_root_prefix(p.as_str())));
        }
        let mut sql = format!("SELECT {} FROM root", items.join(", "));
        if let Some(iv) = req.interval.filter(|&v| v > 0) {
            let start = req.start_time.unwrap_or(0);
            let end = req.end_time.unwrap_or(start.saturating_add(iv));
            if let Some(step) = req.sliding_step.filter(|&v| v > 0 && v != iv) {
                sql.push_str(&format!(" GROUP BY ([{start}, {end}), {iv}ms, {step}ms)"));
            } else {
                sql.push_str(&format!(" GROUP BY ([{start}, {end}), {iv}ms)"));
            }
        } else {
            let mut conds = Vec::new();
            if let Some(st) = req.start_time.filter(|&v| v > i64::MIN) {
                conds.push(format!("time >= {st}"));
            }
            if let Some(et) = req.end_time.filter(|&v| v < i64::MAX) {
                conds.push(format!("time < {et}"));
            }
            if !conds.is_empty() {
                sql.push_str(&format!(" WHERE {}", conds.join(" AND ")));
            }
        }
        self.execute_native_tree_query_async(req.session_id, req.fetch_size, &sql)
            .await
    }

    fn handle_fetch_all_connections_info(
        &self,
        caller: &crate::session::ClientSession,
    ) -> TsConnectionInfoResp {
        let is_admin = self.is_admin_user(&caller.username, SystemPrivilege::ManageUser)
            || self.is_admin_user(&caller.username, SystemPrivilege::Maintain);
        let list = self
            .sessions
            .list_sessions()
            .into_iter()
            .filter(|s| is_admin || s.username == caller.username)
            .map(|s| {
                // Never expose the raw `session_id` over `fetchAllConnectionsInfo` (defense in depth
                // alongside TCP connection-to-session binding).
                let masked = (s.session_id as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                TsConnectionInfo {
                    user_name: s.username.into(),
                    log_in_time: self.sessions.session_login_time_ms(s.session_id),
                    connection_id: format!("conn-{masked:016x}").into(),
                    r#type: TsConnectionType::THRIFT_BASED,
                }
            })
            .collect();
        TsConnectionInfoResp {
            connection_info_list: list,
        }
    }

    fn handle_prepare_statement(&self, req: TsPrepareReq) -> TsPrepareResp {
        if self.sessions.get_session(req.session_id).is_none() {
            return TsPrepareResp {
                status: err_status(
                    TSStatusCode::NotLogin,
                    format!("session {} is not logged in", req.session_id),
                ),
                parameter_count: None,
            };
        }
        let sql = req.sql.to_string();
        let name = req.statement_name.to_string();
        match prepare_sql_template(&sql).and_then(|count| {
            self.sessions
                .register_prepared_statement(req.session_id, &name, sql, count)
                .map(|()| count)
        }) {
            Ok(count) => TsPrepareResp {
                status: ok_status(),
                parameter_count: Some(count as i32),
            },
            Err(e) => TsPrepareResp {
                status: err_status(e.status_code(), e.to_string()),
                parameter_count: None,
            },
        }
    }

    async fn handle_execute_prepared_statement_async(
        self: &Arc<Self>,
        req: TsExecutePreparedReq,
    ) -> TsExecuteStatementResp {
        let entry = match self
            .sessions
            .get_prepared_statement(req.session_id, req.statement_name.as_str())
        {
            Ok(e) => e,
            Err(e) => {
                return TsExecuteStatementResp {
                    status: err_status(e.status_code(), e.to_string()),
                    ..Default::default()
                };
            }
        };
        let params = match decode_prepared_parameters(req.parameters.as_ref()) {
            Ok(p) => p,
            Err(e) => {
                return TsExecuteStatementResp {
                    status: err_status(e.status_code(), e.to_string()),
                    ..Default::default()
                };
            }
        };
        let bound_sql = match bind_prepared_sql(&entry.sql, &params) {
            Ok(s) => s,
            Err(e) => {
                return TsExecuteStatementResp {
                    status: err_status(e.status_code(), e.to_string()),
                    ..Default::default()
                };
            }
        };
        self.handle_execute_statement_async(TsExecuteStatementReq {
            session_id: req.session_id,
            statement: bound_sql.into(),
            statement_id: req.statement_id,
            fetch_size: req.fetch_size,
            timeout: req.timeout,
            enable_redirect_query: None,
            jdbc_query: None,
        })
        .await
    }

    fn handle_deallocate_prepared_statement(&self, req: TsDeallocatePreparedReq) -> TsStatus {
        match self
            .sessions
            .deallocate_prepared_statement(req.session_id, req.statement_name.as_str())
        {
            Ok(()) => ok_status(),
            Err(e) => err_status(e.status_code(), e.to_string()),
        }
    }

    fn handle_get_backup_configuration(&self) -> TsBackupConfigurationResp {
        TsBackupConfigurationResp {
            status: ok_status(),
            enable_operation_sync: Some(false),
            secondary_address: None,
            secondary_port: None,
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
            max_concurrent_client_num: Some(self.max_connections.min(i32::MAX as usize) as i32),
            is_read_only: Some(self.storage.is_read_only()),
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

fn read_i64_and_string_args<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<(i64, String)> {
    iprot.read_struct_begin()?;
    let mut sid = 0i64;
    let mut text = String::new();
    loop {
        let field = iprot.read_field_begin()?;
        if field.field_type == TType::Stop {
            break;
        }
        match (field.id, field.field_type) {
            (Some(1), TType::I64) => sid = iprot.read_i64()?,
            (Some(2), TType::Binary) => text = iprot.read_string()?,
            _ => {
                iprot.skip(field.field_type)?;
            }
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok((sid, text))
}

fn read_i64_and_string_list_args<I: TInputProtocol>(
    iprot: &mut I,
) -> anyhow::Result<(i64, Vec<String>)> {
    iprot.read_struct_begin()?;
    let mut sid = 0i64;
    let mut list = Vec::new();
    loop {
        let field = iprot.read_field_begin()?;
        if field.field_type == TType::Stop {
            break;
        }
        match (field.id, field.field_type) {
            (Some(1), TType::I64) => sid = iprot.read_i64()?,
            (Some(2), TType::List) => {
                let ident = iprot.read_list_begin()?;
                list.reserve(ident.size.min(4096));
                for _ in 0..ident.size {
                    list.push(iprot.read_string()?);
                }
                iprot.read_list_end()?;
            }
            _ => {
                iprot.skip(field.field_type)?;
            }
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok((sid, list))
}

fn strip_root_prefix(path: &str) -> &str {
    let trimmed = path.trim();
    if trimmed.eq_ignore_ascii_case("root") {
        return "**";
    }
    if trimmed.len() >= 5 && trimmed.as_bytes()[..5].eq_ignore_ascii_case(b"root.") {
        &trimmed[5..]
    } else {
        trimmed
    }
}

fn aggregation_type_sql_name(agg: TAggregationType) -> Option<&'static str> {
    match agg {
        TAggregationType::COUNT => Some("count"),
        TAggregationType::AVG => Some("avg"),
        TAggregationType::SUM => Some("sum"),
        TAggregationType::FIRST_VALUE | TAggregationType::FIRST => Some("first_value"),
        TAggregationType::LAST_VALUE | TAggregationType::LAST => Some("last_value"),
        TAggregationType::MIN_VALUE => Some("min_value"),
        TAggregationType::MAX_VALUE => Some("max_value"),
        _ => None,
    }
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

enum DecodedRpcCall {
    OpenSession(TsOpenSessionReq),
    CloseSession(TsCloseSessionReq),
    RequestStatementId(i64),
    GetTimeZone(i64),
    SetTimeZone(TsSetTimeZoneReq),
    GetProperties,
    EmptyOk,
    CloseOperation(TsCloseOperationReq),
    FetchResults(TsFetchResultsReq),
    ExecuteBatchStatement(TsExecuteBatchStatementReq),
    FetchMetadata(TsFetchMetadataReq),
    ExecuteStatement(TsExecuteStatementReq),
    InsertTablet(TsInsertTabletReq),
    InsertTablets(TsInsertTabletsReq),
    InsertRecord(TsInsertRecordReq),
    InsertRecords(TsInsertRecordsReq),
    InsertRecordsOfOneDevice(TsInsertRecordsOfOneDeviceReq),
    InsertStringRecord(TsInsertStringRecordReq),
    InsertStringRecords(TsInsertStringRecordsReq),
    InsertStringRecordsOfOneDevice(TsInsertStringRecordsOfOneDeviceReq),
    SetStorageGroup {
        session_id: i64,
        storage_group: String,
    },
    DeleteStorageGroups {
        session_id: i64,
        storage_groups: Vec<String>,
    },
    CreateTimeseries(TsCreateTimeseriesReq),
    CreateAlignedTimeseries(TsCreateAlignedTimeseriesReq),
    CreateMultiTimeseries(TsCreateMultiTimeseriesReq),
    DeleteTimeseries {
        session_id: i64,
        paths: Vec<String>,
    },
    DeleteData(TsDeleteDataReq),
    ExecuteRawDataQuery(TsRawDataQueryReq),
    ExecuteLastDataQuery(TsLastDataQueryReq),
    ExecuteFastLastDataQueryForOnePrefixPath(TsFastLastDataQueryForOnePrefixPathReq),
    ExecuteFastLastDataQueryForOneDevice(TsFastLastDataQueryForOneDeviceReq),
    ExecuteAggregationQuery(TsAggregationQueryReq),
    FetchAllConnectionsInfo,
    GetBackupConfiguration,
    PrepareStatement(TsPrepareReq),
    ExecutePreparedStatement(TsExecutePreparedReq),
    DeallocatePreparedStatement(TsDeallocatePreparedReq),
    CreateSchemaTemplate(TsCreateSchemaTemplateReq),
    AppendSchemaTemplate(TsAppendSchemaTemplateReq),
    PruneSchemaTemplate(TsPruneSchemaTemplateReq),
    QuerySchemaTemplate(TsQueryTemplateReq),
    SetSchemaTemplate(TsSetSchemaTemplateReq),
    UnsetSchemaTemplate(TsUnsetSchemaTemplateReq),
    DropSchemaTemplate(TsDropSchemaTemplateReq),
    CreateTimeseriesUsingSchemaTemplate(TCreateTimeseriesUsingSchemaTemplateReq),
    PipeTransfer(TPipeTransferReq),
    SendPipeData(Bytes),
    SendFile {
        meta: TSyncTransportMetaInfo,
        buff: Bytes,
    },
    PipeSubscribe(TPipeSubscribeReq),
    Unknown(String),
}

enum RpcReply {
    OpenSession(TsOpenSessionResp),
    Status(TsStatus),
    I64(i64),
    GetTimeZone(TsGetTimeZoneResp),
    ServerProperties(ServerProperties),
    FetchResults(TsFetchResultsResp),
    FetchMetadata(TsFetchMetadataResp),
    ExecuteStatement(Box<TsExecuteStatementResp>),
    ConnectionInfo(TsConnectionInfoResp),
    BackupConfiguration(TsBackupConfigurationResp),
    Prepare(TsPrepareResp),
    QueryTemplate(TsQueryTemplateResp),
    PipeTransfer(TPipeTransferResp),
    PipeSubscribe(TPipeSubscribeResp),
    AppException(String),
}

fn decode_rpc_call_sync<I: TInputProtocol>(
    iprot: &mut I,
) -> anyhow::Result<(String, i32, DecodedRpcCall)> {
    let msg = iprot.read_message_begin()?;
    let method = msg.name.to_string();
    let seq_id = msg.sequence_number;
    let call = match method.as_str() {
        "openSession" => DecodedRpcCall::OpenSession(read_single_struct_arg(iprot)?),
        "closeSession" => DecodedRpcCall::CloseSession(read_single_struct_arg(iprot)?),
        "requestStatementId" => DecodedRpcCall::RequestStatementId(read_single_i64_arg(iprot)?),
        "getTimeZone" => DecodedRpcCall::GetTimeZone(read_single_i64_arg(iprot)?),
        "setTimeZone" => DecodedRpcCall::SetTimeZone(read_single_struct_arg(iprot)?),
        "getProperties" => {
            skip_args_struct(iprot)?;
            DecodedRpcCall::GetProperties
        }
        "testConnectionEmptyRPC"
        | "cancelOperation"
        | "testInsertTablet"
        | "testInsertTablets"
        | "testInsertRecord"
        | "testInsertStringRecord"
        | "testInsertRecords"
        | "testInsertRecordsOfOneDevice"
        | "testInsertStringRecords" => {
            skip_args_struct(iprot)?;
            DecodedRpcCall::EmptyOk
        }
        "closeOperation" => DecodedRpcCall::CloseOperation(read_single_struct_arg(iprot)?),
        "fetchResultsV2" | "fetchResults" => {
            DecodedRpcCall::FetchResults(read_single_struct_arg(iprot)?)
        }
        "executeBatchStatement" => {
            DecodedRpcCall::ExecuteBatchStatement(read_single_struct_arg(iprot)?)
        }
        "fetchMetadata" => DecodedRpcCall::FetchMetadata(read_single_struct_arg(iprot)?),
        "executeStatementV2"
        | "executeQueryStatementV2"
        | "executeUpdateStatementV2"
        | "executeStatement"
        | "executeQueryStatement"
        | "executeUpdateStatement" => {
            DecodedRpcCall::ExecuteStatement(read_single_struct_arg(iprot)?)
        }
        "insertTablet" => DecodedRpcCall::InsertTablet(read_single_struct_arg(iprot)?),
        "insertTablets" => DecodedRpcCall::InsertTablets(read_single_struct_arg(iprot)?),
        "insertRecord" => DecodedRpcCall::InsertRecord(read_single_struct_arg(iprot)?),
        "insertRecords" => DecodedRpcCall::InsertRecords(read_single_struct_arg(iprot)?),
        "insertRecordsOfOneDevice" => {
            DecodedRpcCall::InsertRecordsOfOneDevice(read_single_struct_arg(iprot)?)
        }
        "insertStringRecord" => DecodedRpcCall::InsertStringRecord(read_single_struct_arg(iprot)?),
        "insertStringRecords" => {
            DecodedRpcCall::InsertStringRecords(read_single_struct_arg(iprot)?)
        }
        "insertStringRecordsOfOneDevice" => {
            DecodedRpcCall::InsertStringRecordsOfOneDevice(read_single_struct_arg(iprot)?)
        }
        "setStorageGroup" => {
            let (session_id, storage_group) = read_i64_and_string_args(iprot)?;
            DecodedRpcCall::SetStorageGroup {
                session_id,
                storage_group,
            }
        }
        "deleteStorageGroups" => {
            let (session_id, storage_groups) = read_i64_and_string_list_args(iprot)?;
            DecodedRpcCall::DeleteStorageGroups {
                session_id,
                storage_groups,
            }
        }
        "createTimeseries" => DecodedRpcCall::CreateTimeseries(read_single_struct_arg(iprot)?),
        "createAlignedTimeseries" => {
            DecodedRpcCall::CreateAlignedTimeseries(read_single_struct_arg(iprot)?)
        }
        "createMultiTimeseries" => {
            DecodedRpcCall::CreateMultiTimeseries(read_single_struct_arg(iprot)?)
        }
        "deleteTimeseries" => {
            let (session_id, paths) = read_i64_and_string_list_args(iprot)?;
            DecodedRpcCall::DeleteTimeseries { session_id, paths }
        }
        "deleteData" => DecodedRpcCall::DeleteData(read_single_struct_arg(iprot)?),
        "executeRawDataQuery" | "executeRawDataQueryV2" => {
            DecodedRpcCall::ExecuteRawDataQuery(read_single_struct_arg(iprot)?)
        }
        "executeLastDataQuery" | "executeLastDataQueryV2" => {
            DecodedRpcCall::ExecuteLastDataQuery(read_single_struct_arg(iprot)?)
        }
        "executeFastLastDataQueryForOnePrefixPath" => {
            DecodedRpcCall::ExecuteFastLastDataQueryForOnePrefixPath(read_single_struct_arg(iprot)?)
        }
        "executeFastLastDataQueryForOneDeviceV2" => {
            DecodedRpcCall::ExecuteFastLastDataQueryForOneDevice(read_single_struct_arg(iprot)?)
        }
        "executeAggregationQuery" | "executeAggregationQueryV2" => {
            DecodedRpcCall::ExecuteAggregationQuery(read_single_struct_arg(iprot)?)
        }
        "fetchAllConnectionsInfo" => {
            skip_args_struct(iprot)?;
            DecodedRpcCall::FetchAllConnectionsInfo
        }
        "getBackupConfiguration" => {
            skip_args_struct(iprot)?;
            DecodedRpcCall::GetBackupConfiguration
        }
        "prepareStatement" => DecodedRpcCall::PrepareStatement(read_single_struct_arg(iprot)?),
        "executePreparedStatement" => {
            DecodedRpcCall::ExecutePreparedStatement(read_single_struct_arg(iprot)?)
        }
        "deallocatePreparedStatement" => {
            DecodedRpcCall::DeallocatePreparedStatement(read_single_struct_arg(iprot)?)
        }
        "createSchemaTemplate" => {
            DecodedRpcCall::CreateSchemaTemplate(read_single_struct_arg(iprot)?)
        }
        "appendSchemaTemplate" => {
            DecodedRpcCall::AppendSchemaTemplate(read_single_struct_arg(iprot)?)
        }
        "pruneSchemaTemplate" => {
            DecodedRpcCall::PruneSchemaTemplate(read_single_struct_arg(iprot)?)
        }
        "querySchemaTemplate" => {
            DecodedRpcCall::QuerySchemaTemplate(read_single_struct_arg(iprot)?)
        }
        "setSchemaTemplate" => DecodedRpcCall::SetSchemaTemplate(read_single_struct_arg(iprot)?),
        "unsetSchemaTemplate" => {
            DecodedRpcCall::UnsetSchemaTemplate(read_single_struct_arg(iprot)?)
        }
        "dropSchemaTemplate" => DecodedRpcCall::DropSchemaTemplate(read_single_struct_arg(iprot)?),
        "createTimeseriesUsingSchemaTemplate" => {
            DecodedRpcCall::CreateTimeseriesUsingSchemaTemplate(read_single_struct_arg(iprot)?)
        }
        "pipeTransfer" => DecodedRpcCall::PipeTransfer(read_pipe_transfer_arg(iprot)?),
        "sendPipeData" => DecodedRpcCall::SendPipeData(read_send_pipe_data_arg(iprot)?),
        "sendFile" => {
            let (meta, buff) = read_send_file_args(iprot)?;
            DecodedRpcCall::SendFile { meta, buff }
        }
        "pipeSubscribe" => DecodedRpcCall::PipeSubscribe(read_pipe_subscribe_arg(iprot)?),
        other => {
            skip_args_struct(iprot)?;
            DecodedRpcCall::Unknown(other.to_string())
        }
    };
    iprot.read_message_end()?;
    Ok((method, seq_id, call))
}

fn read_pipe_transfer_arg<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<TPipeTransferReq> {
    iprot.read_struct_begin()?;
    let mut val = TPipeTransferReq::default();
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        if matches!(f.id, Some(-1) | Some(1)) {
            val = TPipeTransferReq::decode(iprot)?;
        } else {
            iprot.skip(f.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn read_send_pipe_data_arg<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<Bytes> {
    iprot.read_struct_begin()?;
    let mut val = Bytes::new();
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        if matches!(f.id, Some(1) | Some(-1)) {
            val = iprot.read_bytes()?;
        } else {
            iprot.skip(f.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn read_send_file_args<I: TInputProtocol>(
    iprot: &mut I,
) -> anyhow::Result<(TSyncTransportMetaInfo, Bytes)> {
    iprot.read_struct_begin()?;
    let mut meta = TSyncTransportMetaInfo::default();
    let mut buff = Bytes::new();
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        match f.id {
            Some(1) => meta = TSyncTransportMetaInfo::decode(iprot)?,
            Some(2) => buff = iprot.read_bytes()?,
            _ => {
                iprot.skip(f.field_type)?;
            }
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok((meta, buff))
}

fn read_pipe_subscribe_arg<I: TInputProtocol>(iprot: &mut I) -> anyhow::Result<TPipeSubscribeReq> {
    iprot.read_struct_begin()?;
    let mut val = TPipeSubscribeReq::default();
    loop {
        let f = iprot.read_field_begin()?;
        if f.field_type == TType::Stop {
            break;
        }
        if matches!(f.id, Some(-1) | Some(1)) {
            val = TPipeSubscribeReq::decode(iprot)?;
        } else {
            iprot.skip(f.field_type)?;
        }
        iprot.read_field_end()?;
    }
    iprot.read_struct_end()?;
    Ok(val)
}

fn encode_rpc_reply<O: TOutputProtocol>(
    oprot: &mut O,
    method: &str,
    seq_id: i32,
    reply: &RpcReply,
) -> anyhow::Result<()> {
    match reply {
        RpcReply::OpenSession(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::Status(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::I64(v) => write_i64_reply(oprot, method, seq_id, *v),
        RpcReply::GetTimeZone(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::ServerProperties(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::FetchResults(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::FetchMetadata(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::ExecuteStatement(r) => write_struct_reply(oprot, method, seq_id, r.as_ref()),
        RpcReply::ConnectionInfo(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::BackupConfiguration(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::Prepare(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::QueryTemplate(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::PipeTransfer(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::PipeSubscribe(r) => write_struct_reply(oprot, method, seq_id, r),
        RpcReply::AppException(msg) => write_application_exception(oprot, method, seq_id, msg),
    }
}

/// Spec-compliant Thrift Compact Protocol reader over [`Bytes`].
///
/// Works around an upstream `pilota 0.11.10` bug where `TCompactInputProtocol::read_struct_end`
/// and `TAsyncCompactProtocol::read_struct_end` fail to pop `read_field_id_stack`, corrupting
/// field-ID deltas for any field following a nested struct (e.g. `TsOpenSessionResp` and
/// `TsExecuteStatementResp` fields after `status: TsStatus`).
pub struct CompactInputProtocol<'a> {
    buf: &'a mut Bytes,
    last_field_id: i16,
    field_id_stack: Vec<i16>,
    pending_bool: Option<bool>,
}

impl<'a> CompactInputProtocol<'a> {
    pub fn new(buf: &'a mut Bytes) -> Self {
        Self {
            buf,
            last_field_id: 0,
            field_id_stack: Vec::with_capacity(16),
            pending_bool: None,
        }
    }

    fn read_u8_checked(&mut self) -> Result<u8, ThriftException> {
        if self.buf.is_empty() {
            return Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                "unexpected EOF in compact protocol",
            ));
        }
        let b = self.buf[0];
        let _ = self.buf.split_to(1);
        Ok(b)
    }

    fn read_uvarint64(&mut self) -> Result<u64, ThriftException> {
        let mut result = 0u64;
        let mut shift = 0u32;
        for _ in 0..10 {
            let b = self.read_u8_checked()?;
            result |= ((b & 0x7F) as u64) << shift;
            if (b & 0x80) == 0 {
                return Ok(result);
            }
            shift += 7;
        }
        Err(new_protocol_exception(
            ProtocolExceptionKind::InvalidData,
            "varint overflow in compact protocol",
        ))
    }

    fn read_uvarint32(&mut self) -> Result<u32, ThriftException> {
        let v = self.read_uvarint64()?;
        u32::try_from(v).map_err(|_| {
            new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                "u32 varint overflow in compact protocol",
            )
        })
    }

    fn read_exact_bytes(&mut self, len: usize) -> Result<Bytes, ThriftException> {
        if len > self.buf.len() {
            return Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!(
                    "compact protocol length {len} exceeds remaining {}",
                    self.buf.len()
                ),
            ));
        }
        Ok(self.buf.split_to(len))
    }

    fn compact_type_to_ttype(ct: u8) -> Result<TType, ThriftException> {
        match ct {
            0 => Ok(TType::Stop),
            1 | 2 => Ok(TType::Bool),
            3 => Ok(TType::I8),
            4 => Ok(TType::I16),
            5 => Ok(TType::I32),
            6 => Ok(TType::I64),
            7 => Ok(TType::Double),
            8 => Ok(TType::Binary),
            9 => Ok(TType::List),
            10 => Ok(TType::Set),
            11 => Ok(TType::Map),
            12 => Ok(TType::Struct),
            13 => Ok(TType::Uuid),
            other => Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!("unknown compact type {other}"),
            )),
        }
    }

    fn read_collection_header(&mut self) -> Result<(TType, usize), ThriftException> {
        let header = self.read_u8_checked()?;
        let size_nibble = (header & 0xF0) >> 4;
        let elem_type = Self::compact_type_to_ttype(header & 0x0F)?;
        let size = if size_nibble == 0x0F {
            self.read_uvarint32()? as usize
        } else {
            size_nibble as usize
        };
        Ok((elem_type, size))
    }
}

impl TLengthProtocol for CompactInputProtocol<'_> {
    fn message_begin_len(&mut self, _identifier: &TMessageIdentifier) -> usize {
        0
    }
    fn message_end_len(&mut self) -> usize {
        0
    }
    fn struct_begin_len(&mut self, _identifier: &TStructIdentifier) -> usize {
        0
    }
    fn struct_end_len(&mut self) -> usize {
        0
    }
    fn field_begin_len(&mut self, _field_type: TType, _id: Option<i16>) -> usize {
        0
    }
    fn field_end_len(&mut self) -> usize {
        0
    }
    fn field_stop_len(&mut self) -> usize {
        0
    }
    fn bool_len(&mut self, _b: bool) -> usize {
        0
    }
    fn bytes_len(&mut self, _b: &[u8]) -> usize {
        0
    }
    fn byte_len(&mut self, _b: u8) -> usize {
        0
    }
    fn uuid_len(&mut self, _u: [u8; 16]) -> usize {
        0
    }
    fn i8_len(&mut self, _i: i8) -> usize {
        0
    }
    fn i16_len(&mut self, _i: i16) -> usize {
        0
    }
    fn i32_len(&mut self, _i: i32) -> usize {
        0
    }
    fn i64_len(&mut self, _i: i64) -> usize {
        0
    }
    fn double_len(&mut self, _d: f64) -> usize {
        0
    }
    fn string_len(&mut self, _s: &str) -> usize {
        0
    }
    fn faststr_len(&mut self, _s: &FastStr) -> usize {
        0
    }
    fn list_begin_len(&mut self, _identifier: TListIdentifier) -> usize {
        0
    }
    fn list_end_len(&mut self) -> usize {
        0
    }
    fn set_begin_len(&mut self, _identifier: TSetIdentifier) -> usize {
        0
    }
    fn set_end_len(&mut self) -> usize {
        0
    }
    fn map_begin_len(&mut self, _identifier: TMapIdentifier) -> usize {
        0
    }
    fn map_end_len(&mut self) -> usize {
        0
    }
    fn bytes_vec_len(&mut self, _b: &[u8]) -> usize {
        0
    }
    fn zero_copy_len(&mut self) -> usize {
        0
    }
    fn reset(&mut self) {}
}

impl TInputProtocol for CompactInputProtocol<'_> {
    type Buf = Bytes;

    fn read_message_begin(&mut self) -> Result<TMessageIdentifier, ThriftException> {
        let proto_id = self.read_u8_checked()?;
        if proto_id != 0x82 {
            return Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!("invalid compact protocol id 0x{proto_id:02x}"),
            ));
        }
        let type_and_ver = self.read_u8_checked()?;
        if (type_and_ver & 0x1F) != 1 {
            return Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!("unsupported compact version {}", type_and_ver & 0x1F),
            ));
        }
        let msg_type = TMessageType::try_from(type_and_ver >> 5).map_err(|_| {
            new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!("invalid compact message type {}", type_and_ver >> 5),
            )
        })?;
        let seq = self.read_uvarint32()? as i32;
        let name = self.read_faststr()?;
        Ok(TMessageIdentifier::new(name, msg_type, seq))
    }

    fn read_message_end(&mut self) -> Result<(), ThriftException> {
        Ok(())
    }

    fn read_struct_begin(&mut self) -> Result<Option<TStructIdentifier>, ThriftException> {
        self.field_id_stack.push(self.last_field_id);
        self.last_field_id = 0;
        Ok(None)
    }

    fn read_struct_end(&mut self) -> Result<(), ThriftException> {
        self.last_field_id = self.field_id_stack.pop().unwrap_or(0);
        Ok(())
    }

    fn read_field_begin(&mut self) -> Result<TFieldIdentifier, ThriftException> {
        let byte = self.read_u8_checked()?;
        if byte == 0 {
            return Ok(TFieldIdentifier::new::<Option<&'static str>, Option<i16>>(
                None,
                TType::Stop,
                None,
            ));
        }
        let delta = (byte & 0xF0) >> 4;
        let ct = byte & 0x0F;
        let ftype = match ct {
            1 => {
                self.pending_bool = Some(true);
                TType::Bool
            }
            2 => {
                self.pending_bool = Some(false);
                TType::Bool
            }
            other => Self::compact_type_to_ttype(other)?,
        };
        if delta != 0 {
            self.last_field_id = self.last_field_id.wrapping_add(delta as i16);
        } else {
            self.last_field_id = self.read_i16()?;
        }
        Ok(TFieldIdentifier::new::<Option<&'static str>, i16>(
            None,
            ftype,
            self.last_field_id,
        ))
    }

    fn read_field_end(&mut self) -> Result<(), ThriftException> {
        Ok(())
    }

    fn read_bool(&mut self) -> Result<bool, ThriftException> {
        if let Some(b) = self.pending_bool.take() {
            return Ok(b);
        }
        match self.read_u8_checked()? {
            1 => Ok(true),
            0 | 2 => Ok(false),
            other => Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!("invalid compact bool byte {other}"),
            )),
        }
    }

    fn read_bytes(&mut self) -> Result<Bytes, ThriftException> {
        let len = self.read_uvarint32()? as usize;
        self.read_exact_bytes(len)
    }

    fn read_uuid(&mut self) -> Result<[u8; 16], ThriftException> {
        let b = self.read_exact_bytes(16)?;
        let mut out = [0u8; 16];
        out.copy_from_slice(&b);
        Ok(out)
    }

    fn read_i8(&mut self) -> Result<i8, ThriftException> {
        Ok(self.read_u8_checked()? as i8)
    }

    fn read_i16(&mut self) -> Result<i16, ThriftException> {
        let u = self.read_uvarint32()?;
        Ok(((u >> 1) as i16) ^ -((u & 1) as i16))
    }

    fn read_i32(&mut self) -> Result<i32, ThriftException> {
        let u = self.read_uvarint32()?;
        Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
    }

    fn read_i64(&mut self) -> Result<i64, ThriftException> {
        let u = self.read_uvarint64()?;
        Ok(((u >> 1) as i64) ^ -((u & 1) as i64))
    }

    fn read_double(&mut self) -> Result<f64, ThriftException> {
        let b = self.read_exact_bytes(8)?;
        let mut arr = [0u8; 8];
        arr.copy_from_slice(&b);
        Ok(f64::from_le_bytes(arr))
    }

    fn read_string(&mut self) -> Result<String, ThriftException> {
        let b = self.read_bytes()?;
        String::from_utf8(b.to_vec()).map_err(|e| {
            new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                format!("invalid UTF-8 string in compact protocol: {e}"),
            )
        })
    }

    fn read_faststr(&mut self) -> Result<FastStr, ThriftException> {
        let s = self.read_string()?;
        Ok(FastStr::from(s))
    }

    fn read_list_begin(&mut self) -> Result<TListIdentifier, ThriftException> {
        let (element_type, size) = self.read_collection_header()?;
        Ok(TListIdentifier { element_type, size })
    }

    fn read_list_end(&mut self) -> Result<(), ThriftException> {
        Ok(())
    }

    fn read_set_begin(&mut self) -> Result<TSetIdentifier, ThriftException> {
        let (element_type, size) = self.read_collection_header()?;
        Ok(TSetIdentifier { element_type, size })
    }

    fn read_set_end(&mut self) -> Result<(), ThriftException> {
        Ok(())
    }

    fn read_map_begin(&mut self) -> Result<TMapIdentifier, ThriftException> {
        let size = self.read_uvarint32()? as usize;
        if size == 0 {
            return Ok(TMapIdentifier::new(TType::Stop, TType::Stop, 0));
        }
        let kv = self.read_u8_checked()?;
        let key_type = Self::compact_type_to_ttype((kv & 0xF0) >> 4)?;
        let val_type = Self::compact_type_to_ttype(kv & 0x0F)?;
        Ok(TMapIdentifier::new(key_type, val_type, size))
    }

    fn read_map_end(&mut self) -> Result<(), ThriftException> {
        Ok(())
    }

    fn read_byte(&mut self) -> Result<u8, ThriftException> {
        self.read_u8_checked()
    }

    fn read_bytes_vec(&mut self) -> Result<Vec<u8>, ThriftException> {
        Ok(self.read_bytes()?.to_vec())
    }

    fn get_bytes(&mut self, ptr: Option<*const u8>, len: usize) -> Result<Bytes, ThriftException> {
        if ptr.is_some() {
            return Err(new_protocol_exception(
                ProtocolExceptionKind::InvalidData,
                "zero-copy raw pointer reads are not supported",
            ));
        }
        self.read_exact_bytes(len)
    }

    fn buf(&mut self) -> &mut Self::Buf {
        self.buf
    }

    fn skip_till_depth(&mut self, field_type: TType, depth: i8) -> Result<usize, ThriftException> {
        if depth <= 0 {
            return Err(new_protocol_exception(
                ProtocolExceptionKind::DepthLimit,
                "cannot parse past maximum recursion depth in compact protocol",
            ));
        }
        match field_type {
            TType::Bool => {
                let _ = self.read_bool()?;
            }
            TType::I8 => {
                let _ = self.read_i8()?;
            }
            TType::I16 => {
                let _ = self.read_i16()?;
            }
            TType::I32 => {
                let _ = self.read_i32()?;
            }
            TType::I64 => {
                let _ = self.read_i64()?;
            }
            TType::Double => {
                let _ = self.read_double()?;
            }
            TType::Binary => {
                let _ = self.read_bytes()?;
            }
            TType::Uuid => {
                let _ = self.read_uuid()?;
            }
            TType::Struct => {
                self.read_struct_begin()?;
                loop {
                    let f = self.read_field_begin()?;
                    if f.field_type == TType::Stop {
                        break;
                    }
                    self.skip_till_depth(f.field_type, depth - 1)?;
                    self.read_field_end()?;
                }
                self.read_struct_end()?;
            }
            TType::List => {
                let list_ident = self.read_list_begin()?;
                for _ in 0..list_ident.size {
                    self.skip_till_depth(list_ident.element_type, depth - 1)?;
                }
                self.read_list_end()?;
            }
            TType::Set => {
                let set_ident = self.read_set_begin()?;
                for _ in 0..set_ident.size {
                    self.skip_till_depth(set_ident.element_type, depth - 1)?;
                }
                self.read_set_end()?;
            }
            TType::Map => {
                let map_ident = self.read_map_begin()?;
                for _ in 0..map_ident.size {
                    self.skip_till_depth(map_ident.key_type, depth - 1)?;
                    self.skip_till_depth(map_ident.value_type, depth - 1)?;
                }
                self.read_map_end()?;
            }
            other => {
                return Err(new_protocol_exception(
                    ProtocolExceptionKind::InvalidData,
                    format!("cannot skip compact field type {other:?}"),
                ));
            }
        }
        Ok(0)
    }
}
