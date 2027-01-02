// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/rest/v1/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/rest/v2/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/rest/table/v1/

use std::sync::Arc;

use bytes::{BufMut, BytesMut};
use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_thrift::client::TsInsertTabletReq;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;

use crate::ainode_ops::{
    try_execute_ainode_sql_async, try_execute_standalone_show_cluster_with_ainode,
    try_execute_tree_inference_or_forecast_async,
};
use crate::auth::TablePrivilege;
use crate::auth::TreePrivilege;
use crate::catalog::normalize_ident;
use crate::cluster::execute_tree_insert_tablet_local;
use crate::cq::try_execute_cq_sql;
use crate::executor::execute_statement_with_forecast_backend;
use crate::ops_sql::try_execute_tree_ops_sql;
use crate::pipe_runtime::try_execute_pipe_sql;
use crate::rpc::ClientRpcServer;
use crate::session::{ClientSession, SqlDialect};
use crate::subscription_runtime::try_execute_subscription_sql;
use crate::tree_executor::{check_tree_ddl_or_dml_rbac, execute_tree_statement};
use crate::tree_write::execute_tree_ddl_or_insert_sql;
use crate::trigger_udf_runtime::try_execute_trigger_udf_sql;
use crate::tsblock::TsBlock;
use crate::write::handle_insert_tablet_rpc;

#[derive(Debug, Deserialize)]
struct SqlReq {
    sql: String,
    #[serde(default)]
    database: Option<String>,
    #[serde(default)]
    time_zone: Option<String>,
    #[serde(default)]
    time_format: Option<String>,
}

#[derive(Debug, Deserialize)]
struct TreeInsertTabletJson {
    device: String,
    timestamps: Vec<i64>,
    measurements: Vec<String>,
    data_types: Vec<String>,
    values: Vec<Vec<Value>>,
    #[serde(default)]
    is_aligned: bool,
}

#[derive(Debug, Deserialize)]
struct TableInsertTabletJson {
    database: String,
    table: String,
    timestamps: Vec<i64>,
    column_names: Vec<String>,
    #[serde(default, alias = "column_catogories")]
    column_categories: Vec<String>,
    data_types: Vec<String>,
    values: Vec<Vec<Value>>,
    #[serde(default)]
    time_zone: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GrafanaQueryReq {
    #[serde(default)]
    sql: Option<String>,
    #[serde(default)]
    expression: Vec<String>,
    #[serde(default)]
    prefix_path: Vec<String>,
    #[serde(default)]
    condition: Option<String>,
    #[serde(default)]
    control: Option<String>,
    #[serde(default)]
    start_time: Option<i64>,
    #[serde(default)]
    end_time: Option<i64>,
    #[serde(default)]
    time_zone: Option<String>,
    #[serde(default)]
    time_format: Option<String>,
}

#[derive(Debug, Deserialize)]
struct GrafanaVariablesReq {
    #[serde(default)]
    sql: Option<String>,
}

#[derive(Debug, Serialize)]
struct ExecutionStatusResp {
    code: i32,
    message: String,
}

/// Async HTTP/1.1 REST server implementing IoTDB OpenAPI `/ping`,
/// `/rest/v1/*`, `/rest/v2/*`, and `/rest/table/v1/*` endpoints.
pub struct RestServer {
    server: Arc<ClientRpcServer>,
    conn_semaphore: Arc<tokio::sync::Semaphore>,
}

impl RestServer {
    pub fn new(server: Arc<ClientRpcServer>) -> Self {
        let max_conns = server.max_connections().max(1);
        Self {
            server,
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_conns)),
        }
    }

    pub fn with_max_connections(server: Arc<ClientRpcServer>, max_connections: usize) -> Self {
        Self {
            server,
            conn_semaphore: Arc::new(tokio::sync::Semaphore::new(max_connections.max(1))),
        }
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        self.serve_with_tls(listener, None, shutdown).await
    }

    /// Serves OpenAPI REST over plain HTTP or HTTPS/mTLS when `tls` is `Some`.
    pub async fn serve_with_tls(
        self: Arc<Self>,
        listener: TcpListener,
        tls: Option<TlsAcceptor>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                accepted = listener.accept() => {
                    let (stream, _) = accepted?;
                    let Ok(permit) = Arc::clone(&self.conn_semaphore).try_acquire_owned() else {
                        drop(stream);
                        continue;
                    };
                    let this = Arc::clone(&self);
                    let tls_acc = tls.clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        match tls_acc {
                            Some(acceptor) => {
                                if let Ok(tls_stream) = acceptor.accept(stream).await {
                                    let _ = this.handle_conn(tls_stream).await;
                                }
                            }
                            None => {
                                let _ = this.handle_conn(stream).await;
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }

    async fn handle_conn<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        mut stream: S,
    ) -> anyhow::Result<()> {
        let mut raw = Vec::with_capacity(4096);
        let mut tmp = [0u8; 4096];
        let read_timeout = std::time::Duration::from_secs(30);
        const MAX_BODY_BYTES: usize = 16 * 1024 * 1024;
        const MAX_KEEP_ALIVE_REQS: usize = 1000;

        for _ in 0..MAX_KEEP_ALIVE_REQS {
            let header_end = loop {
                if let Some(pos) = find_subsequence(&raw, b"\r\n\r\n") {
                    break pos + 4;
                }
                if raw.len() > 1024 * 1024 {
                    let _ = stream.shutdown().await;
                    return Ok(());
                }
                let n = match tokio::time::timeout(read_timeout, stream.read(&mut tmp)).await {
                    Ok(Ok(n)) => n,
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => {
                        let _ = stream.shutdown().await;
                        return Ok(());
                    }
                };
                if n == 0 {
                    let _ = stream.shutdown().await;
                    return Ok(());
                }
                raw.extend_from_slice(&tmp[..n]);
            };

            let header_text = String::from_utf8_lossy(&raw[..header_end]).to_string();
            let mut lines = header_text.lines();
            let req_line = lines.next().unwrap_or("");
            let mut req_parts = req_line.split_whitespace();
            let method = req_parts.next().unwrap_or("GET").to_string();
            let path = req_parts.next().unwrap_or("/").to_string();
            let http_ver = req_parts.next().unwrap_or("HTTP/1.1");

            let mut content_len = 0usize;
            let mut is_chunked = false;
            let mut auth_header: Option<String> = None;
            let mut tz_header: Option<String> = None;
            let mut client_wants_close = http_ver.eq_ignore_ascii_case("HTTP/1.0");
            for line in lines {
                if let Some((k, v)) = line.split_once(':') {
                    let val = v.trim();
                    if k.eq_ignore_ascii_case("content-length") {
                        content_len = val.parse().unwrap_or(0);
                    } else if k.eq_ignore_ascii_case("transfer-encoding")
                        && val.to_ascii_lowercase().contains("chunked")
                    {
                        is_chunked = true;
                    } else if k.eq_ignore_ascii_case("authorization") {
                        auth_header = Some(val.to_string());
                    } else if k.eq_ignore_ascii_case("time-zone")
                        || k.eq_ignore_ascii_case("x-time-zone")
                    {
                        tz_header = Some(val.to_string());
                    } else if k.eq_ignore_ascii_case("connection") {
                        if val.eq_ignore_ascii_case("close") {
                            client_wants_close = true;
                        } else if val.eq_ignore_ascii_case("keep-alive") {
                            client_wants_close = false;
                        }
                    }
                }
            }

            if content_len > MAX_BODY_BYTES {
                let _ = stream.shutdown().await;
                return Ok(());
            }
            let _body_mem_guard = if content_len > 0 {
                match self.server.memory.try_reserve(content_len as u64) {
                    Ok(g) => Some(g),
                    Err(_) => {
                        let resp_body = serde_json::to_vec(&json!(ExecutionStatusResp {
                            code: TSStatusCode::MppMemoryNotEnough.code(),
                            message: "MemoryManager rejected REST request body".to_string(),
                        }))?;
                        let hdr = format!(
                            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            resp_body.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&resp_body).await;
                        let _ = stream.shutdown().await;
                        return Ok(());
                    }
                }
            } else {
                None
            };

            let (body_vec, consumed_bytes) = if is_chunked {
                loop {
                    if let Some((decoded, consumed)) = try_decode_chunked(&raw[header_end..]) {
                        break (decoded, header_end + consumed);
                    }
                    if raw.len() > header_end + MAX_BODY_BYTES {
                        let _ = stream.shutdown().await;
                        return Ok(());
                    }
                    let n = match tokio::time::timeout(read_timeout, stream.read(&mut tmp)).await {
                        Ok(Ok(n)) if n > 0 => n,
                        _ => {
                            let _ = stream.shutdown().await;
                            return Ok(());
                        }
                    };
                    raw.extend_from_slice(&tmp[..n]);
                }
            } else {
                while raw.len() < header_end + content_len {
                    let n = match tokio::time::timeout(read_timeout, stream.read(&mut tmp)).await {
                        Ok(Ok(n)) if n > 0 => n,
                        _ => break,
                    };
                    raw.extend_from_slice(&tmp[..n]);
                }
                let end = (header_end + content_len).min(raw.len());
                (raw[header_end..end].to_vec(), end)
            };

            // Retain any pipelined / next-request bytes in `raw`.
            raw.drain(..consumed_bytes);
            let _chunked_mem_guard = if is_chunked && !body_vec.is_empty() {
                match self.server.memory.try_reserve(body_vec.len() as u64) {
                    Ok(g) => Some(g),
                    Err(_) => {
                        let resp_body = serde_json::to_vec(&json!(ExecutionStatusResp {
                            code: TSStatusCode::MppMemoryNotEnough.code(),
                            message: "MemoryManager rejected chunked REST request body".to_string(),
                        }))?;
                        let hdr = format!(
                            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            resp_body.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&resp_body).await;
                        let _ = stream.shutdown().await;
                        return Ok(());
                    }
                }
            } else {
                None
            };

            let (status_code, status_text, resp_json) = self
                .dispatch(
                    &method,
                    &path,
                    auth_header.as_deref(),
                    tz_header.as_deref(),
                    &body_vec,
                )
                .await;
            let resp_body = serde_json::to_vec(&resp_json)?;
            let conn_hdr = if client_wants_close {
                "close"
            } else {
                "keep-alive"
            };
            let header = format!(
                "HTTP/1.1 {status_code} {status_text}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: {conn_hdr}\r\nKeep-Alive: timeout=30, max={MAX_KEEP_ALIVE_REQS}\r\n\r\n",
                resp_body.len()
            );
            stream.write_all(header.as_bytes()).await?;
            stream.write_all(&resp_body).await?;
            stream.flush().await?;

            if client_wants_close {
                break;
            }
        }
        let _ = stream.shutdown().await;
        Ok(())
    }

    async fn dispatch(
        &self,
        method: &str,
        raw_path: &str,
        auth_header: Option<&str>,
        tz_header: Option<&str>,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        self.server
            .rest_requests_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let (path, query_str) = match raw_path.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (raw_path, None),
        };
        if method == "GET" && path == "/ping" {
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "SUCCESS_STATUS".to_string(),
                }),
            );
        }

        // Verify HTTP Basic Authentication for all non-ping endpoints.
        let (username, password) = match parse_basic_auth(auth_header) {
            Some(pair) => pair,
            None => {
                self.server.audit.record(
                    "anonymous",
                    "REST_AUTH",
                    path,
                    TSStatusCode::WrongLoginPassword,
                );
                return (
                    401,
                    "Unauthorized",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::WrongLoginPassword.code(),
                        message: "Missing or invalid Authorization header".to_string(),
                    }),
                );
            }
        };
        if let Err(e) = self
            .server
            .auth
            .authenticate_async(username.clone(), password.clone())
            .await
        {
            self.server
                .audit
                .record(&username, "REST_AUTH", path, e.status_code());
            return (
                401,
                "Unauthorized",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            );
        }

        let t0 = std::time::Instant::now();
        match (method, path) {
            ("POST", "/rest/v1/nonQuery") | ("POST", "/rest/v2/nonQuery") => {
                let r = self.handle_tree_non_query(&username, body).await;
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/v1/query") | ("POST", "/rest/v2/query") => {
                let r = self.handle_tree_query(&username, tz_header, body).await;
                self.server.query_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/v1/insertTablet") | ("POST", "/rest/v2/insertTablet") => {
                let r = self.handle_tree_insert_tablet(&username, body).await;
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/table/v1/insertTablet") => {
                let r = self
                    .handle_table_insert_tablet(&username, tz_header, body)
                    .await;
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/table/v1/nonQuery") => {
                let r = self
                    .handle_table_sql(&username, &password, tz_header, body, false)
                    .await;
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/table/v1/query") => {
                let r = self
                    .handle_table_sql(&username, &password, tz_header, body, true)
                    .await;
                self.server.query_latency.observe(t0.elapsed());
                r
            }
            ("GET", "/grafana/v2/login") | ("GET", "/rest/v2/grafana/login") => (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "SUCCESS_STATUS".to_string(),
                }),
            ),
            ("GET", "/rest/v2/grafana/variables")
            | ("POST", "/rest/v2/grafana/variables")
            | ("POST", "/grafana/v2/variable") => {
                let r = self
                    .handle_grafana_variables(&username, tz_header, query_str, body)
                    .await;
                self.server.query_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/v2/grafana/query") | ("POST", "/grafana/v2/query/expression") => {
                let r = self.handle_grafana_query(&username, tz_header, body).await;
                self.server.query_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/grafana/v2/node") => {
                let r = self.handle_grafana_node(&username, body);
                self.server.query_latency.observe(t0.elapsed());
                r
            }
            _ => (
                404,
                "Not Found",
                json!(ExecutionStatusResp {
                    code: TSStatusCode::UnsupportedOperation.code(),
                    message: format!("unknown REST endpoint {method} {path}"),
                }),
            ),
        }
    }

    async fn handle_tree_non_query(
        &self,
        username: &str,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        let req: SqlReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON: {e}"),
                    }),
                );
            }
        };
        let upper_trimmed = req
            .sql
            .trim()
            .trim_end_matches(';')
            .trim()
            .to_ascii_uppercase();
        if upper_trimmed == "LOAD CONFIGURATION" || upper_trimmed.starts_with("LOAD CONFIGURATION ")
        {
            let resp = self.server.handle_load_configuration(username, &req.sql);
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "EXECUTE_STATEMENT_SUCCESS".to_string());
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: resp.status.code,
                    message: msg,
                }),
            );
        }
        if let Some(resp) = try_execute_ainode_sql_async(&self.server, &req.sql, username, false)
            .await
            .or_else(|| {
                try_execute_pipe_sql(&self.server, Some(&self.server), &req.sql, username, false)
            })
            .or_else(|| try_execute_subscription_sql(&self.server, &req.sql, username, false))
            .or_else(|| try_execute_trigger_udf_sql(&self.server, &req.sql, username, false))
            .or_else(|| try_execute_cq_sql(&self.server, &req.sql, username, false))
            .or_else(|| {
                match try_execute_tree_ops_sql(
                    &req.sql,
                    username,
                    &self.server.auth,
                    &self.server.tree_schema,
                    &self.server.storage,
                    &self.server.tree_write_config,
                ) {
                    Ok(opt) => {
                        if opt.is_some() {
                            self.server.tree_last_cache.invalidate_prefix("root.");
                        }
                        opt
                    }
                    Err(e) => Some(iotdb_thrift::client::TsExecuteStatementResp {
                        status: iotdb_thrift::common::TsStatus {
                            code: e.status_code().code(),
                            message: Some(iotdb_thrift::pilota::FastStr::from(e.to_string())),
                            ..Default::default()
                        },
                        ..Default::default()
                    }),
                }
            })
        {
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| {
                    if resp.status.code == TSStatusCode::SuccessStatus.code() {
                        "EXECUTE_STATEMENT_SUCCESS".to_string()
                    } else {
                        "ERROR".to_string()
                    }
                });
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: resp.status.code,
                    message: msg,
                }),
            );
        }
        if let Err(e) = check_tree_ddl_or_dml_rbac(&self.server.auth, username, &req.sql) {
            self.server
                .audit
                .record(username, "REST_TREE_NONQUERY", &req.sql, e.status_code());
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            );
        }
        let cluster_rt = self.server.cluster.read().clone();
        let res = match cluster_rt {
            Some(rt) => {
                rt.execute_tree_non_query_as_user(&self.server, username, &req.sql)
                    .await
            }
            None => execute_tree_ddl_or_insert_sql(
                &req.sql,
                &self.server.tree_schema,
                &self.server.storage,
                &self.server.tree_write_config,
            ),
        };
        match res {
            Ok(()) => {
                self.server.tree_last_cache.invalidate_prefix("root.");
                (
                    200,
                    "OK",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: "EXECUTE_STATEMENT_SUCCESS".to_string(),
                    }),
                )
            }
            Err(e) => (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            ),
        }
    }

    async fn handle_tree_query(
        &self,
        username: &str,
        tz_header: Option<&str>,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        let req: SqlReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON: {e}"),
                    }),
                );
            }
        };
        let (zone_id, offset_secs) = match resolve_timezone(req.time_zone.as_deref(), tz_header) {
            Ok(pair) => pair,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        let iso_time = req.time_format.as_deref().is_some_and(|f| {
            f.eq_ignore_ascii_case("iso8601") || f.eq_ignore_ascii_case("rfc3339")
        });
        self.execute_tree_query_sql(username, &req.sql, &zone_id, offset_secs, iso_time)
            .await
    }

    async fn execute_tree_query_sql(
        &self,
        username: &str,
        sql: &str,
        zone_id: &str,
        offset_secs: i32,
        iso_time: bool,
    ) -> (u16, &'static str, Value) {
        if let Some(resp) = try_execute_ainode_sql_async(&self.server, sql, username, false)
            .await
            .or_else(|| {
                try_execute_pipe_sql(&self.server, Some(&self.server), sql, username, false)
            })
            .or_else(|| try_execute_subscription_sql(&self.server, sql, username, false))
            .or_else(|| try_execute_trigger_udf_sql(&self.server, sql, username, false))
            .or_else(|| try_execute_cq_sql(&self.server, sql, username, false))
        {
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "OK".to_string());
            let cols: Vec<String> = resp
                .columns
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.to_string())
                .collect();
            let frames: Vec<Vec<u8>> = resp
                .query_result
                .unwrap_or_default()
                .into_iter()
                .map(|b| b.to_vec())
                .collect();
            return Self::render_tree_frames_resp(
                resp.status.code,
                &msg,
                cols,
                resp.ignore_time_stamp.unwrap_or(true),
                frames,
                offset_secs,
                iso_time,
            );
        }
        if let Some(resp) =
            try_execute_standalone_show_cluster_with_ainode(&self.server, sql, username, false)
        {
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "OK".to_string());
            let cols: Vec<String> = resp
                .columns
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.to_string())
                .collect();
            let frames: Vec<Vec<u8>> = resp
                .query_result
                .unwrap_or_default()
                .into_iter()
                .map(|b| b.to_vec())
                .collect();
            return Self::render_tree_frames_resp(
                resp.status.code,
                &msg,
                cols,
                resp.ignore_time_stamp.unwrap_or(true),
                frames,
                offset_secs,
                iso_time,
            );
        }
        let tree_sess = ClientSession {
            session_id: 0,
            username: username.to_string(),
            zone_id: zone_id.to_string(),
            database: None,
            sql_dialect: SqlDialect::Tree,
            statement_ids: Default::default(),
        };
        if let Some(resp) =
            try_execute_tree_inference_or_forecast_async(&self.server, sql, &tree_sess).await
        {
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "OK".to_string());
            let cols: Vec<String> = resp
                .columns
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.to_string())
                .collect();
            let frames: Vec<Vec<u8>> = resp
                .query_result
                .unwrap_or_default()
                .into_iter()
                .map(|b| b.to_vec())
                .collect();
            return Self::render_tree_frames_resp(
                resp.status.code,
                &msg,
                cols,
                resp.ignore_time_stamp.unwrap_or(false),
                frames,
                offset_secs,
                iso_time,
            );
        }
        let cluster_rt = self.server.cluster.read().clone();
        if let Some(rt) = cluster_rt {
            if !sql
                .trim()
                .trim_end_matches(';')
                .trim()
                .eq_ignore_ascii_case("SHOW TIMEZONE")
            {
                let r = rt.execute_tree_query(&self.server, sql, username).await;
                return Self::render_tree_frames_resp(
                    r.code,
                    &r.message,
                    r.columns,
                    r.ignore_time_stamp,
                    r.tsblock_frames,
                    offset_secs,
                    iso_time,
                );
            }
        }

        let sess = ClientSession {
            session_id: 0,
            username: username.to_string(),
            zone_id: zone_id.to_string(),
            database: None,
            sql_dialect: SqlDialect::Tree,
            statement_ids: Default::default(),
        };
        let resp = execute_tree_statement(
            sql,
            &sess,
            &self.server.auth,
            &self.server.tree_schema,
            &self.server.storage,
            &self.server.tree_write_config,
            &self.server.tree_last_cache,
        );
        let msg = resp
            .status
            .message
            .map(|m| m.to_string())
            .unwrap_or_else(|| "ERROR".to_string());
        let cols: Vec<String> = resp
            .columns
            .unwrap_or_default()
            .into_iter()
            .map(|c| c.to_string())
            .collect();
        let frames: Vec<Vec<u8>> = resp
            .query_result
            .unwrap_or_default()
            .into_iter()
            .map(|b| b.to_vec())
            .collect();
        Self::render_tree_frames_resp(
            resp.status.code,
            &msg,
            cols,
            resp.ignore_time_stamp.unwrap_or(false),
            frames,
            offset_secs,
            iso_time,
        )
    }

    fn render_tree_frames_resp(
        code: i32,
        message: &str,
        expressions: Vec<String>,
        ignore_time_stamp: bool,
        frames: Vec<Vec<u8>>,
        offset_secs: i32,
        iso_time: bool,
    ) -> (u16, &'static str, Value) {
        if code != TSStatusCode::SuccessStatus.code() {
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code,
                    message: message.to_string(),
                }),
            );
        }
        let mut timestamps: Vec<i64> = Vec::new();
        let mut values: Vec<Vec<Value>> = vec![Vec::new(); expressions.len()];
        for raw in frames {
            if let Ok(blk) = TsBlock::deserialize_from_bytes(&raw) {
                if !ignore_time_stamp {
                    timestamps.extend_from_slice(&blk.times);
                }
                for (c_idx, col) in blk.columns.iter().enumerate() {
                    if let Some(dst) = values.get_mut(c_idx) {
                        dst.extend(col.values.iter().map(opt_ts_value_to_json));
                    }
                }
            }
        }
        let ts_json = if iso_time {
            Value::Array(
                timestamps
                    .iter()
                    .map(|&t| Value::String(format_epoch_ms_iso8601(t, offset_secs)))
                    .collect(),
            )
        } else {
            json!(timestamps)
        };
        (
            200,
            "OK",
            json!({
                "expressions": expressions,
                "timestamps": ts_json,
                "values": values,
            }),
        )
    }

    async fn handle_tree_insert_tablet(
        &self,
        username: &str,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        let req: TreeInsertTabletJson = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON: {e}"),
                    }),
                );
            }
        };
        let dev_path = match PartialPath::parse(&req.device) {
            Ok(p) => p,
            Err(e) => {
                return (
                    200,
                    "OK",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        if let Err(e) =
            self.server
                .auth
                .check_tree_privilege(username, &dev_path, TreePrivilege::WriteData)
        {
            self.server.audit.record(
                username,
                "REST_TREE_INSERT_TABLET",
                &req.device,
                e.status_code(),
            );
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            );
        }
        self.server.tree_last_cache.invalidate_prefix(&req.device);
        let cluster_rt = self.server.cluster.read().clone();
        let res = match cluster_rt {
            Some(rt) => {
                rt.execute_insert_tablet(
                    &self.server,
                    req.device,
                    req.timestamps,
                    req.measurements,
                    req.data_types,
                    req.values,
                    req.is_aligned,
                )
                .await
            }
            None => execute_tree_insert_tablet_local(
                &req.device,
                &req.timestamps,
                &req.measurements,
                &req.data_types,
                &req.values,
                req.is_aligned,
                &self.server.tree_schema,
                &self.server.storage,
                &self.server.tree_write_config,
            ),
        };
        match res {
            Ok(()) => {
                self.server.tree_last_cache.invalidate_prefix("root.");
                (
                    200,
                    "OK",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: "EXECUTE_STATEMENT_SUCCESS".to_string(),
                    }),
                )
            }
            Err(e) => (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            ),
        }
    }

    async fn handle_table_insert_tablet(
        &self,
        username: &str,
        tz_header: Option<&str>,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        let req: TableInsertTabletJson = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON: {e}"),
                    }),
                );
            }
        };
        let (zone_id, _) = match resolve_timezone(req.time_zone.as_deref(), tz_header) {
            Ok(pair) => pair,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        let db_norm = normalize_ident(&req.database);
        let tbl_norm = normalize_ident(&req.table);
        if let Err(e) = self.server.auth.check_table_privilege(
            username,
            &db_norm,
            Some(&tbl_norm),
            TablePrivilege::Insert,
        ) {
            self.server.audit.record(
                username,
                "TABLE_AUTH_DENIED",
                &format!("REST insertTablet {db_norm}.{tbl_norm}"),
                e.status_code(),
            );
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            );
        }

        let thrift_req = match build_table_thrift_tablet_req(&req) {
            Ok(r) => r,
            Err(e) => {
                return (
                    200,
                    "OK",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        let sess = ClientSession {
            session_id: 0,
            username: username.to_string(),
            zone_id,
            database: Some(db_norm),
            sql_dialect: SqlDialect::Table,
            statement_ids: Default::default(),
        };
        let cluster_rt = self.server.cluster.read().clone();
        let res = match cluster_rt {
            Some(rt) => {
                rt.execute_thrift_insert_tablet(&self.server, &thrift_req, &sess)
                    .await
            }
            None => handle_insert_tablet_rpc(
                &thrift_req,
                &sess,
                &self.server.catalog,
                &self.server.storage,
            ),
        };
        match res {
            Ok(()) => {
                self.server.tree_last_cache.invalidate_prefix("root.");
                (
                    200,
                    "OK",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: "EXECUTE_STATEMENT_SUCCESS".to_string(),
                    }),
                )
            }
            Err(e) => (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: e.status_code().code(),
                    message: e.to_string(),
                }),
            ),
        }
    }

    async fn handle_grafana_variables(
        &self,
        username: &str,
        tz_header: Option<&str>,
        query_str: Option<&str>,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        let sql_from_body = if !body.is_empty() {
            serde_json::from_slice::<GrafanaVariablesReq>(body)
                .ok()
                .and_then(|r| r.sql)
        } else {
            None
        };
        let sql_from_qs = query_str.and_then(|qs| {
            qs.split('&').find_map(|pair| {
                let (k, v) = pair.split_once('=')?;
                if k.eq_ignore_ascii_case("sql") {
                    Some(percent_decode(v))
                } else {
                    None
                }
            })
        });
        let sql = sql_from_body
            .or(sql_from_qs)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "SHOW DATABASES".to_string());

        let (zone_id, offset_secs) = match resolve_timezone(None, tz_header) {
            Ok(pair) => pair,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        let (st, text, val) = self
            .execute_tree_query_sql(username, &sql, &zone_id, offset_secs, false)
            .await;
        if val.get("code").is_some() {
            return (st, text, val);
        }
        let mut vars: Vec<Value> = Vec::new();
        if let Some(first_col) = val
            .get("values")
            .and_then(|v| v.as_array())
            .and_then(|cols| cols.first())
            .and_then(|c| c.as_array())
        {
            for item in first_col {
                if !item.is_null() {
                    vars.push(item.clone());
                }
            }
        }
        (200, "OK", Value::Array(vars))
    }

    async fn handle_grafana_query(
        &self,
        username: &str,
        tz_header: Option<&str>,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        let req: GrafanaQueryReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON: {e}"),
                    }),
                );
            }
        };
        let (zone_id, offset_secs) = match resolve_timezone(req.time_zone.as_deref(), tz_header) {
            Ok(pair) => pair,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        let iso_time = req.time_format.as_deref().is_some_and(|f| {
            f.eq_ignore_ascii_case("iso8601") || f.eq_ignore_ascii_case("rfc3339")
        });

        let sql = if let Some(raw_sql) = req.sql.filter(|s| !s.trim().is_empty()) {
            raw_sql
        } else {
            if req.expression.is_empty() || req.prefix_path.is_empty() {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message:
                            "Grafana query requires either 'sql' or 'expression' + 'prefix_path'"
                                .to_string(),
                    }),
                );
            }
            let exprs = req.expression.join(", ");
            let froms = req.prefix_path.join(", ");
            let mut where_parts = Vec::new();
            if let Some(st) = req.start_time {
                where_parts.push(format!("time >= {st}"));
            }
            if let Some(et) = req.end_time {
                where_parts.push(format!("time <= {et}"));
            }
            if let Some(cond) = req
                .condition
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                where_parts.push(format!("({cond})"));
            }
            let mut s = format!("SELECT {exprs} FROM {froms}");
            if !where_parts.is_empty() {
                s.push_str(&format!(" WHERE {}", where_parts.join(" AND ")));
            }
            if let Some(ctrl) = req
                .control
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                s.push(' ');
                s.push_str(ctrl);
            }
            s
        };

        self.execute_tree_query_sql(username, &sql, &zone_id, offset_secs, iso_time)
            .await
    }

    fn handle_grafana_node(&self, username: &str, body: &[u8]) -> (u16, &'static str, Value) {
        let segs: Vec<String> = match serde_json::from_slice(body) {
            Ok(v) => v,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON array of path segments: {e}"),
                    }),
                );
            }
        };
        let prefix = if segs.is_empty() {
            "root".to_string()
        } else {
            segs.join(".")
        };
        let pat_str = format!("{prefix}.*");
        let Ok(pat) = PartialPath::parse(&pat_str) else {
            return (200, "OK", json!([]));
        };
        let subtree_pat =
            PartialPath::parse(&format!("{prefix}.**")).unwrap_or_else(|_| pat.clone());
        let is_super = username == crate::auth::SUPER_USER;
        let has_subtree_perm = is_super
            || self
                .server
                .auth
                .check_tree_privilege(username, &subtree_pat, TreePrivilege::ReadSchema)
                .is_ok();
        let mut children = std::collections::BTreeSet::new();
        let depth = prefix.split('.').count();
        let all_series = self
            .server
            .tree_schema
            .show_timeseries(&subtree_pat, false, None)
            .unwrap_or_default();
        let mut any_authorized = has_subtree_perm;
        for ts in all_series {
            let allowed = has_subtree_perm
                || PartialPath::parse(&ts.full_path).is_ok_and(|p| {
                    self.server
                        .auth
                        .check_tree_privilege(username, &p, TreePrivilege::ReadSchema)
                        .is_ok()
                });
            if !allowed {
                continue;
            }
            any_authorized = true;
            if let Some(node) = ts.full_path.split('.').nth(depth) {
                children.insert(node.to_string());
            }
        }
        if !any_authorized {
            self.server.audit.record(
                username,
                "REST_GRAFANA_NODE",
                &prefix,
                TSStatusCode::NoPermission,
            );
            return (
                403,
                "Forbidden",
                json!(ExecutionStatusResp {
                    code: TSStatusCode::NoPermission.code(),
                    message: format!("No permissions for ReadSchema on {prefix}.**"),
                }),
            );
        }
        let arr: Vec<Value> = children.into_iter().map(Value::String).collect();
        (200, "OK", Value::Array(arr))
    }

    async fn handle_table_sql(
        &self,
        username: &str,
        password: &str,
        tz_header: Option<&str>,
        body: &[u8],
        is_query: bool,
    ) -> (u16, &'static str, Value) {
        let req: SqlReq = match serde_json::from_slice(body) {
            Ok(r) => r,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: TSStatusCode::IllegalParameter.code(),
                        message: format!("invalid JSON: {e}"),
                    }),
                );
            }
        };
        let (zone_id, offset_secs) = match resolve_timezone(req.time_zone.as_deref(), tz_header) {
            Ok(pair) => pair,
            Err(e) => {
                return (
                    400,
                    "Bad Request",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        };
        let iso_time = req.time_format.as_deref().is_some_and(|f| {
            f.eq_ignore_ascii_case("iso8601") || f.eq_ignore_ascii_case("rfc3339")
        });
        let _ = password;
        let upper_trimmed = req
            .sql
            .trim()
            .trim_end_matches(';')
            .trim()
            .to_ascii_uppercase();
        let resp = if upper_trimmed == "LOAD CONFIGURATION"
            || upper_trimmed.starts_with("LOAD CONFIGURATION ")
        {
            self.server.handle_load_configuration(username, &req.sql)
        } else if let Some(ai_resp) =
            try_execute_ainode_sql_async(&self.server, &req.sql, username, true).await
        {
            ai_resp
        } else if let Some(pipe_resp) =
            try_execute_pipe_sql(&self.server, Some(&self.server), &req.sql, username, true)
                .or_else(|| try_execute_subscription_sql(&self.server, &req.sql, username, true))
                .or_else(|| try_execute_trigger_udf_sql(&self.server, &req.sql, username, true))
                .or_else(|| try_execute_cq_sql(&self.server, &req.sql, username, true))
        {
            pipe_resp
        } else if let Some(sc_resp) =
            try_execute_standalone_show_cluster_with_ainode(&self.server, &req.sql, username, true)
        {
            sc_resp
        } else {
            let cluster_rt = self.server.cluster.read().clone();
            if let Some(rt) = cluster_rt {
                if req
                    .sql
                    .trim()
                    .trim_end_matches(';')
                    .trim()
                    .eq_ignore_ascii_case("SHOW TIMEZONE")
                {
                    let session_id = self.server.sessions.create_authenticated_session(
                        username,
                        &zone_id,
                        SqlDialect::Table,
                        req.database.clone(),
                    );
                    let r = execute_statement_with_forecast_backend(
                        &req.sql,
                        session_id,
                        1,
                        &self.server.sessions,
                        &self.server.catalog,
                        &self.server.storage,
                        Some(&self.server.auth),
                        Some(&self.server.audit),
                        Some(self.server.forecast_backend()),
                    );
                    let _ = self.server.sessions.close_session(session_id);
                    r
                } else {
                    rt.execute_table_sql(
                        &self.server,
                        &req.sql,
                        username,
                        req.database.clone(),
                        None,
                        1,
                    )
                    .await
                }
            } else {
                let session_id = self.server.sessions.create_authenticated_session(
                    username,
                    &zone_id,
                    SqlDialect::Table,
                    req.database.clone(),
                );
                let stmt_id = self
                    .server
                    .sessions
                    .request_statement_id(session_id)
                    .unwrap_or(1);
                let resp = execute_statement_with_forecast_backend(
                    &req.sql,
                    session_id,
                    stmt_id,
                    &self.server.sessions,
                    &self.server.catalog,
                    &self.server.storage,
                    Some(&self.server.auth),
                    Some(&self.server.audit),
                    Some(self.server.forecast_backend()),
                );
                let _ = self.server.sessions.close_session(session_id);
                resp
            }
        };

        if resp.status.code != TSStatusCode::SuccessStatus.code() {
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: resp.status.code,
                    message: resp
                        .status
                        .message
                        .map(|s| s.to_string())
                        .unwrap_or_default(),
                }),
            );
        }

        if !is_query {
            return (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "EXECUTE_STATEMENT_SUCCESS".to_string(),
                }),
            );
        }

        let col_names: Vec<String> = resp
            .columns
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.to_string())
            .collect();
        let data_types: Vec<String> = resp
            .data_type_list
            .unwrap_or_default()
            .into_iter()
            .map(|s| s.to_string())
            .collect();
        let mut dataset: Vec<Vec<Value>> = Vec::new();
        if let Some(blocks) = resp.query_result {
            for raw_blk in blocks {
                if let Ok(blk) = TsBlock::deserialize_from_bytes(raw_blk.as_ref()) {
                    for r in 0..blk.position_count() {
                        let mut row = Vec::with_capacity(blk.columns.len());
                        for c in &blk.columns {
                            let val = if iso_time && c.data_type == TSDataType::Timestamp {
                                match c.values[r] {
                                    Some(TsValue::Timestamp(ms) | TsValue::Int64(ms)) => {
                                        Value::String(format_epoch_ms_iso8601(ms, offset_secs))
                                    }
                                    _ => opt_ts_value_to_json(&c.values[r]),
                                }
                            } else {
                                opt_ts_value_to_json(&c.values[r])
                            };
                            row.push(val);
                        }
                        dataset.push(row);
                    }
                }
            }
        }
        (
            200,
            "OK",
            json!({
                "column_names": col_names,
                "data_types": data_types,
                "dataset": dataset,
            }),
        )
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

fn parse_basic_auth(header: Option<&str>) -> Option<(String, String)> {
    let h = header?;
    let b64 = h
        .strip_prefix("Basic ")
        .or_else(|| h.strip_prefix("basic "))?
        .trim();
    let decoded = decode_base64(b64)?;
    let s = String::from_utf8(decoded).ok()?;
    let (u, p) = s.split_once(':')?;
    Some((u.to_string(), p.to_string()))
}

fn decode_base64(input: &str) -> Option<Vec<u8>> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for b in input.bytes() {
        if b == b'=' || b.is_ascii_whitespace() {
            continue;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return None,
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Some(out)
}

fn opt_ts_value_to_json(v: &Option<TsValue>) -> Value {
    match v {
        None => Value::Null,
        Some(TsValue::Boolean(b)) => json!(b),
        Some(TsValue::Int32(i)) | Some(TsValue::Date(i)) => json!(i),
        Some(TsValue::Int64(i)) | Some(TsValue::Timestamp(i)) => json!(i),
        Some(TsValue::Float(f)) => json!(f),
        Some(TsValue::Double(d)) => json!(d),
        Some(TsValue::Text(b)) | Some(TsValue::String(b)) | Some(TsValue::Blob(b)) => {
            json!(String::from_utf8_lossy(b.values()).to_string())
        }
    }
}

/// Decodes an HTTP/1.1 `Transfer-Encoding: chunked` body if complete, returning
/// `Some((decoded_body, total_consumed_bytes))`.
fn try_decode_chunked(buf: &[u8]) -> Option<(Vec<u8>, usize)> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let rel_crlf = find_subsequence(&buf[pos..], b"\r\n")?;
        let size_line = std::str::from_utf8(&buf[pos..pos + rel_crlf]).ok()?;
        let hex_part = size_line.split(';').next()?.trim();
        let chunk_len = usize::from_str_radix(hex_part, 16).ok()?;
        pos += rel_crlf + 2;
        if chunk_len == 0 {
            if buf.len() < pos + 2 {
                return None;
            }
            return Some((out, pos + 2));
        }
        if buf.len() < pos + chunk_len + 2 {
            return None;
        }
        out.extend_from_slice(&buf[pos..pos + chunk_len]);
        pos += chunk_len + 2;
    }
}

fn resolve_timezone(body_tz: Option<&str>, header_tz: Option<&str>) -> Result<(String, i32)> {
    let raw = body_tz
        .or(header_tz)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("UTC");
    let offset = parse_timezone_offset_secs(raw).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid time_zone '{raw}'"),
        )
    })?;
    Ok((raw.to_string(), offset))
}

fn parse_timezone_offset_secs(tz: &str) -> Option<i32> {
    let s = tz.trim();
    if s.eq_ignore_ascii_case("UTC") || s.eq_ignore_ascii_case("GMT") || s.eq_ignore_ascii_case("Z")
    {
        return Some(0);
    }
    if let Some(rest) = s
        .strip_prefix("UTC")
        .or_else(|| s.strip_prefix("GMT"))
        .or_else(|| s.strip_prefix("utc"))
        .or_else(|| s.strip_prefix("gmt"))
    {
        return parse_timezone_offset_secs(rest);
    }
    if s.starts_with('+') || s.starts_with('-') {
        let sign = if s.starts_with('-') { -1 } else { 1 };
        let body = &s[1..];
        let (h, m) = if let Some((hs, ms)) = body.split_once(':') {
            (hs.parse::<i32>().ok()?, ms.parse::<i32>().ok()?)
        } else if body.len() == 4 {
            (
                body[..2].parse::<i32>().ok()?,
                body[2..].parse::<i32>().ok()?,
            )
        } else if body.len() == 1 || body.len() == 2 {
            (body.parse::<i32>().ok()?, 0)
        } else {
            return None;
        };
        if (0..=18).contains(&h) && (0..=59).contains(&m) {
            return Some(sign * (h * 3600 + m * 60));
        }
        return None;
    }
    match s {
        "Asia/Shanghai" | "Asia/Taipei" | "Asia/Hong_Kong" | "Asia/Singapore"
        | "Asia/Chongqing" | "PRC" => Some(8 * 3600),
        "Asia/Tokyo" | "Asia/Seoul" => Some(9 * 3600),
        "Asia/Kolkata" | "Asia/Calcutta" => Some(5 * 3600 + 30 * 60),
        "Asia/Bangkok" | "Asia/Jakarta" => Some(7 * 3600),
        "Europe/London" => Some(0),
        "Europe/Berlin" | "Europe/Paris" | "Europe/Amsterdam" | "Europe/Zurich" => Some(3600),
        "Europe/Moscow" => Some(3 * 3600),
        "America/New_York" => Some(-5 * 3600),
        "America/Chicago" => Some(-6 * 3600),
        "America/Denver" => Some(-7 * 3600),
        "America/Los_Angeles" => Some(-8 * 3600),
        "Australia/Sydney" => Some(10 * 3600),
        _ => None,
    }
}

/// Formats `epoch_ms` in ISO-8601 with the given UTC offset (e.g. `1970-01-01T08:00:01.000+08:00`).
fn format_epoch_ms_iso8601(epoch_ms: i64, offset_secs: i32) -> String {
    let shifted_ms = epoch_ms.saturating_add((offset_secs as i64) * 1000);
    let secs = shifted_ms.div_euclid(1000);
    let millis = shifted_ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sec_of_day = secs.rem_euclid(86_400);
    let hour = sec_of_day / 3600;
    let minute = (sec_of_day % 3600) / 60;
    let second = sec_of_day % 60;

    // Howard Hinnant's civil-from-days algorithm (days since 1970-01-01).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if m <= 2 { 1 } else { 0 };

    if offset_secs == 0 {
        format!("{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
    } else {
        let sign = if offset_secs < 0 { '-' } else { '+' };
        let abs = offset_secs.unsigned_abs();
        let oh = abs / 3600;
        let om = (abs % 3600) / 60;
        format!(
            "{year:04}-{m:02}-{d:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}{sign}{oh:02}:{om:02}"
        )
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(b) = u8::from_str_radix(hex, 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
            out.push(bytes[i]);
            i += 1;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_rest_data_type(name: &str) -> Result<TSDataType> {
    match name.trim().to_ascii_uppercase().as_str() {
        "BOOLEAN" => Ok(TSDataType::Boolean),
        "INT32" => Ok(TSDataType::Int32),
        "INT64" => Ok(TSDataType::Int64),
        "FLOAT" => Ok(TSDataType::Float),
        "DOUBLE" => Ok(TSDataType::Double),
        "TEXT" => Ok(TSDataType::Text),
        "STRING" => Ok(TSDataType::String),
        "BLOB" => Ok(TSDataType::Blob),
        "OBJECT" => Ok(TSDataType::Object),
        "TIMESTAMP" => Ok(TSDataType::Timestamp),
        "DATE" => Ok(TSDataType::Date),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unsupported data_type '{other}' in table insertTablet"),
        )),
    }
}

fn parse_table_column_category(name: &str) -> Result<i8> {
    match name.trim().to_ascii_uppercase().as_str() {
        "TAG" | "ID" => Ok(0),
        "FIELD" | "MEASUREMENT" => Ok(1),
        "ATTRIBUTE" => Ok(2),
        "TIME" => Ok(3),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unsupported column_category '{other}' in table insertTablet"),
        )),
    }
}

/// Converts a Table REST v1 row-major `TableInsertTabletJson` into a Thrift `TsInsertTabletReq`
/// (`write_to_table = Some(true)`) so standalone and clustered execution share one exact write path.
fn build_table_thrift_tablet_req(req: &TableInsertTabletJson) -> Result<TsInsertTabletReq> {
    let row_count = req.timestamps.len();
    let col_count = req.column_names.len();
    if req.data_types.len() != col_count {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!(
                "table insertTablet column_names len ({col_count}) != data_types len ({})",
                req.data_types.len()
            ),
        ));
    }
    if !req.column_categories.is_empty() && req.column_categories.len() != col_count {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!(
                "table insertTablet column_names len ({col_count}) != column_categories len ({})",
                req.column_categories.len()
            ),
        ));
    }
    if req.values.len() != row_count {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!(
                "table insertTablet values row count ({}) != timestamps len ({row_count})",
                req.values.len()
            ),
        ));
    }
    for (r, row) in req.values.iter().enumerate() {
        if row.len() != col_count {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "table insertTablet values[{r}] len ({}) != column_names len ({col_count})",
                    row.len()
                ),
            ));
        }
    }

    let mut dts = Vec::with_capacity(col_count);
    let mut type_codes = Vec::with_capacity(col_count);
    for dt_name in &req.data_types {
        let dt = parse_rest_data_type(dt_name)?;
        type_codes.push(dt.serialize() as i32);
        dts.push(dt);
    }

    let cats = if req.column_categories.is_empty() {
        None
    } else {
        let mut c = Vec::with_capacity(col_count);
        for cat in &req.column_categories {
            c.push(parse_table_column_category(cat)?);
        }
        Some(c)
    };

    let mut ts_buf = BytesMut::with_capacity(row_count * 8);
    for &ts in &req.timestamps {
        ts_buf.put_i64(ts);
    }

    let bitmap_len = row_count.div_ceil(8);
    let mut val_buf = BytesMut::with_capacity(row_count * col_count * 8);
    let mut null_bitmaps: Vec<(bool, Vec<u8>)> = Vec::with_capacity(col_count);

    for (c, &dt) in dts.iter().enumerate() {
        let mut has_null = false;
        let mut bm = vec![0u8; bitmap_len];
        for r in 0..row_count {
            let cell = &req.values[r][c];
            if cell.is_null() {
                has_null = true;
                bm[r / 8] |= 1u8 << (r % 8);
                match dt {
                    TSDataType::Boolean => val_buf.put_u8(0),
                    TSDataType::Int32 | TSDataType::Date => val_buf.put_i32(0),
                    TSDataType::Float => val_buf.put_f32(0.0),
                    TSDataType::Int64 | TSDataType::Timestamp => val_buf.put_i64(0),
                    TSDataType::Double => val_buf.put_f64(0.0),
                    TSDataType::Text
                    | TSDataType::String
                    | TSDataType::Blob
                    | TSDataType::Object => val_buf.put_i32(0),
                    _ => {}
                }
                continue;
            }
            match dt {
                TSDataType::Boolean => {
                    let b = cell
                        .as_bool()
                        .or_else(|| cell.as_i64().map(|n| n != 0))
                        .or_else(|| {
                            cell.as_str()
                                .map(|s| s.eq_ignore_ascii_case("true") || s == "1")
                        })
                        .ok_or_else(|| {
                            IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("invalid BOOLEAN value {cell} at row {r} col {c}"),
                            )
                        })?;
                    val_buf.put_u8(u8::from(b));
                }
                TSDataType::Int32 | TSDataType::Date => {
                    let v = cell
                        .as_i64()
                        .and_then(|n| i32::try_from(n).ok())
                        .ok_or_else(|| {
                            IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("invalid INT32 value {cell} at row {r} col {c}"),
                            )
                        })?;
                    val_buf.put_i32(v);
                }
                TSDataType::Int64 | TSDataType::Timestamp => {
                    let v = cell.as_i64().ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid INT64 value {cell} at row {r} col {c}"),
                        )
                    })?;
                    val_buf.put_i64(v);
                }
                TSDataType::Float => {
                    let v = cell.as_f64().ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid FLOAT value {cell} at row {r} col {c}"),
                        )
                    })? as f32;
                    val_buf.put_f32(v);
                }
                TSDataType::Double => {
                    let v = cell.as_f64().ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid DOUBLE value {cell} at row {r} col {c}"),
                        )
                    })?;
                    val_buf.put_f64(v);
                }
                TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                    let s = match cell {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    };
                    val_buf.put_i32(s.len() as i32);
                    val_buf.put_slice(s.as_bytes());
                }
                other => {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!("unsupported table insertTablet data type {other:?}"),
                    ));
                }
            }
        }
        null_bitmaps.push((has_null, bm));
    }

    if null_bitmaps.iter().any(|(h, _)| *h) {
        for (has_null, bm) in null_bitmaps {
            val_buf.put_u8(u8::from(has_null));
            if has_null {
                val_buf.put_slice(&bm);
            }
        }
    }

    Ok(TsInsertTabletReq {
        session_id: 0,
        prefix_path: format!("{}.{}", req.database, req.table).into(),
        measurements: req.column_names.iter().cloned().map(Into::into).collect(),
        values: val_buf.freeze(),
        timestamps: ts_buf.freeze(),
        types: type_codes,
        size: row_count as i32,
        is_aligned: None,
        write_to_table: Some(true),
        column_categories: cats,
        ..Default::default()
    })
}
