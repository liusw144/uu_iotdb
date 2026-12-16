// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/rest/v1/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/rest/v2/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/rest/table/v1/

use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_query::{execute_tree_advanced_query_sql, TreeDataSource};
use iotdb_storage::DataRegion;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::executor::execute_statement;
use crate::rpc::ClientRpcServer;
use crate::session::SqlDialect;
use crate::storage_engine::StorageEngine;
use crate::tree_write::{execute_tree_ddl_or_insert_sql, write_tree_row};
use crate::tsblock::TsBlock;

struct StorageTreeDataSource<'a>(&'a StorageEngine);

impl TreeDataSource for StorageTreeDataSource<'_> {
    fn get_region(&self, database: &str) -> Result<Option<Arc<Mutex<DataRegion>>>> {
        Ok(Some(self.0.get_or_open_tree_region(database)?))
    }
}

#[derive(Debug, Deserialize)]
struct SqlReq {
    sql: String,
    #[serde(default)]
    database: Option<String>,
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

#[derive(Debug, Serialize)]
struct ExecutionStatusResp {
    code: i32,
    message: String,
}

/// Async HTTP/1.1 REST server implementing IoTDB OpenAPI `/ping`,
/// `/rest/v1/*`, `/rest/v2/*`, and `/rest/table/v1/*` endpoints.
pub struct RestServer {
    server: Arc<ClientRpcServer>,
}

impl RestServer {
    pub fn new(server: Arc<ClientRpcServer>) -> Self {
        Self { server }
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
                    let this = Arc::clone(&self);
                    let tls_acc = tls.clone();
                    tokio::spawn(async move {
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

            let (status_code, status_text, resp_json) =
                self.dispatch(&method, &path, auth_header.as_deref(), &body_vec);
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

    fn dispatch(
        &self,
        method: &str,
        path: &str,
        auth_header: Option<&str>,
        body: &[u8],
    ) -> (u16, &'static str, Value) {
        self.server
            .rest_requests_total
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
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
        if let Err(e) = self.server.auth.authenticate(&username, &password) {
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
                let r = self.handle_tree_non_query(body);
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/v1/query") | ("POST", "/rest/v2/query") => {
                let r = self.handle_tree_query(body);
                self.server.query_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/v1/insertTablet") | ("POST", "/rest/v2/insertTablet") => {
                let r = self.handle_tree_insert_tablet(body);
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/table/v1/nonQuery") => {
                let r = self.handle_table_sql(&username, &password, body, false);
                self.server.write_latency.observe(t0.elapsed());
                r
            }
            ("POST", "/rest/table/v1/query") => {
                let r = self.handle_table_sql(&username, &password, body, true);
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

    fn handle_tree_non_query(&self, body: &[u8]) -> (u16, &'static str, Value) {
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
        match execute_tree_ddl_or_insert_sql(
            &req.sql,
            &self.server.tree_schema,
            &self.server.storage,
            &self.server.tree_write_config,
        ) {
            Ok(()) => (
                200,
                "OK",
                json!(ExecutionStatusResp {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "EXECUTE_STATEMENT_SUCCESS".to_string(),
                }),
            ),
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

    fn handle_tree_query(&self, body: &[u8]) -> (u16, &'static str, Value) {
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
        let ds = StorageTreeDataSource(&self.server.storage);
        match execute_tree_advanced_query_sql(&req.sql, &self.server.tree_schema, &ds, None) {
            Ok(rs) => {
                let timestamps: Vec<i64> = if !rs.columns.is_empty() && rs.columns[0].name == "Time"
                {
                    rs.columns[0]
                        .values
                        .iter()
                        .map(|v| match v {
                            Some(TsValue::Timestamp(t)) | Some(TsValue::Int64(t)) => *t,
                            _ => 0,
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                let start_col = usize::from(!rs.columns.is_empty() && rs.columns[0].name == "Time");
                let expressions: Vec<String> = rs.columns[start_col..]
                    .iter()
                    .map(|c| c.name.clone())
                    .collect();
                let values: Vec<Vec<Value>> = rs.columns[start_col..]
                    .iter()
                    .map(|c| c.values.iter().map(opt_ts_value_to_json).collect())
                    .collect();
                (
                    200,
                    "OK",
                    json!({
                        "expressions": expressions,
                        "timestamps": timestamps,
                        "values": values,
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

    fn handle_tree_insert_tablet(&self, body: &[u8]) -> (u16, &'static str, Value) {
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
        let types: Vec<Option<TSDataType>> = match req
            .data_types
            .iter()
            .map(|t| parse_dt(t).map(Some))
            .collect()
        {
            Ok(t) => t,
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
        for (row_idx, &ts) in req.timestamps.iter().enumerate() {
            let mut row_vals = Vec::with_capacity(req.measurements.len());
            for (col_idx, dt_opt) in types.iter().enumerate() {
                let jv = req
                    .values
                    .get(col_idx)
                    .and_then(|c| c.get(row_idx))
                    .unwrap_or(&Value::Null);
                row_vals.push(json_to_ts_value(jv, dt_opt.unwrap()));
            }
            if let Err(e) = write_tree_row(
                &req.device,
                ts,
                &req.measurements,
                &types,
                row_vals,
                req.is_aligned,
                &self.server.tree_schema,
                &self.server.storage,
                &self.server.tree_write_config,
            ) {
                return (
                    200,
                    "OK",
                    json!(ExecutionStatusResp {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    }),
                );
            }
        }
        (
            200,
            "OK",
            json!(ExecutionStatusResp {
                code: TSStatusCode::SuccessStatus.code(),
                message: "EXECUTE_STATEMENT_SUCCESS".to_string(),
            }),
        )
    }

    fn handle_table_sql(
        &self,
        username: &str,
        password: &str,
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
        let session_id = match self.server.sessions.open_session(
            username,
            Some(password),
            "UTC",
            SqlDialect::Table,
            req.database.clone(),
        ) {
            Ok(id) => id,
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
        let stmt_id = self
            .server
            .sessions
            .request_statement_id(session_id)
            .unwrap_or(1);
        let resp = execute_statement(
            &req.sql,
            session_id,
            stmt_id,
            &self.server.sessions,
            &self.server.catalog,
            &self.server.storage,
        );
        let _ = self.server.sessions.close_session(session_id);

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
                            row.push(opt_ts_value_to_json(&c.values[r]));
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

fn parse_dt(name: &str) -> Result<TSDataType> {
    match name.to_ascii_uppercase().as_str() {
        "BOOLEAN" => Ok(TSDataType::Boolean),
        "INT32" => Ok(TSDataType::Int32),
        "INT64" => Ok(TSDataType::Int64),
        "FLOAT" => Ok(TSDataType::Float),
        "DOUBLE" => Ok(TSDataType::Double),
        "TEXT" => Ok(TSDataType::Text),
        "STRING" => Ok(TSDataType::String),
        "TIMESTAMP" => Ok(TSDataType::Timestamp),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unknown data type '{other}'"),
        )),
    }
}

fn json_to_ts_value(v: &Value, dt: TSDataType) -> Option<TsValue> {
    if v.is_null() {
        return None;
    }
    match dt {
        TSDataType::Boolean => v.as_bool().map(TsValue::Boolean),
        TSDataType::Int32 => v.as_i64().map(|i| TsValue::Int32(i as i32)),
        TSDataType::Int64 | TSDataType::Timestamp => v.as_i64().map(TsValue::Int64),
        TSDataType::Float => v.as_f64().map(|f| TsValue::Float(f as f32)),
        TSDataType::Double => v.as_f64().map(TsValue::Double),
        _ => v
            .as_str()
            .map(|s| TsValue::Text(Binary::from_str_utf8(s)))
            .or_else(|| Some(TsValue::Text(Binary::from_str_utf8(&v.to_string())))),
    }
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
