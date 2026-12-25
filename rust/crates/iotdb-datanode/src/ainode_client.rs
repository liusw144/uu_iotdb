// Ported from Apache IoTDB 2.0.12 AINode Thrift RPC Client & TsBlock Interop:
// - iotdb-protocol/thrift-ainode/src/main/thrift/ainode.thrift
// - iotdb-core/ainode/iotdb/ainode/core/rpc/service.py
// - iotdb-core/ainode/iotdb/ainode/core/rpc/handler.py
// - iotdb-core/ainode/iotdb/ainode/core/util/serde.py
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/queryengine/plan/udf/ForecastTimeUtils.java

use std::io::{ErrorKind, Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use iotdb_common::{parse_host_port, IoTDBError, Result, TSStatusCode};
use iotdb_plugin_host::{
    AINodeBackend, ForecastTimeCalculator, InferenceRequest, InferenceResult, ModelMeta,
};
use iotdb_thrift::ainode::{
    TDeleteModelReq, TForecastReq, TForecastResp, TInferenceReq, TInferenceResp, TLoadModelReq,
    TRegisterModelReq, TRegisterModelResp, TShowAiDevicesResp, TShowLoadedModelsReq,
    TShowLoadedModelsResp, TShowModelsReq, TShowModelsResp, TTuningReq, TUnloadModelReq,
    TaiHeartbeatReq, TaiHeartbeatResp,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::compact::TCompactOutputProtocol;
use iotdb_thrift::pilota::thrift::{
    Message, TInputProtocol, TMessageIdentifier, TMessageType, TOutputProtocol, TStructIdentifier,
    TType,
};
use iotdb_thrift::pilota::{AHashMap, FastStr};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;

use crate::rpc::CompactInputProtocol;
use crate::tsblock::{TsBlock, TsColumn};

/// Maximum input context length accepted by Apache IoTDB 2.0.12 AINode models (e.g., `timer_xl`).
pub const MAX_AINODE_INPUT_POINTS: usize = 2880;

/// Maximum framed Thrift reply size (64 MiB).
const MAX_AINODE_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Thrift wire protocol used by [`ThriftAINodeClient`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AINodeWireProtocol {
    #[default]
    Binary,
    Compact,
}

/// How [`pack_ainode_input_tsblock`] handles `NULL` cells in numeric input columns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NullPolicy {
    /// Reject any input column containing `NULL` (`TSStatusCode::IllegalParameter`).
    #[default]
    Reject,
    /// Fill `NULL` cells using forward-fill (and back-fill for leading `NULL`s).
    ForwardFill,
}

/// Connection, timeout, protocol, and optional TLS configuration for [`ThriftAINodeClient`].
#[derive(Clone)]
pub struct AINodeClientConfig {
    /// Target `host:port` (or `[::1]:10810`) of the Python/Mock AINode RPC server.
    pub endpoint: String,
    /// TCP connection timeout (default: `3s`).
    pub connect_timeout: Duration,
    /// Read/write timeout for control & heartbeat RPCs (default: `10s`).
    pub control_timeout: Duration,
    /// Read/write timeout for `inference` / `forecast` RPCs (default: `60s`).
    pub inference_timeout: Duration,
    /// Framed Thrift protocol (`Binary` default, matching Python `TFramedTransport` + `TBinaryProtocol`).
    pub protocol: AINodeWireProtocol,
    /// Optional `rustls` client configuration for TLS-secured AINode connections.
    pub tls_config: Option<Arc<rustls::ClientConfig>>,
    /// Optional SNI server name override when `tls_config` is enabled.
    pub tls_server_name: Option<String>,
    /// Number of retries for idempotent control/heartbeat RPCs on transient connect/timeout errors.
    pub max_retries: usize,
}

impl AINodeClientConfig {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self {
            endpoint: endpoint.into(),
            connect_timeout: Duration::from_secs(3),
            control_timeout: Duration::from_secs(10),
            inference_timeout: Duration::from_secs(60),
            protocol: AINodeWireProtocol::Binary,
            tls_config: None,
            tls_server_name: None,
            max_retries: 1,
        }
    }

    pub fn with_protocol(mut self, protocol: AINodeWireProtocol) -> Self {
        self.protocol = protocol;
        self
    }

    pub fn with_timeouts(
        mut self,
        connect_timeout: Duration,
        control_timeout: Duration,
        inference_timeout: Duration,
    ) -> Self {
        self.connect_timeout = connect_timeout;
        self.control_timeout = control_timeout;
        self.inference_timeout = inference_timeout;
        self
    }

    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_tls(
        mut self,
        tls_config: Arc<rustls::ClientConfig>,
        server_name: Option<String>,
    ) -> Self {
        self.tls_config = Some(tls_config);
        self.tls_server_name = server_name;
        self
    }
}

/// Validates, optionally forward-fills, truncates to the latest [`MAX_AINODE_INPUT_POINTS`] (2880),
/// and serializes numeric time-series columns into Apache IoTDB 2.0.12 `TsBlock` wire bytes
/// byte-exact with `iotdb/ainode/core/util/serde.py`.
///
/// Returns `(tsblock_bytes, effective_input_times)`.
pub fn pack_ainode_input_tsblock(
    times: &[i64],
    columns: &[TsColumn],
    null_policy: NullPolicy,
) -> Result<(Vec<u8>, Vec<i64>)> {
    if times.is_empty() || columns.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "AINode input dataset must have at least one row and one numeric column",
        ));
    }
    let total_rows = times.len();
    for (ci, col) in columns.iter().enumerate() {
        if col.len() != total_rows {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "AINode input column {ci} length {} != timestamp count {total_rows}",
                    col.len()
                ),
            ));
        }
        if !matches!(
            col.data_type,
            TSDataType::Int32 | TSDataType::Int64 | TSDataType::Float | TSDataType::Double
        ) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "AINode input column {ci} has unsupported type {:?} (only INT32, INT64, FLOAT, DOUBLE allowed)",
                    col.data_type
                ),
            ));
        }
    }

    // Truncate to latest MAX_AINODE_INPUT_POINTS (2880) observations.
    let start_idx = total_rows.saturating_sub(MAX_AINODE_INPUT_POINTS);
    let eff_times = times[start_idx..].to_vec();
    let eff_len = eff_times.len();

    let mut clean_cols = Vec::with_capacity(columns.len());
    for (ci, col) in columns.iter().enumerate() {
        let slice = &col.values[start_idx..];
        let mut out_vals: Vec<Option<TsValue>> = Vec::with_capacity(eff_len);
        match null_policy {
            NullPolicy::Reject => {
                for (ri, v) in slice.iter().enumerate() {
                    let Some(val) = v else {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!(
                                "AINode input column {ci} contains NULL at row {ri} (NULL not allowed)"
                            ),
                        ));
                    };
                    validate_finite_numeric(val, ci, ri)?;
                    out_vals.push(Some(val.clone()));
                }
            }
            NullPolicy::ForwardFill => {
                let first_non_null =
                    slice
                        .iter()
                        .find_map(|v| v.as_ref())
                        .cloned()
                        .ok_or_else(|| {
                            IoTDBError::status(
                                TSStatusCode::IllegalParameter,
                                format!("AINode input column {ci} is entirely NULL"),
                            )
                        })?;
                let mut last_valid = first_non_null;
                for (ri, v) in slice.iter().enumerate() {
                    let chosen = match v {
                        Some(val) => {
                            validate_finite_numeric(val, ci, ri)?;
                            last_valid = val.clone();
                            val.clone()
                        }
                        None => last_valid.clone(),
                    };
                    out_vals.push(Some(chosen));
                }
            }
        }
        clean_cols.push(TsColumn::new(col.data_type, out_vals));
    }

    let block = TsBlock::new(eff_times.clone(), clean_cols)?;
    let bytes = block.serialize_to_bytes()?;
    Ok((bytes, eff_times))
}

fn validate_finite_numeric(val: &TsValue, col_idx: usize, row_idx: usize) -> Result<()> {
    match val {
        TsValue::Float(f) if !f.is_finite() => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("AINode input column {col_idx} row {row_idx} contains non-finite FLOAT"),
        )),
        TsValue::Double(d) if !d.is_finite() => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("AINode input column {col_idx} row {row_idx} contains non-finite DOUBLE"),
        )),
        _ => Ok(()),
    }
}

/// Deserializes `TForecastResp.forecast_result` / `TInferenceResp.inference_result` binary
/// `TsBlock` frames produced by Python `serde.py::convert_tensor_to_tsblock` and backfills
/// predicted timestamps using [`ForecastTimeCalculator`].
pub fn unpack_ainode_forecast_tsblocks(
    raw_blocks: &[Bytes],
    input_times: &[i64],
    output_start_time: Option<i64>,
    output_interval: Option<i64>,
) -> Result<Vec<TsBlock>> {
    if raw_blocks.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::AiNodeInternalError,
            "AINode returned empty forecast result list",
        ));
    }
    let mut blocks = Vec::with_capacity(raw_blocks.len());
    let mut total_positions = 0usize;
    for raw in raw_blocks {
        if raw.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::AiNodeInternalError,
                "AINode returned empty TsBlock payload",
            ));
        }
        let blk = TsBlock::deserialize_from_bytes(raw.as_ref())?;
        total_positions += blk.position_count();
        blocks.push(blk);
    }

    let eff_interval = output_interval.or_else(|| (input_times.len() == 1).then_some(1));
    let pred_times = ForecastTimeCalculator::generate_forecast_timestamps(
        input_times,
        total_positions,
        output_start_time,
        eff_interval,
    )?;

    let mut cursor = 0usize;
    for blk in &mut blocks {
        let len = blk.position_count();
        blk.times = pred_times[cursor..cursor + len].to_vec();
        cursor += len;
    }
    Ok(blocks)
}

/// Synchronous Framed Thrift client for Apache IoTDB 2.0.12 `IAINodeRPCService` (`ainode.thrift`).
///
/// Uses explicit connect/control/inference timeouts over `std::net::TcpStream` (with optional
/// `rustls` TLS) and safely maps upstream Python `inference_manager.py` empty-reply disconnects
/// to `TSStatusCode::AiNodeInternalError (1599)`.
pub struct ThriftAINodeClient {
    config: AINodeClientConfig,
    seq: AtomicI32,
}

impl ThriftAINodeClient {
    pub fn new(config: AINodeClientConfig) -> Self {
        Self {
            config,
            seq: AtomicI32::new(1),
        }
    }

    pub fn from_endpoint(endpoint: impl Into<String>) -> Self {
        Self::new(AINodeClientConfig::new(endpoint))
    }

    pub fn endpoint(&self) -> &str {
        &self.config.endpoint
    }

    /// `common.TSStatus stopAINode()`
    pub fn stop_ainode(&self) -> Result<TsStatus> {
        self.call_no_args("stopAINode", self.config.control_timeout, false)
    }

    /// `TAIHeartbeatResp getAIHeartbeat(1: TAIHeartbeatReq req)`
    pub fn get_ai_heartbeat(&self, req: &TaiHeartbeatReq) -> Result<TaiHeartbeatResp> {
        self.call_single_arg("getAIHeartbeat", req, self.config.control_timeout, true)
    }

    /// `TShowAIDevicesResp showAIDevices()`
    pub fn show_ai_devices(&self) -> Result<TShowAiDevicesResp> {
        self.call_no_args("showAIDevices", self.config.control_timeout, true)
    }

    /// `TShowModelsResp showModels(1: TShowModelsReq req)`
    pub fn show_models(&self, req: &TShowModelsReq) -> Result<TShowModelsResp> {
        self.call_single_arg("showModels", req, self.config.control_timeout, true)
    }

    /// `TShowLoadedModelsResp showLoadedModels(1: TShowLoadedModelsReq req)`
    pub fn show_loaded_models(&self, req: &TShowLoadedModelsReq) -> Result<TShowLoadedModelsResp> {
        self.call_single_arg("showLoadedModels", req, self.config.control_timeout, true)
    }

    /// `common.TSStatus deleteModel(1: TDeleteModelReq req)`
    pub fn delete_model(&self, req: &TDeleteModelReq) -> Result<TsStatus> {
        self.call_single_arg("deleteModel", req, self.config.control_timeout, false)
    }

    /// `TRegisterModelResp registerModel(1: TRegisterModelReq req)`
    pub fn register_model(&self, req: &TRegisterModelReq) -> Result<TRegisterModelResp> {
        self.call_single_arg("registerModel", req, self.config.inference_timeout, false)
    }

    /// `common.TSStatus loadModel(1: TLoadModelReq req)`
    pub fn load_model(&self, req: &TLoadModelReq) -> Result<TsStatus> {
        self.call_single_arg("loadModel", req, self.config.inference_timeout, false)
    }

    /// `common.TSStatus unloadModel(1: TUnloadModelReq req)`
    pub fn unload_model(&self, req: &TUnloadModelReq) -> Result<TsStatus> {
        self.call_single_arg("unloadModel", req, self.config.control_timeout, false)
    }

    /// `TInferenceResp inference(1: TInferenceReq req)`
    pub fn inference(&self, req: &TInferenceReq) -> Result<TInferenceResp> {
        self.call_single_arg("inference", req, self.config.inference_timeout, false)
    }

    /// `TForecastResp forecast(1: TForecastReq req)`
    pub fn forecast(&self, req: &TForecastReq) -> Result<TForecastResp> {
        self.call_single_arg("forecast", req, self.config.inference_timeout, false)
    }

    /// `common.TSStatus createTuningTask(1: TTuningReq req)`
    pub fn create_tuning_task(&self, req: &TTuningReq) -> Result<TsStatus> {
        self.call_single_arg(
            "createTuningTask",
            req,
            self.config.inference_timeout,
            false,
        )
    }

    fn call_no_args<Resp: Message + Default>(
        &self,
        method: &str,
        io_timeout: Duration,
        retryable: bool,
    ) -> Result<Resp> {
        let attempts = if retryable {
            1 + self.config.max_retries
        } else {
            1
        };
        let mut last_err = None;
        for attempt in 0..attempts {
            let seq = self.seq.fetch_add(1, Ordering::Relaxed);
            let payload = self.encode_call_no_args(method, seq)?;
            match self.exchange_frame(&payload, io_timeout) {
                Ok(reply_bytes) => return self.decode_reply::<Resp>(method, reply_bytes),
                Err(e) => {
                    let transient = matches!(
                        e.status_code(),
                        TSStatusCode::CanNotConnectAiNode | TSStatusCode::InternalRequestTimeOut
                    );
                    last_err = Some(e);
                    if !transient || attempt + 1 >= attempts {
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            IoTDBError::status(TSStatusCode::AiNodeInternalError, "AINode RPC failed")
        }))
    }

    fn call_single_arg<Req: Message, Resp: Message + Default>(
        &self,
        method: &str,
        req: &Req,
        io_timeout: Duration,
        retryable: bool,
    ) -> Result<Resp> {
        let attempts = if retryable {
            1 + self.config.max_retries
        } else {
            1
        };
        let mut last_err = None;
        for attempt in 0..attempts {
            let seq = self.seq.fetch_add(1, Ordering::Relaxed);
            let payload = self.encode_call_single_arg(method, seq, req)?;
            match self.exchange_frame(&payload, io_timeout) {
                Ok(reply_bytes) => return self.decode_reply::<Resp>(method, reply_bytes),
                Err(e) => {
                    let transient = matches!(
                        e.status_code(),
                        TSStatusCode::CanNotConnectAiNode | TSStatusCode::InternalRequestTimeOut
                    );
                    last_err = Some(e);
                    if !transient || attempt + 1 >= attempts {
                        break;
                    }
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            IoTDBError::status(TSStatusCode::AiNodeInternalError, "AINode RPC failed")
        }))
    }

    fn encode_call_no_args(&self, method: &str, seq: i32) -> Result<Bytes> {
        let mut buf = BytesMut::new();
        match self.config.protocol {
            AINodeWireProtocol::Binary => {
                let mut oprot = TBinaryProtocol::new(&mut buf, true);
                write_call_header(&mut oprot, method, seq)?;
                oprot.write_field_stop().map_err(thrift_err)?;
                oprot.write_struct_end().map_err(thrift_err)?;
                oprot.write_message_end().map_err(thrift_err)?;
            }
            AINodeWireProtocol::Compact => {
                let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
                write_call_header(&mut oprot, method, seq)?;
                oprot.write_field_stop().map_err(thrift_err)?;
                oprot.write_struct_end().map_err(thrift_err)?;
                oprot.write_message_end().map_err(thrift_err)?;
            }
        }
        Ok(buf.freeze())
    }

    fn encode_call_single_arg<Req: Message>(
        &self,
        method: &str,
        seq: i32,
        req: &Req,
    ) -> Result<Bytes> {
        // Upstream `ainode.thrift` declares all single-argument RPCs without explicit field IDs
        // (e.g. `forecast(TForecastReq req)`), so Apache Thrift assigns wire field ID `-1`.
        let mut buf = BytesMut::new();
        match self.config.protocol {
            AINodeWireProtocol::Binary => {
                let mut oprot = TBinaryProtocol::new(&mut buf, true);
                write_call_header(&mut oprot, method, seq)?;
                oprot
                    .write_field_begin(TType::Struct, -1)
                    .map_err(thrift_err)?;
                req.encode(&mut oprot).map_err(thrift_err)?;
                oprot.write_field_end().map_err(thrift_err)?;
                oprot.write_field_stop().map_err(thrift_err)?;
                oprot.write_struct_end().map_err(thrift_err)?;
                oprot.write_message_end().map_err(thrift_err)?;
            }
            AINodeWireProtocol::Compact => {
                let mut oprot = TCompactOutputProtocol::new(&mut buf, true);
                write_call_header(&mut oprot, method, seq)?;
                oprot
                    .write_field_begin(TType::Struct, -1)
                    .map_err(thrift_err)?;
                req.encode(&mut oprot).map_err(thrift_err)?;
                oprot.write_field_end().map_err(thrift_err)?;
                oprot.write_field_stop().map_err(thrift_err)?;
                oprot.write_struct_end().map_err(thrift_err)?;
                oprot.write_message_end().map_err(thrift_err)?;
            }
        }
        Ok(buf.freeze())
    }

    fn decode_reply<Resp: Message + Default>(
        &self,
        method: &str,
        mut reply_bytes: Bytes,
    ) -> Result<Resp> {
        if reply_bytes.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::AiNodeInternalError,
                format!("AINode returned empty Thrift reply frame for '{method}'"),
            ));
        }
        match self.config.protocol {
            AINodeWireProtocol::Binary => {
                let mut iprot = TBinaryProtocol::new(&mut reply_bytes, true);
                read_reply_struct(&mut iprot, method)
            }
            AINodeWireProtocol::Compact => {
                let mut iprot = CompactInputProtocol::new(&mut reply_bytes);
                read_reply_struct(&mut iprot, method)
            }
        }
    }

    fn exchange_frame(&self, payload: &[u8], io_timeout: Duration) -> Result<Bytes> {
        let mut tcp = self.connect_tcp()?;
        let _ = tcp.set_nodelay(true);
        let _ = tcp.set_read_timeout(Some(io_timeout));
        let _ = tcp.set_write_timeout(Some(io_timeout));

        let mut frame = BytesMut::with_capacity(4 + payload.len());
        frame.put_i32(payload.len() as i32);
        frame.put_slice(payload);

        if let Some(ref tls_cfg) = self.config.tls_config {
            let (host, _) = parse_host_port(&self.config.endpoint)?;
            let sni_host = self.config.tls_server_name.clone().unwrap_or(host);
            let server_name = rustls::pki_types::ServerName::try_from(sni_host).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::CanNotConnectAiNode,
                    format!("invalid TLS server name for AINode: {e}"),
                )
            })?;
            let conn =
                rustls::ClientConnection::new(Arc::clone(tls_cfg), server_name).map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::CanNotConnectAiNode,
                        format!("TLS handshake init failed for AINode: {e}"),
                    )
                })?;
            let mut tls_stream = rustls::StreamOwned::new(conn, tcp);
            exchange_over_rw(&mut tls_stream, &frame)
        } else {
            exchange_over_rw(&mut tcp, &frame)
        }
    }

    fn connect_tcp(&self) -> Result<TcpStream> {
        let (host, port) = parse_host_port(&self.config.endpoint)?;
        let addrs: Vec<std::net::SocketAddr> = (host.as_str(), port)
            .to_socket_addrs()
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::CanNotConnectAiNode,
                    format!(
                        "failed to resolve AINode endpoint '{}': {e}",
                        self.config.endpoint
                    ),
                )
            })?
            .collect();
        if addrs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::CanNotConnectAiNode,
                format!(
                    "AINode endpoint '{}' resolved to zero addresses",
                    self.config.endpoint
                ),
            ));
        }
        let mut last_err = None;
        for addr in addrs {
            match TcpStream::connect_timeout(&addr, self.config.connect_timeout) {
                Ok(s) => return Ok(s),
                Err(e) => last_err = Some(e),
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::CanNotConnectAiNode,
            format!(
                "cannot connect to AINode '{}': {}",
                self.config.endpoint,
                last_err
                    .map(|e| e.to_string())
                    .unwrap_or_else(|| "unknown error".into())
            ),
        ))
    }
}

impl AINodeBackend for ThriftAINodeClient {
    fn infer(&self, model: &ModelMeta, req: &InferenceRequest) -> Result<InferenceResult> {
        if req.input_series.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "inference input series cannot be empty",
            ));
        }
        let times: Vec<i64> = req.input_series.iter().map(|&(t, _)| t).collect();
        let vals: Vec<Option<TsValue>> = req
            .input_series
            .iter()
            .map(|&(_, v)| Some(TsValue::Double(v)))
            .collect();
        let (tsblock_bytes, eff_times) = pack_ainode_input_tsblock(
            &times,
            &[TsColumn::new(TSDataType::Double, vals)],
            NullPolicy::Reject,
        )?;

        let mut opts_map: AHashMap<FastStr, FastStr> = AHashMap::default();
        for (k, v) in &req.options {
            opts_map.insert(FastStr::from(k.clone()), FastStr::from(v.clone()));
        }

        let resp = self.forecast(&TForecastReq {
            model_id: FastStr::from(model.model_id.clone()),
            input_data: Bytes::from(tsblock_bytes),
            output_length: req.output_length as i32,
            history_covs: None,
            future_covs: None,
            auto_adapt: None,
            options: (!opts_map.is_empty()).then_some(opts_map),
        })?;

        if resp.status.code != TSStatusCode::SuccessStatus.code() {
            let code = TSStatusCode::from_code(resp.status.code)
                .unwrap_or(TSStatusCode::AiNodeInternalError);
            let msg = resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| {
                    format!("AINode forecast failed with code {}", resp.status.code)
                });
            return Err(IoTDBError::status(code, msg));
        }

        let raw_blocks = resp.forecast_result.unwrap_or_default();
        let out_interval = req
            .options
            .get("output_interval")
            .and_then(|s| s.parse::<i64>().ok())
            .filter(|&v| v > 0);
        let out_start = req
            .options
            .get("output_start_time")
            .and_then(|s| s.parse::<i64>().ok());
        let decoded =
            unpack_ainode_forecast_tsblocks(&raw_blocks, &eff_times, out_start, out_interval)?;

        let mut predictions = Vec::with_capacity(req.output_length);
        for blk in decoded {
            let col = blk.columns.first().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::AiNodeInternalError,
                    "AINode forecast TsBlock has zero value columns",
                )
            })?;
            for (t, v_opt) in blk.times.iter().zip(&col.values) {
                let f = match v_opt {
                    Some(TsValue::Double(d)) => *d,
                    Some(TsValue::Float(f)) => *f as f64,
                    Some(TsValue::Int64(i)) => *i as f64,
                    Some(TsValue::Int32(i)) => *i as f64,
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::AiNodeInternalError,
                            format!("unexpected forecast value in AINode TsBlock: {other:?}"),
                        ));
                    }
                };
                predictions.push((*t, f));
            }
        }

        Ok(InferenceResult {
            model_id: model.model_id.clone(),
            predictions,
        })
    }
}

fn exchange_over_rw<RW: Read + Write>(stream: &mut RW, frame: &[u8]) -> Result<Bytes> {
    stream.write_all(frame).map_err(map_io_err)?;
    stream.flush().map_err(map_io_err)?;

    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).map_err(map_io_err)?;
    let frame_len = i32::from_be_bytes(len_buf);
    if frame_len <= 0 || (frame_len as usize) > MAX_AINODE_FRAME_BYTES {
        return Err(IoTDBError::status(
            TSStatusCode::AiNodeInternalError,
            format!("invalid or empty Thrift frame length from AINode: {frame_len}"),
        ));
    }
    let mut body = vec![0u8; frame_len as usize];
    stream.read_exact(&mut body).map_err(map_io_err)?;
    Ok(Bytes::from(body))
}

/// Maps I/O errors during an active AINode RPC exchange:
/// - Timeout (`TimedOut` / `WouldBlock`) -> `InternalRequestTimeOut (305)`
/// - Disconnect / EOF (`UnexpectedEof` / `ConnectionReset` / `BrokenPipe`, matching upstream
///   Python `inference_manager.py:244-246` returning `b""` on exception) -> `AiNodeInternalError (1599)`
fn map_io_err(e: std::io::Error) -> IoTDBError {
    match e.kind() {
        ErrorKind::TimedOut | ErrorKind::WouldBlock => IoTDBError::status(
            TSStatusCode::InternalRequestTimeOut,
            format!("AINode RPC timed out: {e}"),
        ),
        ErrorKind::UnexpectedEof
        | ErrorKind::ConnectionReset
        | ErrorKind::ConnectionAborted
        | ErrorKind::BrokenPipe => IoTDBError::status(
            TSStatusCode::AiNodeInternalError,
            format!(
                "AINode disconnected unexpectedly (possible upstream inference exception): {e}"
            ),
        ),
        _ => IoTDBError::status(
            TSStatusCode::AiNodeInternalError,
            format!("AINode transport error: {e}"),
        ),
    }
}

fn write_call_header<O: TOutputProtocol>(oprot: &mut O, method: &str, seq: i32) -> Result<()> {
    oprot
        .write_message_begin(&TMessageIdentifier {
            name: FastStr::from(method.to_string()),
            message_type: TMessageType::Call,
            sequence_number: seq,
        })
        .map_err(thrift_err)?;
    oprot
        .write_struct_begin(&TStructIdentifier { name: "args" })
        .map_err(thrift_err)?;
    Ok(())
}

fn read_reply_struct<I: TInputProtocol, Resp: Message + Default>(
    iprot: &mut I,
    method: &str,
) -> Result<Resp> {
    let msg = iprot.read_message_begin().map_err(thrift_err)?;
    if msg.message_type == TMessageType::Exception {
        let mut err_msg = format!("AINode Thrift application exception in '{method}'");
        iprot.read_struct_begin().map_err(thrift_err)?;
        loop {
            let f = iprot.read_field_begin().map_err(thrift_err)?;
            if f.field_type == TType::Stop {
                break;
            }
            if f.id == Some(1) && f.field_type == TType::Binary {
                if let Ok(s) = iprot.read_faststr() {
                    err_msg = format!("AINode exception in '{method}': {s}");
                }
            } else {
                iprot.skip(f.field_type).map_err(thrift_err)?;
            }
            iprot.read_field_end().map_err(thrift_err)?;
        }
        iprot.read_struct_end().map_err(thrift_err)?;
        iprot.read_message_end().map_err(thrift_err)?;
        return Err(IoTDBError::status(
            TSStatusCode::AiNodeInternalError,
            err_msg,
        ));
    }

    iprot.read_struct_begin().map_err(thrift_err)?;
    let mut result = Resp::default();
    let mut got_field_0 = false;
    loop {
        let f = iprot.read_field_begin().map_err(thrift_err)?;
        if f.field_type == TType::Stop {
            break;
        }
        if f.id == Some(0) {
            result = Resp::decode(iprot).map_err(thrift_err)?;
            got_field_0 = true;
        } else {
            iprot.skip(f.field_type).map_err(thrift_err)?;
        }
        iprot.read_field_end().map_err(thrift_err)?;
    }
    iprot.read_struct_end().map_err(thrift_err)?;
    iprot.read_message_end().map_err(thrift_err)?;
    if !got_field_0 {
        return Err(IoTDBError::status(
            TSStatusCode::AiNodeInternalError,
            format!("AINode reply for '{method}' missing return struct (field 0)"),
        ));
    }
    Ok(result)
}

fn thrift_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::AiNodeInternalError,
        format!("AINode Thrift codec error: {e}"),
    )
}
