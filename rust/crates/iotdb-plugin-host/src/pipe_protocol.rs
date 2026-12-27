// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/sink/protocol/thrift/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/pipe/receiver/protocol/thrift/IoTDBDataNodeReceiver.java
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/pipe/sink/payload/thrift/request/PipeRequestType.java

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::Mutex;

/// IoTDB 2.0.12 `PipeTransferReq` wire version (`PipeTransferRequestVersion.VERSION_1 = 1`).
pub const PIPE_TRANSFER_VERSION_1: i8 = 1;

/// IoTDB 2.0.12 `PipeRequestType` wire opcodes (`PipeRequestType.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i16)]
pub enum PipeRequestType {
    HandshakeV1 = 0,
    TransferTabletInsertNode = 1,
    TransferTabletRaw = 2,
    TransferTsFilePiece = 3,
    TransferTsFileSeal = 4,
    TransferTabletBatch = 5,
    TransferSchemaPlan = 6,
    TransferSchemaSnapshotPiece = 7,
    TransferSchemaSnapshotSeal = 8,
    HandshakeV2 = 9,
    TransferTsFileSealV2 = 10,
    TransferTsFilePieceWithMod = 11,
    TransferTableTablet = 12,
}

impl PipeRequestType {
    pub fn from_i16(v: i16) -> Result<Self> {
        match v {
            0 => Ok(Self::HandshakeV1),
            1 => Ok(Self::TransferTabletInsertNode),
            2 => Ok(Self::TransferTabletRaw),
            3 => Ok(Self::TransferTsFilePiece),
            4 => Ok(Self::TransferTsFileSeal),
            5 => Ok(Self::TransferTabletBatch),
            6 => Ok(Self::TransferSchemaPlan),
            7 => Ok(Self::TransferSchemaSnapshotPiece),
            8 => Ok(Self::TransferSchemaSnapshotSeal),
            9 => Ok(Self::HandshakeV2),
            10 => Ok(Self::TransferTsFileSealV2),
            11 => Ok(Self::TransferTsFilePieceWithMod),
            12 => Ok(Self::TransferTableTablet),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown PipeRequestType opcode: {other}"),
            )),
        }
    }
}

/// Wire frame matching Thrift `TPipeTransferReq { version: i8, type: i16, body: binary }`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipeTransferFrame {
    pub version: i8,
    pub req_type: PipeRequestType,
    pub body: Vec<u8>,
}

impl PipeTransferFrame {
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(1 + 2 + 4 + self.body.len());
        out.push(self.version as u8);
        out.extend_from_slice(&(self.req_type as i16).to_be_bytes());
        out.extend_from_slice(&(self.body.len() as u32).to_be_bytes());
        out.extend_from_slice(&self.body);
        out
    }

    pub fn decode(buf: &[u8]) -> Result<Self> {
        if buf.len() < 7 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "truncated PipeTransferFrame header",
            ));
        }
        let version = buf[0] as i8;
        let req_type = PipeRequestType::from_i16(i16::from_be_bytes([buf[1], buf[2]]))?;
        let body_len = u32::from_be_bytes([buf[3], buf[4], buf[5], buf[6]]) as usize;
        if buf.len() < 7 + body_len {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "truncated PipeTransferFrame body",
            ));
        }
        Ok(Self {
            version,
            req_type,
            body: buf[7..7 + body_len].to_vec(),
        })
    }
}

/// Structured payloads for cross-language Pipe synchronization (Java IoTDB <-> Rust IoTDB).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PipePayload {
    HandshakeV2 {
        timestamp_precision: String,
        cluster_id: String,
        username: String,
        password: String,
    },
    TabletRaw {
        is_table_model: bool,
        database: String,
        device_or_table: String,
        is_aligned: bool,
        raw_bytes: Vec<u8>,
    },
    TsFilePiece {
        file_name: String,
        start_offset: u64,
        piece_bytes: Vec<u8>,
    },
    TsFileSealV2 {
        file_name: String,
        file_length: u64,
        database: String,
        is_table_model: bool,
    },
}

impl PipePayload {
    pub fn to_frame(&self) -> PipeTransferFrame {
        let mut body = Vec::new();
        let req_type = match self {
            PipePayload::HandshakeV2 {
                timestamp_precision,
                cluster_id,
                username,
                password,
            } => {
                let mut params = BTreeMap::new();
                params.insert("timestampPrecision", timestamp_precision.as_str());
                params.insert("clusterId", cluster_id.as_str());
                params.insert("username", username.as_str());
                params.insert("password", password.as_str());
                body.extend_from_slice(&(params.len() as u32).to_be_bytes());
                for (k, v) in params {
                    write_str(&mut body, k);
                    write_str(&mut body, v);
                }
                PipeRequestType::HandshakeV2
            }
            PipePayload::TabletRaw {
                is_table_model,
                database,
                device_or_table,
                is_aligned,
                raw_bytes,
            } => {
                body.push(u8::from(*is_table_model));
                body.push(u8::from(*is_aligned));
                write_str(&mut body, database);
                write_str(&mut body, device_or_table);
                body.extend_from_slice(&(raw_bytes.len() as u32).to_be_bytes());
                body.extend_from_slice(raw_bytes);
                if *is_table_model {
                    PipeRequestType::TransferTableTablet
                } else {
                    PipeRequestType::TransferTabletRaw
                }
            }
            PipePayload::TsFilePiece {
                file_name,
                start_offset,
                piece_bytes,
            } => {
                write_str(&mut body, file_name);
                body.extend_from_slice(&start_offset.to_be_bytes());
                body.extend_from_slice(&(piece_bytes.len() as u32).to_be_bytes());
                body.extend_from_slice(piece_bytes);
                PipeRequestType::TransferTsFilePiece
            }
            PipePayload::TsFileSealV2 {
                file_name,
                file_length,
                database,
                is_table_model,
            } => {
                write_str(&mut body, file_name);
                body.extend_from_slice(&file_length.to_be_bytes());
                write_str(&mut body, database);
                body.push(u8::from(*is_table_model));
                PipeRequestType::TransferTsFileSealV2
            }
        };
        PipeTransferFrame {
            version: PIPE_TRANSFER_VERSION_1,
            req_type,
            body,
        }
    }

    pub fn from_frame(frame: &PipeTransferFrame) -> Result<Self> {
        let mut cur = frame.body.as_slice();
        match frame.req_type {
            PipeRequestType::HandshakeV2 => {
                let count = read_u32(&mut cur)? as usize;
                let mut map = BTreeMap::new();
                for _ in 0..count {
                    let k = read_str(&mut cur)?;
                    let v = read_str(&mut cur)?;
                    map.insert(k, v);
                }
                Ok(PipePayload::HandshakeV2 {
                    timestamp_precision: map
                        .remove("timestampPrecision")
                        .unwrap_or_else(|| "ms".to_string()),
                    cluster_id: map.remove("clusterId").unwrap_or_default(),
                    username: map.remove("username").unwrap_or_default(),
                    password: map.remove("password").unwrap_or_default(),
                })
            }
            PipeRequestType::TransferTabletRaw | PipeRequestType::TransferTableTablet => {
                let is_table_model = read_u8(&mut cur)? != 0;
                let is_aligned = read_u8(&mut cur)? != 0;
                let database = read_str(&mut cur)?;
                let device_or_table = read_str(&mut cur)?;
                let len = read_u32(&mut cur)? as usize;
                let raw_bytes = take_bytes(&mut cur, len)?;
                Ok(PipePayload::TabletRaw {
                    is_table_model,
                    database,
                    device_or_table,
                    is_aligned,
                    raw_bytes,
                })
            }
            PipeRequestType::TransferTsFilePiece => {
                let file_name = read_str(&mut cur)?;
                let start_offset = read_u64(&mut cur)?;
                let len = read_u32(&mut cur)? as usize;
                let piece_bytes = take_bytes(&mut cur, len)?;
                Ok(PipePayload::TsFilePiece {
                    file_name,
                    start_offset,
                    piece_bytes,
                })
            }
            PipeRequestType::TransferTsFileSealV2 => {
                let file_name = read_str(&mut cur)?;
                let file_length = read_u64(&mut cur)?;
                let database = read_str(&mut cur)?;
                let is_table_model = read_u8(&mut cur)? != 0;
                Ok(PipePayload::TsFileSealV2 {
                    file_name,
                    file_length,
                    database,
                    is_table_model,
                })
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported PipeRequestType {other:?}"),
            )),
        }
    }
}

/// Splits a TsFile byte stream into fixed-size `TsFilePiece` frames + a final `TsFileSealV2` frame.
pub fn chunk_tsfile_into_frames(
    file_name: &str,
    database: &str,
    is_table_model: bool,
    file_bytes: &[u8],
    chunk_size: usize,
) -> Vec<PipeTransferFrame> {
    let chunk_size = chunk_size.max(1);
    let mut frames = Vec::new();
    let mut offset = 0usize;
    while offset < file_bytes.len() {
        let end = (offset + chunk_size).min(file_bytes.len());
        frames.push(
            PipePayload::TsFilePiece {
                file_name: file_name.to_string(),
                start_offset: offset as u64,
                piece_bytes: file_bytes[offset..end].to_vec(),
            }
            .to_frame(),
        );
        offset = end;
    }
    frames.push(
        PipePayload::TsFileSealV2 {
            file_name: file_name.to_string(),
            file_length: file_bytes.len() as u64,
            database: database.to_string(),
            is_table_model,
        }
        .to_frame(),
    );
    frames
}

/// Receiving endpoint (`IoTDBDataNodeReceiver`) handling handshake, Tablet ingest,
/// and multi-piece TsFile reassembly + seal verification.
pub struct PipeSyncReceiver {
    staging_dir: PathBuf,
    expected_precision: String,
    read_only: AtomicBool,
    state: Mutex<ReceiverState>,
}

#[derive(Default)]
struct ReceiverState {
    handshake_ok: bool,
    peer_cluster_id: Option<String>,
    /// `file_name -> assembled bytes`
    in_flight_files: BTreeMap<String, Vec<u8>>,
    /// Sealed TsFiles written to disk: `(database, is_table_model, path)`
    sealed_files: Vec<(String, bool, PathBuf)>,
    /// Received tablets: `(is_table_model, database, device_or_table, raw_bytes)`
    received_tablets: Vec<(bool, String, String, Vec<u8>)>,
}

impl PipeSyncReceiver {
    pub fn open(
        staging_dir: impl AsRef<Path>,
        expected_precision: impl Into<String>,
    ) -> Result<Self> {
        let dir = staging_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("mkdir staging: {e}"),
            )
        })?;
        Ok(Self {
            staging_dir: dir,
            expected_precision: expected_precision.into(),
            read_only: AtomicBool::new(false),
            state: Mutex::new(ReceiverState::default()),
        })
    }

    /// Upstream `#19534`: toggles read-only disk-low protection on the Pipe receiver so
    /// incoming async TsFile / Tablet transfers are rejected with `SystemReadOnly (600)`.
    pub fn set_read_only(&self, read_only: bool) {
        self.read_only.store(read_only, Ordering::SeqCst);
    }

    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::SeqCst)
    }

    pub fn handle_frame(&self, frame: &PipeTransferFrame) -> Result<TSStatusCode> {
        if frame.version != PIPE_TRANSFER_VERSION_1 {
            return Err(IoTDBError::status(
                TSStatusCode::IncompatibleVersion,
                format!("unsupported pipe transfer version {}", frame.version),
            ));
        }
        let payload = PipePayload::from_frame(frame)?;
        if !matches!(payload, PipePayload::HandshakeV2 { .. }) && self.is_read_only() {
            return Err(IoTDBError::status(
                TSStatusCode::SystemReadOnly,
                "PipeSyncReceiver rejected transfer: target disk is low / system is read-only",
            ));
        }
        let mut guard = self.state.lock();
        match payload {
            PipePayload::HandshakeV2 {
                timestamp_precision,
                cluster_id,
                ..
            } => {
                if timestamp_precision != self.expected_precision {
                    return Err(IoTDBError::status(
                        TSStatusCode::IncompatibleVersion,
                        format!(
                            "timestamp precision mismatch: receiver={}, sender={}",
                            self.expected_precision, timestamp_precision
                        ),
                    ));
                }
                guard.handshake_ok = true;
                guard.peer_cluster_id = Some(cluster_id);
                Ok(TSStatusCode::SuccessStatus)
            }
            PipePayload::TabletRaw {
                is_table_model,
                database,
                device_or_table,
                raw_bytes,
                ..
            } => {
                if !guard.handshake_ok {
                    return Err(IoTDBError::status(
                        TSStatusCode::NotLogin,
                        "pipe handshake required before tablet transfer",
                    ));
                }
                guard
                    .received_tablets
                    .push((is_table_model, database, device_or_table, raw_bytes));
                Ok(TSStatusCode::SuccessStatus)
            }
            PipePayload::TsFilePiece {
                file_name,
                start_offset,
                piece_bytes,
            } => {
                if !guard.handshake_ok {
                    return Err(IoTDBError::status(
                        TSStatusCode::NotLogin,
                        "pipe handshake required before TsFile transfer",
                    ));
                }
                let buf = guard.in_flight_files.entry(file_name.clone()).or_default();
                if start_offset > buf.len() as u64 {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!(
                            "non-contiguous TsFilePiece offset {start_offset} for '{file_name}' (current len {})",
                            buf.len()
                        ),
                    ));
                }
                let start = start_offset as usize;
                let end = start.checked_add(piece_bytes.len()).ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        "TsFilePiece offset overflow",
                    )
                })?;
                if end > 256 * 1024 * 1024 {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("in-memory Pipe TsFile '{file_name}' exceeds 256 MiB limit"),
                    ));
                }
                if buf.len() < end {
                    buf.resize(end, 0);
                }
                buf[start..end].copy_from_slice(&piece_bytes);
                Ok(TSStatusCode::SuccessStatus)
            }
            PipePayload::TsFileSealV2 {
                file_name,
                file_length,
                database,
                is_table_model,
            } => {
                let data = guard.in_flight_files.remove(&file_name).unwrap_or_default();
                if data.len() as u64 != file_length {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!(
                            "TsFile '{file_name}' seal length mismatch: expected {file_length}, got {}",
                            data.len()
                        ),
                    ));
                }
                let out_path = self.staging_dir.join(&file_name);
                fs::write(&out_path, &data).map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        format!("write sealed: {e}"),
                    )
                })?;
                guard
                    .sealed_files
                    .push((database, is_table_model, out_path));
                Ok(TSStatusCode::SuccessStatus)
            }
        }
    }

    pub fn sealed_files(&self) -> Vec<(String, bool, PathBuf)> {
        self.state.lock().sealed_files.clone()
    }

    pub fn received_tablet_count(&self) -> usize {
        self.state.lock().received_tablets.len()
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as u32).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_u8(cur: &mut &[u8]) -> Result<u8> {
    if cur.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "unexpected EOF",
        ));
    }
    let v = cur[0];
    *cur = &cur[1..];
    Ok(v)
}

fn read_u32(cur: &mut &[u8]) -> Result<u32> {
    if cur.len() < 4 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "unexpected EOF",
        ));
    }
    let v = u32::from_be_bytes(cur[..4].try_into().unwrap());
    *cur = &cur[4..];
    Ok(v)
}

fn read_u64(cur: &mut &[u8]) -> Result<u64> {
    if cur.len() < 8 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "unexpected EOF",
        ));
    }
    let v = u64::from_be_bytes(cur[..8].try_into().unwrap());
    *cur = &cur[8..];
    Ok(v)
}

fn take_bytes(cur: &mut &[u8], len: usize) -> Result<Vec<u8>> {
    if cur.len() < len {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "unexpected EOF",
        ));
    }
    let v = cur[..len].to_vec();
    *cur = &cur[len..];
    Ok(v)
}

fn read_str(cur: &mut &[u8]) -> Result<String> {
    let len = read_u32(cur)? as usize;
    let bytes = take_bytes(cur, len)?;
    String::from_utf8(bytes)
        .map_err(|e| IoTDBError::status(TSStatusCode::IllegalParameter, format!("utf8: {e}")))
}
