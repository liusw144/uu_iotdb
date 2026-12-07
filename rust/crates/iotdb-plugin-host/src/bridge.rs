// Ported from:
// - iotdb-api/udf-api/src/main/java/org/apache/iotdb/udf/api/UDTF.java
// Zero-copy Arrow IPC columnar batch bridge between Rust DataNode and plugin executors.

use std::collections::BTreeMap;
use std::io::Cursor;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use bytes::Bytes;
use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;

use crate::jvm::PluginKind;

/// Trait implemented by both native Rust plugins and JVM-bridged Arrow IPC plugins.
pub trait PluginExecutor: Send + Sync {
    fn name(&self) -> &str;
    fn kind(&self) -> PluginKind;
    fn execute_batch(&self, input: &RecordBatch) -> Result<RecordBatch>;
}

/// Encodes an Arrow `RecordBatch` into a contiguous Arrow IPC stream buffer
/// suitable for zero-copy DirectByteBuffer / shared-memory handoff to a JVM or worker process.
pub fn encode_batch_ipc(batch: &RecordBatch) -> Result<Bytes> {
    let mut buf = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut buf, batch.schema().as_ref()).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("arrow ipc writer init: {e}"),
            )
        })?;
        writer.write(batch).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("arrow ipc write batch: {e}"),
            )
        })?;
        writer.finish().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("arrow ipc finish: {e}"),
            )
        })?;
    }
    Ok(Bytes::from(buf))
}

/// Decodes a `RecordBatch` from an Arrow IPC stream buffer.
pub fn decode_batch_ipc(buf: &[u8]) -> Result<RecordBatch> {
    let mut reader = StreamReader::try_new(Cursor::new(buf), None).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("arrow ipc reader init: {e}"),
        )
    })?;
    let batch = reader
        .next()
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                "arrow ipc stream contained no record batches",
            )
        })?
        .map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("arrow ipc read batch: {e}"),
            )
        })?;
    Ok(batch)
}

/// Columnar batch bridge that transfers `RecordBatch` payloads via Arrow IPC buffers
/// rather than per-row FFI calls.
pub struct ColumnarBatchBridge;

impl ColumnarBatchBridge {
    /// Executes `executor` across the Arrow IPC boundary:
    /// `RecordBatch -> IPC Bytes -> decode -> executor.execute_batch -> IPC Bytes -> RecordBatch`.
    pub fn invoke_over_ipc(
        executor: &dyn PluginExecutor,
        input: &RecordBatch,
    ) -> Result<RecordBatch> {
        let req_bytes = encode_batch_ipc(input)?;
        let decoded_in = decode_batch_ipc(&req_bytes)?;
        let out_batch = executor.execute_batch(&decoded_in)?;
        let resp_bytes = encode_batch_ipc(&out_batch)?;
        decode_batch_ipc(&resp_bytes)
    }
}

/// Registry of active `PluginExecutor` instances keyed by `(PluginKind, lowercase_name)`.
#[derive(Default)]
pub struct PluginRegistry {
    executors: RwLock<BTreeMap<(PluginKind, String), Arc<dyn PluginExecutor>>>,
}

impl PluginRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, executor: Arc<dyn PluginExecutor>) -> Result<()> {
        let key = (executor.kind(), executor.name().to_ascii_lowercase());
        let mut guard = self.executors.write();
        if guard.contains_key(&key) {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("plugin '{}' already registered", executor.name()),
            ));
        }
        guard.insert(key, executor);
        Ok(())
    }

    pub fn unregister(&self, kind: PluginKind, name: &str) -> Result<()> {
        let key = (kind, name.to_ascii_lowercase());
        if self.executors.write().remove(&key).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::ExecuteStatementError,
                format!("plugin '{name}' not found"),
            ));
        }
        Ok(())
    }

    pub fn get(&self, kind: PluginKind, name: &str) -> Option<Arc<dyn PluginExecutor>> {
        let key = (kind, name.to_ascii_lowercase());
        self.executors.read().get(&key).cloned()
    }

    pub fn list_names(&self, kind: PluginKind) -> Vec<String> {
        self.executors
            .read()
            .values()
            .filter(|e| e.kind() == kind)
            .map(|e| e.name().to_string())
            .collect()
    }
}
