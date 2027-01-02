// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/DataNodeInternalRPCServiceImpl.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/cache/partition/PartitionCache.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use bytes::{Bytes, BytesMut};
use iotdb_common::{
    format_host_port, IoTDBError, Result, TSStatusCode, TimePartitionCalculator, IOTDB_VERSION,
};
use iotdb_confignode::{
    ClusterOverview, ConfigControlClient, ConfigControlRequest, ConfigControlResponse,
    CreateDbStep, CreateTableStep, DataNodeLocation, DataNodeSyncHook, DropDbStep, DropTableStep,
    NodeStatus, PartitionManager, ProcedureKind, RegionReplicaSet, SeriesPartitionExecutor,
};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusGroupType, ConsensusRequest, ConsensusResponse, IoTConsensusNode,
    MultiGroupTcpIoTServer, StateMachine, TcpIoTTransport,
};
use iotdb_schema::{decode_client_serialized_template, MeasurementSpec, SchemaRegion};
use iotdb_sql::{
    parse_sql, parse_tree_sql, Statement, TableAuthStatement, TreeLiteral, TreeStatement,
};
use iotdb_storage::{SnapshotLoader, SnapshotTaker, SNAPSHOT_LOG_FILENAME};
use iotdb_thrift::client::{
    TCreateTimeseriesUsingSchemaTemplateReq, TsAppendSchemaTemplateReq,
    TsCreateAlignedTimeseriesReq, TsCreateMultiTimeseriesReq, TsCreateSchemaTemplateReq,
    TsCreateTimeseriesReq, TsDeleteDataReq, TsDropSchemaTemplateReq, TsExecuteStatementResp,
    TsInsertRecordReq, TsInsertRecordsOfOneDeviceReq, TsInsertRecordsReq, TsInsertStringRecordReq,
    TsInsertStringRecordsOfOneDeviceReq, TsInsertStringRecordsReq, TsInsertTabletReq,
    TsInsertTabletsReq, TsPruneSchemaTemplateReq, TsSetSchemaTemplateReq, TsUnsetSchemaTemplateReq,
};
use iotdb_thrift::common::TsStatus;
use iotdb_thrift::pilota::thrift::binary::TBinaryProtocol;
use iotdb_thrift::pilota::thrift::Message as ThriftMessage;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlparser::ast::{FromTable, SetExpr, Statement as SpStatement, TableFactor};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::SystemPrivilege;
use crate::executor::execute_statement_with_forecast_backend;
use crate::mqtt::MqttMessage;
use crate::ops_sql::parse_load_tsfile_sql;
use crate::prepared::bind_prepared_sql;
use crate::region_migrate::{
    cleanup_migrated_region_local, load_region_snapshot_local, parse_cluster_ops_sql,
    prepare_region_snapshot_local, read_snapshot_chunk_local, receive_snapshot_chunk_local,
    ClusterOpsCommand, RegionSnapshotManifest, SNAPSHOT_CHUNK_BYTES,
};
use crate::rpc::ClientRpcServer;
use crate::session::{ClientSession, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::tree_executor::execute_tree_statement;
use crate::tree_write::{
    execute_tree_create_aligned_timeseries, execute_tree_create_multi_timeseries,
    execute_tree_create_timeseries, execute_tree_ddl_or_insert_sql, execute_tree_delete_data,
    execute_tree_insert_record, execute_tree_insert_records,
    execute_tree_insert_records_of_one_device, execute_tree_insert_string_record,
    execute_tree_insert_string_records, execute_tree_insert_string_records_of_one_device,
    execute_tree_insert_tablet, execute_tree_insert_tablets, write_tree_row, TreeWriteConfig,
};
use crate::tsblock::{TsBlock, TsColumn};
use crate::write::handle_insert_tablet_rpc;

const MAX_INTERNAL_RPC_FRAME: usize = 64 * 1024 * 1024;
const MAX_PENDING_HINTS_PER_NODE: usize = 4096;

/// Cluster write durability / consistency mode (`--write-consistency local|quorum`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum WriteConsistency {
    /// Local WAL durability + asynchronous `IoTConsensus` background replication (default).
    #[default]
    Local,
    /// Synchronous majority replica acknowledgement (`1 + synced_peers >= total / 2 + 1`, RPO=0).
    Quorum,
}

impl WriteConsistency {
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "local" | "async" | "one" => Ok(Self::Local),
            "quorum" | "sync" | "majority" => Ok(Self::Quorum),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid --write-consistency '{other}' (expected 'local' or 'quorum')"),
            )),
        }
    }
}

/// Response returned by [`DataNodeInternalRpcServer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalRpcResponse {
    pub code: i32,
    pub message: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub data_types: Vec<String>,
    #[serde(default)]
    pub ignore_time_stamp: bool,
    #[serde(default)]
    pub tsblock_frames: Vec<Vec<u8>>,
}

impl InternalRpcResponse {
    fn ok() -> Self {
        Self {
            code: TSStatusCode::SuccessStatus.code(),
            message: "OK".to_string(),
            columns: Vec::new(),
            data_types: Vec::new(),
            ignore_time_stamp: true,
            tsblock_frames: Vec::new(),
        }
    }

    fn err(code: i32, message: String) -> Self {
        Self {
            code,
            message,
            columns: Vec::new(),
            data_types: Vec::new(),
            ignore_time_stamp: true,
            tsblock_frames: Vec::new(),
        }
    }

    /// Converts an [`InternalRpcResponse`] into a Thrift [`TsExecuteStatementResp`].
    pub fn into_ts_execute_resp(self) -> TsExecuteStatementResp {
        let has_dataset = !self.columns.is_empty() || !self.tsblock_frames.is_empty();
        TsExecuteStatementResp {
            status: TsStatus {
                code: self.code,
                message: Some(self.message.into()),
                ..Default::default()
            },
            query_id: has_dataset.then_some(1),
            columns: has_dataset.then(|| self.columns.into_iter().map(Into::into).collect()),
            data_type_list: has_dataset
                .then(|| self.data_types.into_iter().map(Into::into).collect()),
            ignore_time_stamp: has_dataset.then_some(self.ignore_time_stamp),
            query_result: has_dataset
                .then(|| self.tsblock_frames.into_iter().map(Bytes::from).collect()),
            more_data: has_dataset.then_some(false),
            ..Default::default()
        }
    }

    /// Builds an [`InternalRpcResponse`] from a local [`TsExecuteStatementResp`].
    pub fn from_ts_execute_resp(resp: TsExecuteStatementResp) -> Self {
        Self {
            code: resp.status.code,
            message: resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "OK".to_string()),
            columns: resp
                .columns
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.to_string())
                .collect(),
            data_types: resp
                .data_type_list
                .unwrap_or_default()
                .into_iter()
                .map(|d| d.to_string())
                .collect(),
            ignore_time_stamp: resp.ignore_time_stamp.unwrap_or(false),
            tsblock_frames: resp
                .query_result
                .unwrap_or_default()
                .into_iter()
                .map(|b| b.to_vec())
                .collect(),
        }
    }
}

/// Encodes any Thrift [`ThriftMessage`] into binary protocol bytes for cross-node forwarding.
pub fn encode_thrift_msg<T: ThriftMessage>(msg: &T) -> Result<Vec<u8>> {
    let mut buf = BytesMut::with_capacity(256);
    let mut oprot = TBinaryProtocol::new(&mut buf, true);
    msg.encode(&mut oprot).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("encode thrift message: {e}"),
        )
    })?;
    Ok(buf.to_vec())
}

/// Decodes binary protocol bytes back into a Thrift [`ThriftMessage`].
pub fn decode_thrift_msg<T: ThriftMessage>(raw: Vec<u8>) -> Result<T> {
    let mut bytes = Bytes::from(raw);
    let mut iprot = TBinaryProtocol::new(&mut bytes, true);
    T::decode(&mut iprot).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("decode thrift message: {e}"),
        )
    })
}

/// Internal RPC commands sent between ConfigNode and DataNodes (`datanode.thrift`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InternalRpcCommand {
    CreateRegion {
        region: RegionReplicaSet,
    },
    DropRegion {
        region_id: ConsensusGroupId,
    },
    InvalidateTableCache {
        database: String,
        table: String,
    },
    InvalidateDatabaseCache {
        database: String,
    },
    ForwardSqlWrite {
        database: String,
        sql: String,
    },
    ForwardInsertTablet {
        device: String,
        timestamps: Vec<i64>,
        measurements: Vec<String>,
        data_types: Vec<String>,
        values_json: Vec<Vec<Value>>,
        is_aligned: bool,
    },
    /// Table-model SQL (DDL, DML, or SELECT) executed strictly locally on a target DataNode.
    ForwardTableSql {
        database: Option<String>,
        sql: String,
        username: String,
    },
    /// Tree-model admin/RBAC SQL (`CREATE USER`, `GRANT`, `SET SYSTEM`, etc.) replicated to peers.
    ForwardTreeAdminSql {
        sql: String,
        username: String,
    },
    /// Native Thrift write/DDL RPC (`insertTablet`, `createTimeseries`, `deleteData`, etc.) forwarded losslessly.
    ForwardThriftWrite {
        method: String,
        is_table: bool,
        database: Option<String>,
        username: String,
        thrift_bytes: Vec<u8>,
    },
    /// Distributed query fragment executed on a remote shard DataNode, returning wire `TsBlock`s.
    ExecuteQueryFragment {
        sql: String,
        username: String,
    },
    /// Durable region-scoped write routed from a non-replica coordinator to a replica's
    /// `IoTConsensusNode` so the replica persists the WAL entry and replicates to peers.
    ReplicateInRegion {
        region: RegionReplicaSet,
        command: Box<InternalRpcCommand>,
    },
    /// Clears all cached schema/data partition entries after topology changes (e.g. migration).
    InvalidateAllPartitions,
    /// Returns the local `IoTConsensusNode`'s current `last_search_index` as ASCII integer in `message`.
    QueryConsensusWatermark {
        region_id: ConsensusGroupId,
    },
    /// Flushes & stages a `SnapshotTaker` TsFile + schema snapshot on the source DataNode and
    /// returns JSON-encoded [`RegionSnapshotManifest`] in `message`.
    PrepareRegionSnapshot {
        transfer_id: String,
        region_id: ConsensusGroupId,
        database: String,
    },
    /// Reads one chunk `[offset .. offset + length)` from a staged snapshot file; returns chunk
    /// bytes in `tsblock_frames[0]` and chunk SHA-256 hex digest in `message`.
    ReadSnapshotChunk {
        transfer_id: String,
        rel_path: String,
        offset: u64,
        length: usize,
    },
    /// Writes a chunk to the target DataNode's snapshot receive staging area, verifying chunk
    /// SHA-256 and (when `is_last_chunk`) full-file SHA-256.
    ReceiveSnapshotChunk {
        transfer_id: String,
        rel_path: String,
        offset: u64,
        data: Vec<u8>,
        chunk_sha256: String,
        is_last_chunk: bool,
        file_sha256: Option<String>,
    },
    /// Restores schema + mounts all verified TsFiles via `SnapshotLoader` on the target DataNode
    /// and opens its `IoTConsensusNode` for `region_id`.
    LoadRegionSnapshot {
        transfer_id: String,
        region_id: ConsensusGroupId,
        database: String,
        peer_ids: Vec<i32>,
    },
    /// Updates consensus peer membership on an existing replica and/or flushes delta WAL entries
    /// from `start_index` to a newly added/migrating replica.
    SyncRegionConsensusPeer {
        region_id: ConsensusGroupId,
        database: String,
        add_peer_id: Option<i32>,
        add_peer_endpoint: Option<String>,
        start_index: Option<u64>,
        flush_peer_id: Option<i32>,
        remove_peer_id: Option<i32>,
    },
    /// Removes temporary snapshot staging files, unregisters `region_id` from consensus, and
    /// safely defer-deletes old TsFiles via `TsFileManager::delete_or_defer_files`.
    CleanupMigratedRegion {
        transfer_id: Option<String>,
        region_id: ConsensusGroupId,
        database: String,
        purge_local_files: bool,
    },
}

/// Parses a REST/tablet data type name into [`TSDataType`].
pub fn parse_tree_data_type(name: &str) -> Result<TSDataType> {
    match name.to_ascii_uppercase().as_str() {
        "BOOLEAN" => Ok(TSDataType::Boolean),
        "INT32" => Ok(TSDataType::Int32),
        "INT64" => Ok(TSDataType::Int64),
        "FLOAT" => Ok(TSDataType::Float),
        "DOUBLE" => Ok(TSDataType::Double),
        "TEXT" => Ok(TSDataType::Text),
        "STRING" => Ok(TSDataType::String),
        "BLOB" => Ok(TSDataType::Blob),
        "OBJECT" => Ok(TSDataType::Object),
        "DATE" => Ok(TSDataType::Date),
        "TIMESTAMP" => Ok(TSDataType::Timestamp),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unknown data type '{other}'"),
        )),
    }
}

/// Converts a JSON literal into a [`TsValue`] of type `dt`.
pub fn json_to_ts_value(v: &Value, dt: TSDataType) -> Option<TsValue> {
    if v.is_null() {
        return None;
    }
    match dt {
        TSDataType::Boolean => v.as_bool().map(TsValue::Boolean),
        TSDataType::Int32 => v.as_i64().map(|i| TsValue::Int32(i as i32)),
        TSDataType::Int64 | TSDataType::Timestamp => v.as_i64().map(TsValue::Int64),
        TSDataType::Float => v.as_f64().map(|f| TsValue::Float(f as f32)),
        TSDataType::Double => v.as_f64().map(TsValue::Double),
        TSDataType::Date => v.as_i64().map(|i| TsValue::Date(i as i32)),
        TSDataType::Blob | TSDataType::Object => v
            .as_str()
            .map(|s| TsValue::Blob(Binary::from_str_utf8(s)))
            .or_else(|| Some(TsValue::Blob(Binary::from_str_utf8(&v.to_string())))),
        _ => v
            .as_str()
            .map(|s| TsValue::Text(Binary::from_str_utf8(s)))
            .or_else(|| Some(TsValue::Text(Binary::from_str_utf8(&v.to_string())))),
    }
}

/// Executes a REST/forwarded `insertTablet` batch directly against the local [`SchemaRegion`]
/// and [`StorageEngine`].
#[allow(clippy::too_many_arguments)]
pub fn execute_tree_insert_tablet_local(
    device: &str,
    timestamps: &[i64],
    measurements: &[String],
    data_types: &[String],
    values_json: &[Vec<Value>],
    is_aligned: bool,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    write_cfg: &TreeWriteConfig,
) -> Result<()> {
    let types: Vec<Option<TSDataType>> = data_types
        .iter()
        .map(|t| parse_tree_data_type(t).map(Some))
        .collect::<Result<Vec<_>>>()?;

    for (row_idx, &ts) in timestamps.iter().enumerate() {
        let mut row_vals = Vec::with_capacity(measurements.len());
        for (col_idx, _) in types.iter().enumerate() {
            let jv = values_json
                .get(col_idx)
                .and_then(|c| c.get(row_idx))
                .unwrap_or(&Value::Null);
            row_vals.push(json_to_ts_value(jv, types[col_idx].unwrap()));
        }
        write_tree_row(
            device,
            ts,
            measurements,
            &types,
            row_vals,
            is_aligned,
            schema,
            storage,
            write_cfg,
        )?;
    }
    Ok(())
}

/// Per-DataNode partition & table-schema metadata cache (`PartitionCache.java`).
#[derive(Debug, Default)]
pub struct ClusterPartitionCache {
    /// `(db, series_slot) -> SchemaRegion`
    schema_partitions: RwLock<HashMap<(String, i32), RegionReplicaSet>>,
    /// `(db, series_slot, time_slot) -> DataRegion`
    data_partitions: RwLock<HashMap<(String, i32, i64), RegionReplicaSet>>,
    /// `(db, table) -> schema_json`
    table_schemas: RwLock<HashMap<(String, String), String>>,
}

impl ClusterPartitionCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_schema_partition(&self, db: &str, series_slot: i32) -> Option<RegionReplicaSet> {
        self.schema_partitions
            .read()
            .get(&(db.to_ascii_lowercase(), series_slot))
            .cloned()
    }

    pub fn put_schema_partition(&self, db: &str, series_slot: i32, region: RegionReplicaSet) {
        self.schema_partitions
            .write()
            .insert((db.to_ascii_lowercase(), series_slot), region);
    }

    pub fn get_data_partition(
        &self,
        db: &str,
        series_slot: i32,
        time_slot: i64,
    ) -> Option<RegionReplicaSet> {
        self.data_partitions
            .read()
            .get(&(db.to_ascii_lowercase(), series_slot, time_slot))
            .cloned()
    }

    pub fn put_data_partition(
        &self,
        db: &str,
        series_slot: i32,
        time_slot: i64,
        region: RegionReplicaSet,
    ) {
        self.data_partitions
            .write()
            .insert((db.to_ascii_lowercase(), series_slot, time_slot), region);
    }

    pub fn put_table_schema(&self, db: &str, table: &str, schema_json: String) {
        self.table_schemas.write().insert(
            (db.to_ascii_lowercase(), table.to_ascii_lowercase()),
            schema_json,
        );
    }

    pub fn get_table_schema(&self, db: &str, table: &str) -> Option<String> {
        self.table_schemas
            .read()
            .get(&(db.to_ascii_lowercase(), table.to_ascii_lowercase()))
            .cloned()
    }

    pub fn invalidate_table(&self, db: &str, table: &str) {
        self.table_schemas
            .write()
            .remove(&(db.to_ascii_lowercase(), table.to_ascii_lowercase()));
    }

    pub fn invalidate_database(&self, db: &str) {
        let lc = db.to_ascii_lowercase();
        self.schema_partitions.write().retain(|(d, _), _| d != &lc);
        self.data_partitions.write().retain(|(d, _, _), _| d != &lc);
        self.table_schemas.write().retain(|(d, _), _| d != &lc);
    }

    /// Clears all cached schema & data partition routes (invoked after online Region migration).
    pub fn clear_all_partitions(&self) {
        self.schema_partitions.write().clear();
        self.data_partitions.write().clear();
    }
}

/// Broadcasts ConfigNode DDL cache sync/invalidation hooks across all registered DataNode caches.
pub struct ClusterCacheBroadcaster {
    caches: RwLock<HashMap<i32, Arc<ClusterPartitionCache>>>,
}

impl Default for ClusterCacheBroadcaster {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterCacheBroadcaster {
    pub fn new() -> Self {
        Self {
            caches: RwLock::new(HashMap::new()),
        }
    }

    pub fn register_datanode(&self, node_id: i32, cache: Arc<ClusterPartitionCache>) {
        self.caches.write().insert(node_id, cache);
    }

    pub fn unregister_datanode(&self, node_id: i32) {
        self.caches.write().remove(&node_id);
    }
}

impl DataNodeSyncHook for ClusterCacheBroadcaster {
    fn sync_table_create(&self, database: &str, table: &str, schema_json: &str) -> Result<()> {
        for cache in self.caches.read().values() {
            cache.put_table_schema(database, table, schema_json.to_string());
        }
        Ok(())
    }

    fn invalidate_table(&self, database: &str, table: &str) -> Result<()> {
        for cache in self.caches.read().values() {
            cache.invalidate_table(database, table);
        }
        Ok(())
    }

    fn invalidate_database(&self, database: &str) -> Result<()> {
        for cache in self.caches.read().values() {
            cache.invalidate_database(database);
        }
        Ok(())
    }
}

/// Routes a write `(database, device_id, timestamp)` to its target `RegionReplicaSet` using
/// local [`ClusterPartitionCache`] first, falling back to ConfigNode [`PartitionManager`].
pub fn route_data_write(
    database: &str,
    device_id: &str,
    timestamp: i64,
    replication_factor: usize,
    cache: &ClusterPartitionCache,
    partition_mgr: &PartitionManager,
) -> Result<RegionReplicaSet> {
    let s_slot = partition_mgr.series_slot(device_id);
    let t_slot = partition_mgr.time_slot(timestamp);
    if let Some(hit) = cache.get_data_partition(database, s_slot, t_slot) {
        return Ok(hit);
    }
    let reg = partition_mgr.get_or_create_data_partition(
        database,
        device_id,
        timestamp,
        replication_factor,
    )?;
    if reg.data_node_ids.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::NoEnoughDataNode,
            "no DataNodes available in target RegionReplicaSet",
        ));
    }
    cache.put_data_partition(database, s_slot, t_slot, reg.clone());
    Ok(reg)
}

/// Real TCP server implementing `DataNodeInternalRPCService` for cross-node SQL write
/// forwarding and cluster partition/schema cache invalidation.
pub struct DataNodeInternalRpcServer {
    server: Arc<ClientRpcServer>,
    partition_cache: Arc<ClusterPartitionCache>,
    consensus: RwLock<Option<Arc<DataRegionConsensusManager>>>,
    security: RwLock<Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>>,
}

impl DataNodeInternalRpcServer {
    pub fn new(server: Arc<ClientRpcServer>, partition_cache: Arc<ClusterPartitionCache>) -> Self {
        Self {
            server,
            partition_cache,
            consensus: RwLock::new(None),
            security: RwLock::new(Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            )),
        }
    }

    /// Configures TLS/mTLS, shared cluster token, and connection concurrency limits on port 10730.
    pub fn set_security(
        &self,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
    ) {
        *self.security.write() = security;
    }

    /// Attaches a durable [`DataRegionConsensusManager`] so `ReplicateInRegion` RPCs forwarded
    /// from non-replica coordinators persist into the local replica's `IoTConsensusNode`.
    pub fn attach_consensus(&self, consensus: Arc<DataRegionConsensusManager>) {
        *self.consensus.write() = Some(consensus);
    }

    pub fn handle_command(&self, cmd: InternalRpcCommand) -> InternalRpcResponse {
        dispatch_internal_command(
            &self.server,
            &self.partition_cache,
            self.consensus.read().as_ref(),
            cmd,
        )
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        use iotdb_common::security::cluster_transport::{
            accept_cluster_stream, read_authed_frame_len_async,
        };
        let sec_snapshot = self.security.read().clone();
        let conn_sem = Arc::new(tokio::sync::Semaphore::new(
            sec_snapshot.effective_max_connections(),
        ));
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                res = listener.accept() => {
                    let (raw_stream, _) = res?;
                    let _ = raw_stream.set_nodelay(true);
                    let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                        drop(raw_stream);
                        continue;
                    };
                    let this = Arc::clone(&self);
                    let sec = this.security.read().clone();
                    tokio::spawn(async move {
                        let _permit = permit;
                        let io_timeout = Duration::from_secs(10);
                        let mut stream = match tokio::time::timeout(
                            io_timeout,
                            accept_cluster_stream(raw_stream, &sec),
                        )
                        .await
                        {
                            Ok(Ok(s)) => s,
                            _ => return,
                        };
                        let len_buf = match tokio::time::timeout(
                            io_timeout,
                            read_authed_frame_len_async(&mut stream, &sec),
                        )
                        .await
                        {
                            Ok(Ok(b)) => b,
                            _ => return,
                        };
                        let len = u32::from_be_bytes(len_buf) as usize;
                        if len == 0 || len > MAX_INTERNAL_RPC_FRAME {
                            return;
                        }
                        let mut buf = vec![0u8; len];
                        if tokio::time::timeout(io_timeout, stream.read_exact(&mut buf))
                            .await
                            .ok()
                            .and_then(|r| r.ok())
                            .is_none()
                        {
                            return;
                        }
                        let resp = match serde_json::from_slice::<InternalRpcCommand>(&buf) {
                            Ok(cmd) => {
                                let srv_clone = Arc::clone(&this);
                                tokio::task::spawn_blocking(move || srv_clone.handle_command(cmd))
                                    .await
                                    .unwrap_or_else(|e| {
                                        InternalRpcResponse::err(
                                            TSStatusCode::InternalServerError.code(),
                                            format!("internal RPC task join error: {e}"),
                                        )
                                    })
                            }
                            Err(e) => InternalRpcResponse::err(
                                TSStatusCode::IllegalParameter.code(),
                                format!("decode InternalRpcCommand: {e}"),
                            ),
                        };
                        if let Ok(out) = serde_json::to_vec(&resp) {
                            let _ = stream.write_all(&(out.len() as u32).to_be_bytes()).await;
                            let _ = stream.write_all(&out).await;
                            let _ = stream.flush().await;
                        }
                    });
                }
            }
        }
        Ok(())
    }
}

/// Dispatches any [`InternalRpcCommand`] including durable consensus and online Region migration
/// commands against the local DataNode runtime.
fn dispatch_internal_command(
    server: &ClientRpcServer,
    partition_cache: &ClusterPartitionCache,
    consensus: Option<&Arc<DataRegionConsensusManager>>,
    cmd: InternalRpcCommand,
) -> InternalRpcResponse {
    match cmd {
        InternalRpcCommand::ReplicateInRegion { region, command } => {
            if let Some(cm) = consensus {
                match cm.commit_data_region_sync(&region, *command) {
                    Ok(resp) => resp,
                    Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
                }
            } else {
                execute_local_internal_command(server, partition_cache, *command)
            }
        }
        InternalRpcCommand::InvalidateAllPartitions => {
            partition_cache.clear_all_partitions();
            InternalRpcResponse::ok()
        }
        InternalRpcCommand::QueryConsensusWatermark { region_id } => {
            let wm = consensus
                .map(|cm| cm.last_search_index_for_group(region_id))
                .unwrap_or(0);
            let mut r = InternalRpcResponse::ok();
            r.message = wm.to_string();
            r
        }
        InternalRpcCommand::PrepareRegionSnapshot {
            transfer_id,
            region_id,
            database,
        } => match prepare_region_snapshot_local(server, &transfer_id, region_id, &database) {
            Ok(manifest) => match serde_json::to_string(&manifest) {
                Ok(json) => {
                    let mut r = InternalRpcResponse::ok();
                    r.message = json;
                    r
                }
                Err(e) => InternalRpcResponse::err(
                    TSStatusCode::InternalServerError.code(),
                    format!("encode RegionSnapshotManifest: {e}"),
                ),
            },
            Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
        },
        InternalRpcCommand::ReadSnapshotChunk {
            transfer_id,
            rel_path,
            offset,
            length,
        } => match read_snapshot_chunk_local(server, &transfer_id, &rel_path, offset, length) {
            Ok((bytes, sha256)) => {
                let mut r = InternalRpcResponse::ok();
                r.message = sha256;
                r.tsblock_frames = vec![bytes];
                r
            }
            Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
        },
        InternalRpcCommand::ReceiveSnapshotChunk {
            transfer_id,
            rel_path,
            offset,
            data,
            chunk_sha256,
            is_last_chunk,
            file_sha256,
        } => match receive_snapshot_chunk_local(
            server,
            &transfer_id,
            &rel_path,
            offset,
            &data,
            &chunk_sha256,
            is_last_chunk,
            file_sha256.as_deref(),
        ) {
            Ok(()) => InternalRpcResponse::ok(),
            Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
        },
        InternalRpcCommand::LoadRegionSnapshot {
            transfer_id,
            region_id,
            database,
            peer_ids,
        } => match load_region_snapshot_local(server, &transfer_id, &database) {
            Ok(restored) => {
                if let Some(cm) = consensus {
                    let peers: BTreeSet<i32> = peer_ids.into_iter().collect();
                    if let Err(e) = cm.get_or_open_group(region_id, &peers, Some(&database)) {
                        return InternalRpcResponse::err(e.status_code().code(), e.to_string());
                    }
                }
                let mut r = InternalRpcResponse::ok();
                r.message = restored.to_string();
                r
            }
            Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
        },
        InternalRpcCommand::SyncRegionConsensusPeer {
            region_id,
            database,
            add_peer_id,
            add_peer_endpoint,
            start_index,
            flush_peer_id,
            remove_peer_id,
        } => {
            if let Some(cm) = consensus {
                if let (Some(pid), Some(ep)) = (add_peer_id, add_peer_endpoint.as_deref()) {
                    if let Err(e) =
                        cm.register_peer_at_watermark(region_id, &database, pid, ep, start_index)
                    {
                        return InternalRpcResponse::err(e.status_code().code(), e.to_string());
                    }
                }
                if let Some(fpid) = flush_peer_id {
                    if let Err(e) = cm.flush_peer_sync(region_id, fpid) {
                        return InternalRpcResponse::err(e.status_code().code(), e.to_string());
                    }
                }
                if let Some(rpid) = remove_peer_id {
                    cm.remove_peer_from_group(region_id, rpid);
                }
            }
            InternalRpcResponse::ok()
        }
        InternalRpcCommand::CleanupMigratedRegion {
            transfer_id,
            region_id,
            database,
            purge_local_files,
        } => {
            if let Some(cm) = consensus {
                cm.unregister_group(region_id);
            }
            match cleanup_migrated_region_local(
                server,
                transfer_id.as_deref(),
                &database,
                purge_local_files,
            ) {
                Ok(()) => InternalRpcResponse::ok(),
                Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
            }
        }
        other => execute_local_internal_command(server, partition_cache, other),
    }
}

/// Executes an [`InternalRpcCommand`] strictly locally against `server` and `partition_cache`.
/// Shared by [`DataNodeInternalRpcServer`] and [`DataRegionIoTStateMachine`] to guarantee
/// identical semantics across direct RPC and durable `IoTConsensus` WAL replay.
fn execute_local_internal_command(
    server: &ClientRpcServer,
    partition_cache: &ClusterPartitionCache,
    cmd: InternalRpcCommand,
) -> InternalRpcResponse {
    match cmd {
        InternalRpcCommand::ForwardSqlWrite { sql, .. } => {
            match execute_tree_ddl_or_insert_sql(
                &sql,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            ) {
                Ok(()) => InternalRpcResponse::ok(),
                Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
            }
        }
        InternalRpcCommand::ForwardInsertTablet {
            device,
            timestamps,
            measurements,
            data_types,
            values_json,
            is_aligned,
        } => {
            match execute_tree_insert_tablet_local(
                &device,
                &timestamps,
                &measurements,
                &data_types,
                &values_json,
                is_aligned,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            ) {
                Ok(()) => InternalRpcResponse::ok(),
                Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
            }
        }
        InternalRpcCommand::ExecuteQueryFragment { sql, username } => {
            let sess = ClientSession {
                session_id: 0,
                username,
                zone_id: "UTC".to_string(),
                database: None,
                sql_dialect: SqlDialect::Tree,
                statement_ids: Default::default(),
            };
            let resp = execute_tree_statement(
                &sql,
                &sess,
                &server.auth,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
                &server.tree_last_cache,
            );
            InternalRpcResponse::from_ts_execute_resp(resp)
        }
        InternalRpcCommand::ForwardTableSql {
            database,
            sql,
            username,
        } => {
            let sid = server.sessions.create_authenticated_session(
                &username,
                "UTC",
                SqlDialect::Table,
                database,
            );
            let stmt_id = server.sessions.request_statement_id(sid).unwrap_or(1);
            let resp = execute_statement_with_forecast_backend(
                &sql,
                sid,
                stmt_id,
                &server.sessions,
                &server.catalog,
                &server.storage,
                Some(&server.auth),
                Some(&server.audit),
                Some(server.forecast_backend()),
            );
            let _ = server.sessions.close_session(sid);
            InternalRpcResponse::from_ts_execute_resp(resp)
        }
        InternalRpcCommand::ForwardTreeAdminSql { sql, username } => {
            let sess = ClientSession {
                session_id: 0,
                username,
                zone_id: "UTC".to_string(),
                database: None,
                sql_dialect: SqlDialect::Tree,
                statement_ids: Default::default(),
            };
            let resp = execute_tree_statement(
                &sql,
                &sess,
                &server.auth,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
                &server.tree_last_cache,
            );
            InternalRpcResponse::from_ts_execute_resp(resp)
        }
        InternalRpcCommand::ForwardThriftWrite {
            method,
            is_table,
            database,
            username,
            thrift_bytes,
        } => match handle_local_thrift_write_on_server(
            server,
            &method,
            is_table,
            database,
            &username,
            thrift_bytes,
        ) {
            Ok(()) => InternalRpcResponse::ok(),
            Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
        },
        InternalRpcCommand::InvalidateTableCache { database, table } => {
            partition_cache.invalidate_table(&database, &table);
            InternalRpcResponse::ok()
        }
        InternalRpcCommand::InvalidateDatabaseCache { database } => {
            partition_cache.invalidate_database(&database);
            InternalRpcResponse::ok()
        }
        InternalRpcCommand::CreateRegion { .. }
        | InternalRpcCommand::DropRegion { .. }
        | InternalRpcCommand::InvalidateAllPartitions
        | InternalRpcCommand::QueryConsensusWatermark { .. }
        | InternalRpcCommand::PrepareRegionSnapshot { .. }
        | InternalRpcCommand::ReadSnapshotChunk { .. }
        | InternalRpcCommand::ReceiveSnapshotChunk { .. }
        | InternalRpcCommand::LoadRegionSnapshot { .. }
        | InternalRpcCommand::SyncRegionConsensusPeer { .. }
        | InternalRpcCommand::CleanupMigratedRegion { .. } => InternalRpcResponse::ok(),
        InternalRpcCommand::ReplicateInRegion { command, .. } => {
            execute_local_internal_command(server, partition_cache, *command)
        }
    }
}

fn handle_local_thrift_write_on_server(
    server: &ClientRpcServer,
    method: &str,
    is_table: bool,
    database: Option<String>,
    username: &str,
    thrift_bytes: Vec<u8>,
) -> Result<()> {
    match method {
        "insertTablet" => {
            let req: TsInsertTabletReq = decode_thrift_msg(thrift_bytes)?;
            if is_table {
                let sess = ClientSession {
                    session_id: 0,
                    username: username.to_string(),
                    zone_id: "UTC".to_string(),
                    database,
                    sql_dialect: SqlDialect::Table,
                    statement_ids: Default::default(),
                };
                handle_insert_tablet_rpc(&req, &sess, &server.catalog, &server.storage)
            } else {
                execute_tree_insert_tablet(
                    &req,
                    &server.tree_schema,
                    &server.storage,
                    &server.tree_write_config,
                )
            }
        }
        "insertTablets" => {
            let req: TsInsertTabletsReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_tablets(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "insertRecord" => {
            let req: TsInsertRecordReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_record(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "insertRecords" => {
            let req: TsInsertRecordsReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_records(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "insertRecordsOfOneDevice" => {
            let req: TsInsertRecordsOfOneDeviceReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_records_of_one_device(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "insertStringRecord" => {
            let req: TsInsertStringRecordReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_string_record(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "insertStringRecords" => {
            let req: TsInsertStringRecordsReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_string_records(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "insertStringRecordsOfOneDevice" => {
            let req: TsInsertStringRecordsOfOneDeviceReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_insert_string_records_of_one_device(
                &req,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            )
        }
        "createTimeseries" => {
            let req: TsCreateTimeseriesReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_create_timeseries(&req, &server.tree_schema)
        }
        "createAlignedTimeseries" => {
            let req: TsCreateAlignedTimeseriesReq = decode_thrift_msg(thrift_bytes)?;
            execute_tree_create_aligned_timeseries(&req, &server.tree_schema)
        }
        "createMultiTimeseries" => {
            let req: TsCreateMultiTimeseriesReq = decode_thrift_msg(thrift_bytes)?;
            let (all_ok, sub) = execute_tree_create_multi_timeseries(&req, &server.tree_schema)?;
            if all_ok {
                Ok(())
            } else {
                let first_err = sub
                    .into_iter()
                    .find(|s| s.code != TSStatusCode::SuccessStatus.code())
                    .map(|s| {
                        (
                            TSStatusCode::from_code(s.code).unwrap_or(TSStatusCode::MultipleError),
                            s.message
                                .map(|m| m.to_string())
                                .unwrap_or_else(|| "createMultiTimeseries partial error".into()),
                        )
                    })
                    .unwrap_or((
                        TSStatusCode::MultipleError,
                        "createMultiTimeseries partial error".into(),
                    ));
                Err(IoTDBError::status(first_err.0, first_err.1))
            }
        }
        "deleteData" => {
            let req: TsDeleteDataReq = decode_thrift_msg(thrift_bytes)?;
            let paths: Vec<String> = req.paths.iter().map(|s| s.to_string()).collect();
            execute_tree_delete_data(
                &paths,
                req.start_time,
                req.end_time,
                &server.tree_schema,
                &server.storage,
                &server.tree_last_cache,
            )
        }
        "createSchemaTemplate" => {
            let req: TsCreateSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            let (decoded_name, is_aligned, specs) =
                decode_client_serialized_template(req.serialized_template.as_ref())?;
            let final_name = if req.name.is_empty() {
                decoded_name
            } else {
                req.name.to_string()
            };
            server
                .tree_schema
                .templates()
                .create_template(final_name, is_aligned, specs)?;
            Ok(())
        }
        "appendSchemaTemplate" => {
            let req: TsAppendSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            let n = req.measurements.len();
            if req.data_types.len() != n || req.encodings.len() != n || req.compressors.len() != n {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "appendSchemaTemplate arrays have mismatched lengths",
                ));
            }
            let mut specs = Vec::with_capacity(n);
            for i in 0..n {
                let dt = TSDataType::deserialize(req.data_types[i] as u8)?;
                let enc = tsfile::enums::TSEncoding::deserialize(req.encodings[i] as u8)?;
                let comp = tsfile::enums::CompressionType::deserialize(req.compressors[i] as u8)?;
                specs.push(MeasurementSpec::new(
                    req.measurements[i].to_string(),
                    dt,
                    enc,
                    comp,
                ));
            }
            server.tree_schema.templates().alter_template_append(
                req.name.as_str(),
                specs,
                &server.tree_schema,
            )
        }
        "pruneSchemaTemplate" => {
            let req: TsPruneSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            server
                .tree_schema
                .templates()
                .prune_template(req.name.as_str(), req.path.as_str())
        }
        "setSchemaTemplate" => {
            let req: TsSetSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            let mount_path = iotdb_common::PartialPath::parse(req.prefix_path.as_str())?;
            server
                .tree_schema
                .templates()
                .set_template(req.template_name.as_str(), &mount_path)
        }
        "unsetSchemaTemplate" => {
            let req: TsUnsetSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            let mount_path = iotdb_common::PartialPath::parse(req.prefix_path.as_str())?;
            server
                .tree_schema
                .templates()
                .unset_template(req.template_name.as_str(), &mount_path)
        }
        "dropSchemaTemplate" => {
            let req: TsDropSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            server
                .tree_schema
                .templates()
                .drop_template(req.template_name.as_str())
        }
        "createTimeseriesUsingSchemaTemplate" => {
            let req: TCreateTimeseriesUsingSchemaTemplateReq = decode_thrift_msg(thrift_bytes)?;
            for dev in &req.device_path_list {
                let dev_path = iotdb_common::PartialPath::parse(dev.as_str())?;
                server
                    .tree_schema
                    .templates()
                    .activate_template(&dev_path, &server.tree_schema)?;
            }
            Ok(())
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported forwarded Thrift write method: {other}"),
        )),
    }
}

/// Persisted payload wrapped inside each `IoTConsensus` WAL entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct ConsensusLogPayload {
    origin_node_id: i32,
    command: InternalRpcCommand,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegionMetaFile {
    database: String,
}

fn is_idempotent_replay_code(code: i32) -> bool {
    matches!(
        TSStatusCode::from_code(code),
        Some(
            TSStatusCode::DatabaseAlreadyExists
                | TSStatusCode::TimeseriesAlreadyExist
                | TSStatusCode::PathAlreadyExist
                | TSStatusCode::TableAlreadyExists
                | TSStatusCode::ColumnAlreadyExists
                | TSStatusCode::DatabaseNotExist
                | TSStatusCode::TableNotExists
                | TSStatusCode::UserAlreadyExist
                | TSStatusCode::RoleAlreadyExist
                | TSStatusCode::UserAlreadyHasRole
                | TSStatusCode::UserNotExist
                | TSStatusCode::RoleNotExist
        )
    )
}

/// `IoTConsensus` [`StateMachine`] for a single `DataRegion` (or `SchemaRegion`) group
/// (`DataRegionStateMachine.java`).
struct DataRegionIoTStateMachine {
    local_node_id: i32,
    server: Arc<ClientRpcServer>,
    partition_cache: Arc<ClusterPartitionCache>,
    database_hint: Arc<RwLock<Option<String>>>,
}

impl StateMachine for DataRegionIoTStateMachine {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let payload: ConsensusLogPayload = serde_json::from_slice(req.as_bytes()).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("decode ConsensusLogPayload: {e}"),
            )
        })?;
        let resp =
            execute_local_internal_command(&self.server, &self.partition_cache, payload.command);
        let is_remote_replay = payload.origin_node_id != self.local_node_id;
        if resp.code == TSStatusCode::SuccessStatus.code()
            || (is_remote_replay && is_idempotent_replay_code(resp.code))
        {
            let encoded = serde_json::to_vec(&resp).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("encode consensus reply: {e}"),
                )
            })?;
            Ok(ConsensusResponse::ok(Some(encoded)))
        } else {
            Err(IoTDBError::status(
                TSStatusCode::from_code(resp.code).unwrap_or(TSStatusCode::WriteProcessError),
                resp.message,
            ))
        }
    }

    fn read(&self, _req: &ConsensusRequest) -> Result<ConsensusResponse> {
        Ok(ConsensusResponse::ok(None))
    }

    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        self.server.storage.flush_all()?;
        let Some(db_key) = self.database_hint.read().clone() else {
            return Ok(());
        };
        if let Some(table_db) = db_key.strip_prefix("table:") {
            if let Some(db_meta) = self.server.catalog.get_database(table_db) {
                let reg = self.server.storage.get_or_open_region(&db_meta)?;
                let mut guard = reg.lock();
                SnapshotTaker::take_snapshot(&mut guard, snapshot_dir)?;
            }
        } else if db_key.starts_with("root.") {
            let reg = self.server.storage.get_or_open_tree_region(&db_key)?;
            let mut guard = reg.lock();
            SnapshotTaker::take_snapshot(&mut guard, snapshot_dir)?;
        }
        Ok(())
    }

    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        if snapshot_dir.join(SNAPSHOT_LOG_FILENAME).exists() {
            SnapshotLoader::load_snapshot(snapshot_dir, self.server.storage.datanode_dir())?;
            if let Some(db_key) = self.database_hint.read().clone() {
                let storage_key = db_key.strip_prefix("table:").unwrap_or(&db_key);
                self.server.storage.invalidate_region_handle(storage_key);
            }
        }
        Ok(())
    }
}

/// Durable per-DataNode `IoTConsensus` manager hosting persistent `iot_wal.redb` logs under
/// `<data_dir>/consensus/{data_region,schema_region}/<id>/` and multiplexing all replication
/// traffic over a single [`MultiGroupTcpIoTServer`] (`--data-consensus-port`).
pub struct DataRegionConsensusManager {
    node_id: RwLock<i32>,
    data_dir: PathBuf,
    server: Arc<ClientRpcServer>,
    partition_cache: Arc<ClusterPartitionCache>,
    transport: Arc<TcpIoTTransport>,
    iot_server: Arc<MultiGroupTcpIoTServer>,
    groups: RwLock<HashMap<ConsensusGroupId, Arc<IoTConsensusNode>>>,
    group_db_hints: RwLock<HashMap<ConsensusGroupId, Arc<RwLock<Option<String>>>>>,
    /// Tracks `peer_id -> backoff_until` so writes never block on dead peers on Windows/Linux TCP.
    peer_backoff: RwLock<HashMap<i32, Instant>>,
    /// Tracks last registered `peer_id -> endpoint` to clear backoff immediately on port/IP change.
    peer_endpoints: RwLock<HashMap<i32, String>>,
    write_consistency: RwLock<WriteConsistency>,
    sync_notify: Arc<tokio::sync::Notify>,
}

const IOT_PEER_CONNECT_TIMEOUT: Duration = Duration::from_millis(400);
const IOT_PEER_FAILURE_BACKOFF: Duration = Duration::from_millis(500);
const IOT_SAFE_PURGE_MIN_RETAINED: usize = 64;

impl DataRegionConsensusManager {
    pub fn new(
        initial_node_id: i32,
        data_dir: PathBuf,
        server: Arc<ClientRpcServer>,
        partition_cache: Arc<ClusterPartitionCache>,
    ) -> Arc<Self> {
        Self::new_with_security(
            initial_node_id,
            data_dir,
            server,
            partition_cache,
            Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            ),
        )
    }

    pub fn new_with_security(
        initial_node_id: i32,
        data_dir: PathBuf,
        server: Arc<ClientRpcServer>,
        partition_cache: Arc<ClusterPartitionCache>,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
    ) -> Arc<Self> {
        let transport =
            Arc::new(TcpIoTTransport::new(IOT_PEER_CONNECT_TIMEOUT).with_security(security));
        let iot_server = MultiGroupTcpIoTServer::new();
        let mgr = Arc::new(Self {
            node_id: RwLock::new(initial_node_id),
            data_dir,
            server,
            partition_cache,
            transport,
            iot_server: Arc::clone(&iot_server),
            groups: RwLock::new(HashMap::new()),
            group_db_hints: RwLock::new(HashMap::new()),
            peer_backoff: RwLock::new(HashMap::new()),
            peer_endpoints: RwLock::new(HashMap::new()),
            write_consistency: RwLock::new(WriteConsistency::Local),
            sync_notify: Arc::new(tokio::sync::Notify::new()),
        });

        let weak: Weak<Self> = Arc::downgrade(&mgr);
        iot_server.set_resolver(Arc::new(move |gid| {
            let Some(strong) = weak.upgrade() else {
                return Err(IoTDBError::status(
                    TSStatusCode::ShutDownError,
                    "DataRegionConsensusManager shut down",
                ));
            };
            strong.get_or_open_group(gid, &BTreeSet::new(), None)
        }));

        if initial_node_id > 0 {
            mgr.reopen_persisted_groups();
        }
        mgr
    }

    pub fn iot_server(&self) -> Arc<MultiGroupTcpIoTServer> {
        Arc::clone(&self.iot_server)
    }

    pub fn transport(&self) -> Arc<TcpIoTTransport> {
        Arc::clone(&self.transport)
    }

    pub fn sync_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.sync_notify)
    }

    pub fn node_id(&self) -> i32 {
        *self.node_id.read()
    }

    pub fn set_write_consistency(&self, consistency: WriteConsistency) {
        *self.write_consistency.write() = consistency;
    }

    pub fn write_consistency(&self) -> WriteConsistency {
        *self.write_consistency.read()
    }

    /// Updates the local DataNode ID (once assigned by ConfigNode) and re-opens any persisted
    /// consensus groups on disk so catch-up replication resumes immediately after restart.
    pub fn set_node_id(&self, new_id: i32) {
        if new_id <= 0 {
            return;
        }
        let changed = {
            let mut guard = self.node_id.write();
            let diff = *guard != new_id;
            *guard = new_id;
            diff
        };
        if changed {
            self.reopen_persisted_groups();
        }
    }

    fn group_storage_dir(&self, gid: ConsensusGroupId) -> PathBuf {
        let sub = match gid.group_type {
            ConsensusGroupType::DataRegion => "data_region",
            ConsensusGroupType::SchemaRegion => "schema_region",
            ConsensusGroupType::ConfigRegion => "config_region",
        };
        self.data_dir
            .join("consensus")
            .join(sub)
            .join(gid.id.to_string())
    }

    /// Scans `<data_dir>/consensus/{schema_region,data_region}/*` and re-opens every persisted
    /// `IoTConsensusNode` so un-replicated WAL entries immediately resume catching up peers.
    pub fn reopen_persisted_groups(&self) {
        let local_id = self.node_id();
        if local_id <= 0 {
            return;
        }
        for (sub, group_type) in [
            ("schema_region", ConsensusGroupType::SchemaRegion),
            ("data_region", ConsensusGroupType::DataRegion),
        ] {
            let base = self.data_dir.join("consensus").join(sub);
            let Ok(entries) = fs::read_dir(&base) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() || !path.join("iot_wal.redb").exists() {
                    continue;
                }
                let Some(id) = entry
                    .file_name()
                    .to_str()
                    .and_then(|s| s.parse::<i32>().ok())
                else {
                    continue;
                };
                let db_hint = fs::read_to_string(path.join("region_meta.json"))
                    .ok()
                    .and_then(|raw| serde_json::from_str::<RegionMetaFile>(&raw).ok())
                    .map(|m| m.database);
                let gid = ConsensusGroupId { group_type, id };
                let _ = self.get_or_open_group(gid, &BTreeSet::new(), db_hint.as_deref());
            }
        }
    }

    /// Updates dynamic peer `data_consensus_port` endpoints and active region memberships from
    /// the latest ConfigNode [`ClusterOverview`].
    pub fn sync_from_overview(&self, ov: &ClusterOverview) {
        let self_id = self.node_id();
        for dn in &ov.data_nodes {
            let peer_id = dn.location.node_id;
            if peer_id == self_id || peer_id <= 0 {
                continue;
            }
            let port = if dn.location.data_consensus_port > 0 {
                dn.location.data_consensus_port
            } else {
                dn.location.internal_port
            };
            if port == 0 {
                continue;
            }
            let ep = format_host_port(&dn.location.internal_ip, port);
            let endpoint_changed = {
                let mut map = self.peer_endpoints.write();
                let changed = map.get(&peer_id).map(String::as_str) != Some(ep.as_str());
                if changed {
                    map.insert(peer_id, ep.clone());
                }
                changed
            };
            if endpoint_changed {
                self.transport.register_peer_endpoint(peer_id, ep);
                self.peer_backoff.write().remove(&peer_id);
                self.sync_notify.notify_one();
            } else if dn.status == NodeStatus::Running {
                // Node transitioned back to Running -> allow immediate retry on next tick.
                self.peer_backoff.write().remove(&peer_id);
            }
        }

        if self_id <= 0 {
            return;
        }
        // Keep peer membership in sync for any already-open DataRegions owned by this DataNode.
        let open_ids: Vec<ConsensusGroupId> = self.groups.read().keys().copied().collect();
        for reg in &ov.regions {
            if reg.data_node_ids.contains(&self_id) && open_ids.contains(&reg.region_id) {
                let peers: BTreeSet<i32> = reg
                    .data_node_ids
                    .iter()
                    .copied()
                    .filter(|&id| id != self_id)
                    .collect();
                if let Some(node) = self.groups.read().get(&reg.region_id).cloned() {
                    let _ = node.ensure_remote_peers(&peers);
                }
                if let Some(hint) = self.group_db_hints.read().get(&reg.region_id).cloned() {
                    *hint.write() = Some(reg.database.clone());
                }
            }
        }
    }

    /// Returns (or lazily opens) the persistent [`IoTConsensusNode`] for `gid`.
    pub fn get_or_open_group(
        &self,
        gid: ConsensusGroupId,
        remote_peers: &BTreeSet<i32>,
        database_hint: Option<&str>,
    ) -> Result<Arc<IoTConsensusNode>> {
        if let Some(existing) = self.groups.read().get(&gid).cloned() {
            if !remote_peers.is_empty() {
                existing.ensure_remote_peers(remote_peers)?;
            }
            if let Some(db) = database_hint {
                if let Some(h) = self.group_db_hints.read().get(&gid) {
                    *h.write() = Some(db.to_string());
                }
            }
            return Ok(existing);
        }

        let mut guard = self.groups.write();
        if let Some(existing) = guard.get(&gid).cloned() {
            if !remote_peers.is_empty() {
                existing.ensure_remote_peers(remote_peers)?;
            }
            return Ok(existing);
        }

        let local_id = self.node_id();
        let dir = self.group_storage_dir(gid);
        fs::create_dir_all(&dir)?;
        if let Some(db) = database_hint {
            let meta_path = dir.join("region_meta.json");
            if let Ok(raw) = serde_json::to_vec(&RegionMetaFile {
                database: db.to_string(),
            }) {
                let _ = fs::write(meta_path, raw);
            }
        }
        let hint_cell = Arc::new(RwLock::new(database_hint.map(str::to_string)));
        let sm = Arc::new(DataRegionIoTStateMachine {
            local_node_id: local_id,
            server: Arc::clone(&self.server),
            partition_cache: Arc::clone(&self.partition_cache),
            database_hint: Arc::clone(&hint_cell),
        });
        let scoped_transport = self.transport.scoped(gid);
        let node = Arc::new(IoTConsensusNode::open(
            local_id,
            gid,
            &dir,
            remote_peers.clone(),
            sm,
            scoped_transport,
        )?);
        guard.insert(gid, Arc::clone(&node));
        self.group_db_hints.write().insert(gid, hint_cell);
        self.iot_server.register_group(Arc::clone(&node));
        Ok(node)
    }

    fn sync_node_best_effort(&self, node: &IoTConsensusNode, respect_backoff: bool) {
        let now = Instant::now();
        let peers: Vec<i32> = node.peer_sync_snapshot().keys().copied().collect();
        for peer_id in peers {
            if respect_backoff {
                if let Some(&until) = self.peer_backoff.read().get(&peer_id) {
                    if now < until {
                        continue;
                    }
                }
            }
            match node.sync_peer(peer_id) {
                Ok(()) => {
                    self.peer_backoff.write().remove(&peer_id);
                }
                Err(_) => {
                    self.peer_backoff
                        .write()
                        .insert(peer_id, Instant::now() + IOT_PEER_FAILURE_BACKOFF);
                }
            }
        }
    }

    /// Commits a write locally and durably appends it to the `DataRegion`'s `iot_wal.redb`,
    /// then replicates immediately to healthy peers (non-blocking for backed-off dead peers)
    /// and notifies the background catch-up loop.
    pub fn commit_data_region_sync(
        &self,
        region: &RegionReplicaSet,
        command: InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        let self_id = self.node_id();
        let remote_peers: BTreeSet<i32> = region
            .data_node_ids
            .iter()
            .copied()
            .filter(|&id| id != self_id)
            .collect();
        let node =
            self.get_or_open_group(region.region_id, &remote_peers, Some(&region.database))?;
        let payload = serde_json::to_vec(&ConsensusLogPayload {
            origin_node_id: self_id,
            command,
        })
        .map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode ConsensusLogPayload: {e}"),
            )
        })?;
        let resp = if self.write_consistency() == WriteConsistency::Quorum {
            // Synchronous majority replication (RPO=0): persists WAL-first locally and waits
            // for quorum peer acks before returning success.
            node.write_quorum(ConsensusRequest(payload))?
        } else {
            let (_idx, r) = node.write_local_only(ConsensusRequest(payload))?;
            self.sync_node_best_effort(&node, true);
            self.sync_notify.notify_one();
            r
        };

        match resp.payload {
            Some(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("decode consensus reply: {e}"),
                )
            }),
            None => Ok(InternalRpcResponse::ok()),
        }
    }

    /// Commits a cluster DDL command durably into `SchemaRegion(0)` so offline DataNodes receive
    /// schema changes before replaying `DataRegion` writes even after coordinator restarts.
    pub fn commit_schema_ddl_sync(
        &self,
        all_peers: &BTreeSet<i32>,
        command: InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        let self_id = self.node_id();
        let remote_peers: BTreeSet<i32> = all_peers
            .iter()
            .copied()
            .filter(|&id| id != self_id)
            .collect();
        let node =
            self.get_or_open_group(ConsensusGroupId::schema_region(0), &remote_peers, None)?;
        let payload = serde_json::to_vec(&ConsensusLogPayload {
            origin_node_id: self_id,
            command,
        })
        .map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode schema ConsensusLogPayload: {e}"),
            )
        })?;
        let resp = if self.write_consistency() == WriteConsistency::Quorum {
            // Synchronous majority replication (RPO=0): persists WAL-first locally and waits
            // for quorum peer acks before returning success.
            node.write_quorum(ConsensusRequest(payload))?
        } else {
            let (_idx, r) = node.write_local_only(ConsensusRequest(payload))?;
            self.sync_node_best_effort(&node, true);
            self.sync_notify.notify_one();
            r
        };

        match resp.payload {
            Some(bytes) => serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("decode schema consensus reply: {e}"),
                )
            }),
            None => Ok(InternalRpcResponse::ok()),
        }
    }

    /// Background catch-up pass: replicates all pending `SchemaRegion` logs first, then all
    /// `DataRegion` logs, and purges WAL entries safely acknowledged by every replica.
    pub fn sync_all_groups(&self) {
        let mut ordered: Vec<(ConsensusGroupId, Arc<IoTConsensusNode>)> = self
            .groups
            .read()
            .iter()
            .map(|(&gid, node)| (gid, Arc::clone(node)))
            .collect();
        // Always replay SchemaRegion DDL before DataRegion data writes.
        ordered.sort_by_key(|(gid, _)| match gid.group_type {
            ConsensusGroupType::SchemaRegion => (0u8, gid.id),
            ConsensusGroupType::DataRegion => (1u8, gid.id),
            ConsensusGroupType::ConfigRegion => (2u8, gid.id),
        });

        for (_, node) in ordered {
            self.sync_node_best_effort(&node, false);
            if node.retained_log_count() >= IOT_SAFE_PURGE_MIN_RETAINED {
                let _ = node.purge_safe_logs();
            }
        }
    }

    /// Snapshot of currently open consensus group IDs (useful for diagnostics & tests).
    pub fn open_group_ids(&self) -> Vec<ConsensusGroupId> {
        self.groups.read().keys().copied().collect()
    }

    /// Returns the highest locally assigned `search_index` for `gid` (`0` if unopened/empty).
    pub fn last_search_index_for_group(&self, gid: ConsensusGroupId) -> u64 {
        self.groups
            .read()
            .get(&gid)
            .map(|n| n.last_search_index())
            .unwrap_or(0)
    }

    /// Registers a peer endpoint and attaches `peer_id` to `gid`'s `IoTConsensusNode` at an
    /// explicit `start_index` (or `0` if unspecified).
    pub fn register_peer_at_watermark(
        &self,
        gid: ConsensusGroupId,
        database: &str,
        peer_id: i32,
        peer_endpoint: &str,
        start_index: Option<u64>,
    ) -> Result<()> {
        if peer_id == self.node_id() {
            return Ok(());
        }
        self.transport
            .register_peer_endpoint(peer_id, peer_endpoint.to_string());
        self.peer_endpoints
            .write()
            .insert(peer_id, peer_endpoint.to_string());
        self.peer_backoff.write().remove(&peer_id);

        let node = self.get_or_open_group(gid, &BTreeSet::new(), Some(database))?;
        if let Some(wm) = start_index {
            node.register_peer_at_index(peer_id, wm)?;
        } else {
            let mut set = BTreeSet::new();
            set.insert(peer_id);
            node.ensure_remote_peers(&set)?;
        }
        Ok(())
    }

    /// Synchronously flushes all pending WAL entries of `gid` to `peer_id` (used during live
    /// Region migration catch-up).
    pub fn flush_peer_sync(&self, gid: ConsensusGroupId, peer_id: i32) -> Result<()> {
        if peer_id == self.node_id() {
            return Ok(());
        }
        let Some(node) = self.groups.read().get(&gid).cloned() else {
            return Ok(());
        };
        node.sync_peer(peer_id)?;
        self.peer_backoff.write().remove(&peer_id);
        Ok(())
    }

    /// Removes `peer_id` from `gid`'s `IoTConsensusNode` after migration completes.
    pub fn remove_peer_from_group(&self, gid: ConsensusGroupId, peer_id: i32) {
        if let Some(node) = self.groups.read().get(&gid).cloned() {
            node.remove_remote_peer(peer_id);
        }
    }

    /// Unregisters `gid` from this DataNode's `MultiGroupTcpIoTServer` and consensus registry
    /// after its replica has been migrated away.
    pub fn unregister_group(&self, gid: ConsensusGroupId) {
        self.groups.write().remove(&gid);
        self.group_db_hints.write().remove(&gid);
        self.iot_server.unregister_group(gid);
    }
}

/// Real TCP client for forwarding [`InternalRpcCommand`] frames to remote DataNodes.
pub struct DataNodeInternalRpcClient;

impl DataNodeInternalRpcClient {
    pub async fn send(addr: SocketAddr, cmd: &InternalRpcCommand) -> Result<InternalRpcResponse> {
        Self::send_with_security(
            addr,
            cmd,
            &iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(),
        )
        .await
    }

    pub async fn send_with_security(
        addr: SocketAddr,
        cmd: &InternalRpcCommand,
        security: &iotdb_common::security::cluster_transport::ClusterSecurityConfig,
    ) -> Result<InternalRpcResponse> {
        let raw_stream =
            tokio::time::timeout(Duration::from_millis(1500), TcpStream::connect(addr))
                .await
                .map_err(|_| {
                    IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("connect timeout to DataNode internal RPC {addr}"),
                    )
                })?
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("connect to DataNode internal RPC {addr}: {e}"),
                    )
                })?;
        let ep_str = addr.to_string();
        Self::exchange_on_stream(raw_stream, &ep_str, security, cmd).await
    }

    /// Resolves `endpoint` (`host:port` or `[ipv6]:port`) dynamically via DNS and sends `cmd`
    /// over TCP, probing all resolved addresses for dual-stack IPv6/IPv4 compatibility.
    pub async fn send_endpoint(
        endpoint: &str,
        cmd: &InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        Self::send_endpoint_with_security(
            endpoint,
            cmd,
            &iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(),
        )
        .await
    }

    pub async fn send_endpoint_with_security(
        endpoint: &str,
        cmd: &InternalRpcCommand,
        security: &iotdb_common::security::cluster_transport::ClusterSecurityConfig,
    ) -> Result<InternalRpcResponse> {
        let addrs: Vec<SocketAddr> = tokio::net::lookup_host(endpoint)
            .await
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("resolve DataNode internal endpoint {endpoint}: {e}"),
                )
            })?
            .collect();
        if addrs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("no socket address for DataNode endpoint {endpoint}"),
            ));
        }
        let mut last_err: Option<IoTDBError> = None;
        for sock in addrs {
            let raw =
                match tokio::time::timeout(Duration::from_millis(1500), TcpStream::connect(sock))
                    .await
                {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        last_err = Some(IoTDBError::status(
                            TSStatusCode::InternalRequestTimeOut,
                            format!("connect to DataNode internal RPC {sock}: {e}"),
                        ));
                        continue;
                    }
                    Err(_) => {
                        last_err = Some(IoTDBError::status(
                            TSStatusCode::InternalRequestTimeOut,
                            format!("connect timeout to DataNode internal RPC {sock}"),
                        ));
                        continue;
                    }
                };
            match Self::exchange_on_stream(raw, endpoint, security, cmd).await {
                Ok(resp) => return Ok(resp),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("no reachable address for DataNode endpoint {endpoint}"),
            )
        }))
    }

    async fn exchange_on_stream(
        raw_stream: TcpStream,
        endpoint: &str,
        security: &iotdb_common::security::cluster_transport::ClusterSecurityConfig,
        cmd: &InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        use iotdb_common::security::cluster_transport::{
            connect_cluster_stream, write_cluster_token_async,
        };
        let _ = raw_stream.set_nodelay(true);
        let mut stream = connect_cluster_stream(raw_stream, endpoint, security).await?;
        let payload = serde_json::to_vec(cmd).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode cmd: {e}"),
            )
        })?;
        tokio::time::timeout(Duration::from_secs(5), async {
            write_cluster_token_async(&mut stream, security).await?;
            stream
                .write_all(&(payload.len() as u32).to_be_bytes())
                .await?;
            stream.write_all(&payload).await?;
            stream.flush().await?;

            let mut len_buf = [0u8; 4];
            stream.read_exact(&mut len_buf).await?;
            let len = u32::from_be_bytes(len_buf) as usize;
            if len == 0 || len > MAX_INTERNAL_RPC_FRAME {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("invalid internal RPC response frame size {len}"),
                ));
            }
            let mut buf = vec![0u8; len];
            stream.read_exact(&mut buf).await?;
            Ok(buf)
        })
        .await
        .map_err(|_| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "DataNode internal RPC I/O timeout",
            )
        })?
        .map_err(IoTDBError::from)
        .and_then(|buf| {
            serde_json::from_slice(&buf).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("decode resp: {e}"),
                )
            })
        })
    }
}

/// Merged result returned by [`DistributedTcpExchange::query_shards`].
#[derive(Debug, Clone)]
pub struct DistributedQueryResult {
    pub columns: Vec<String>,
    pub data_types: Vec<String>,
    pub block: TsBlock,
    /// Total response payload bytes received across all shards (columns + data_types + TsBlocks).
    pub wire_bytes_transferred: usize,
    /// `true` when the query executed via two-phase partial aggregation pushdown instead of raw
    /// point pull.
    pub used_two_phase_agg: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TwoPhaseAggKind {
    Count,
    Sum,
    Avg,
    MinValue,
    MaxValue,
    FirstValue,
    LastValue,
    MinTime,
    MaxTime,
}

impl TwoPhaseAggKind {
    fn parse(name: &str) -> Option<Self> {
        match name.trim().to_ascii_lowercase().as_str() {
            "count" => Some(Self::Count),
            "sum" => Some(Self::Sum),
            "avg" => Some(Self::Avg),
            "min_value" | "min" => Some(Self::MinValue),
            "max_value" | "max" => Some(Self::MaxValue),
            "first_value" => Some(Self::FirstValue),
            "last_value" => Some(Self::LastValue),
            "min_time" => Some(Self::MinTime),
            "max_time" => Some(Self::MaxTime),
            _ => None,
        }
    }

    fn display_name(self) -> &'static str {
        match self {
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Avg => "avg",
            Self::MinValue => "min_value",
            Self::MaxValue => "max_value",
            Self::FirstValue => "first_value",
            Self::LastValue => "last_value",
            Self::MinTime => "min_time",
            Self::MaxTime => "max_time",
        }
    }
}

#[derive(Debug, Clone)]
struct TwoPhaseAggItem {
    kind: TwoPhaseAggKind,
    arg_expr: String,
    alias: Option<String>,
}

#[derive(Debug, Clone)]
struct TwoPhaseAggPlan {
    items: Vec<TwoPhaseAggItem>,
    partial_sql: String,
}

fn parse_single_agg_call(expr: &str) -> Option<(TwoPhaseAggKind, String)> {
    let trimmed = expr.trim();
    let open = trimmed.find('(')?;
    if !trimmed.ends_with(')') {
        return None;
    }
    let fn_name = trimmed[..open].trim();
    let inner = trimmed[open + 1..trimmed.len() - 1].trim();
    if inner.is_empty() || inner.contains('(') || inner.contains(')') || inner.contains(',') {
        return None;
    }
    let kind = TwoPhaseAggKind::parse(fn_name)?;
    Some((kind, inner.to_string()))
}

fn plan_two_phase_tree_aggregation(sql: &str) -> Option<TwoPhaseAggPlan> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Ok(TreeStatement::Select(sel)) = parse_tree_sql(trimmed) else {
        return None;
    };
    if sel.is_last
        || sel.group_by.is_some()
        || sel.having.is_some()
        || sel.fill.is_some()
        || sel.align_by_device
        || sel.into_clause.is_some()
        || sel.select_items.is_empty()
    {
        return None;
    }

    let mut items = Vec::with_capacity(sel.select_items.len());
    let mut partial_exprs: Vec<String> = Vec::new();
    let mut seen_partial: BTreeSet<String> = BTreeSet::new();

    let mut push_partial = |func: &str, arg: &str| {
        let expr = format!("{func}({arg})");
        let key = expr.to_ascii_lowercase();
        if seen_partial.insert(key) {
            partial_exprs.push(expr);
        }
    };

    for si in &sel.select_items {
        let (kind, arg_expr) = parse_single_agg_call(&si.expr)?;
        match kind {
            TwoPhaseAggKind::Count => push_partial("COUNT", &arg_expr),
            TwoPhaseAggKind::Sum => push_partial("SUM", &arg_expr),
            TwoPhaseAggKind::Avg => {
                push_partial("SUM", &arg_expr);
                push_partial("COUNT", &arg_expr);
            }
            TwoPhaseAggKind::MinValue => push_partial("MIN_VALUE", &arg_expr),
            TwoPhaseAggKind::MaxValue => push_partial("MAX_VALUE", &arg_expr),
            TwoPhaseAggKind::FirstValue => {
                push_partial("MIN_TIME", &arg_expr);
                push_partial("FIRST_VALUE", &arg_expr);
            }
            TwoPhaseAggKind::LastValue => {
                push_partial("MAX_TIME", &arg_expr);
                push_partial("LAST_VALUE", &arg_expr);
            }
            TwoPhaseAggKind::MinTime => push_partial("MIN_TIME", &arg_expr),
            TwoPhaseAggKind::MaxTime => push_partial("MAX_TIME", &arg_expr),
        }
        items.push(TwoPhaseAggItem {
            kind,
            arg_expr,
            alias: si.alias.clone(),
        });
    }

    let mut partial_sql = format!(
        "SELECT {} FROM {}",
        partial_exprs.join(", "),
        sel.from_paths.join(", ")
    );
    if let Some(ref w) = sel.where_clause {
        partial_sql.push_str(" WHERE ");
        partial_sql.push_str(w);
    }

    Some(TwoPhaseAggPlan { items, partial_sql })
}

fn response_wire_bytes(resp: &InternalRpcResponse) -> usize {
    let frames: usize = resp.tsblock_frames.iter().map(Vec::len).sum();
    let cols: usize = resp.columns.iter().map(String::len).sum();
    let dts: usize = resp.data_types.iter().map(String::len).sum();
    frames + cols + dts
}

fn ts_value_as_f64(v: &TsValue) -> Option<f64> {
    match v {
        TsValue::Int32(i) | TsValue::Date(i) => Some(*i as f64),
        TsValue::Int64(i) | TsValue::Timestamp(i) => Some(*i as f64),
        TsValue::Float(f) => Some(*f as f64),
        TsValue::Double(d) => Some(*d),
        _ => None,
    }
}

fn cmp_ts_values_global(a: &TsValue, b: &TsValue) -> std::cmp::Ordering {
    match (a, b) {
        (TsValue::Boolean(x), TsValue::Boolean(y)) => x.cmp(y),
        (TsValue::Text(x), TsValue::Text(y))
        | (TsValue::String(x), TsValue::String(y))
        | (TsValue::Blob(x), TsValue::Blob(y)) => x.cmp(y),
        _ => match (ts_value_as_f64(a), ts_value_as_f64(b)) {
            (Some(x), Some(y)) => x.total_cmp(&y),
            _ => format!("{a:?}").cmp(&format!("{b:?}")),
        },
    }
}

fn parse_partial_col_header(col: &str) -> Option<(String, String)> {
    let open = col.find('(')?;
    if !col.ends_with(')') {
        return None;
    }
    let func = col[..open].trim().to_ascii_lowercase();
    let path = col[open + 1..col.len() - 1].trim().to_string();
    if func.is_empty() || path.is_empty() {
        return None;
    }
    Some((func, path))
}

fn arg_matches_series_path(arg: &str, full_path: &str) -> bool {
    let a = arg.trim();
    if a == "*" || a == "**" {
        return true;
    }
    if full_path.eq_ignore_ascii_case(a) {
        return true;
    }
    if let Some(suffix) = full_path.strip_suffix(a) {
        if suffix.ends_with('.') {
            return true;
        }
    }
    // Wildcard suffix such as `d1.*`
    if let Some(prefix) = a.strip_suffix(".*") {
        return full_path.contains(prefix);
    }
    false
}

#[derive(Default)]
struct SeriesGlobalAgg {
    count: Option<i64>,
    sum: Option<f64>,
    min_val: Option<(TSDataType, TsValue)>,
    max_val: Option<(TSDataType, TsValue)>,
    min_time: Option<i64>,
    max_time: Option<i64>,
    first_val: Option<(i64, TSDataType, TsValue)>,
    last_val: Option<(i64, TSDataType, TsValue)>,
    sample_type: Option<TSDataType>,
}

/// Parallel TCP MPP Exchange coordinator: fans out a SQL query fragment to all target
/// shard DataNodes over real TCP (`DataNodeInternalRpcClient`), automatically pushing down
/// two-phase partial aggregations (`COUNT / SUM / AVG / MIN_VALUE / MAX_VALUE / FIRST_VALUE /
/// LAST_VALUE / MIN_TIME / MAX_TIME`) when eligible, or merging raw `TsBlock` rows in
/// ascending timestamp order.
pub struct DistributedTcpExchange;

impl DistributedTcpExchange {
    /// Executes `sql` in parallel on every DataNode internal RPC endpoint in `shard_addrs`,
    /// automatically applying two-phase aggregation pushdown for eligible global aggregate queries.
    pub async fn query_shards(
        shard_addrs: &[SocketAddr],
        sql: &str,
        username: &str,
    ) -> Result<DistributedQueryResult> {
        let two_phase = plan_two_phase_tree_aggregation(sql);
        let shard_sql = two_phase
            .as_ref()
            .map(|p| p.partial_sql.as_str())
            .unwrap_or(sql);

        let mut tasks = Vec::with_capacity(shard_addrs.len());
        for &addr in shard_addrs {
            let cmd = InternalRpcCommand::ExecuteQueryFragment {
                sql: shard_sql.to_string(),
                username: username.to_string(),
            };
            tasks.push(tokio::spawn(async move {
                DataNodeInternalRpcClient::send(addr, &cmd).await
            }));
        }
        Self::collect_and_merge_tasks(tasks, two_phase.as_ref()).await
    }

    /// Executes `sql` in parallel across DNS `host:port` endpoints, automatically applying
    /// two-phase aggregation pushdown when eligible.
    pub async fn query_shards_endpoints(
        shard_endpoints: &[String],
        sql: &str,
        username: &str,
    ) -> Result<DistributedQueryResult> {
        let two_phase = plan_two_phase_tree_aggregation(sql);
        let shard_sql = two_phase
            .as_ref()
            .map(|p| p.partial_sql.as_str())
            .unwrap_or(sql);

        let mut tasks = Vec::with_capacity(shard_endpoints.len());
        for ep in shard_endpoints {
            let endpoint = ep.clone();
            let cmd = InternalRpcCommand::ExecuteQueryFragment {
                sql: shard_sql.to_string(),
                username: username.to_string(),
            };
            tasks.push(tokio::spawn(async move {
                DataNodeInternalRpcClient::send_endpoint(&endpoint, &cmd).await
            }));
        }
        Self::collect_and_merge_tasks(tasks, two_phase.as_ref()).await
    }

    async fn collect_and_merge_tasks(
        tasks: Vec<tokio::task::JoinHandle<Result<InternalRpcResponse>>>,
        two_phase: Option<&TwoPhaseAggPlan>,
    ) -> Result<DistributedQueryResult> {
        let mut responses = Vec::with_capacity(tasks.len());
        for task in tasks {
            let resp = task.await.map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("exchange shard task join error: {e}"),
                )
            })??;
            responses.push(resp);
        }
        match two_phase {
            Some(plan) => Self::merge_two_phase_agg(plan, responses),
            None => Self::merge_responses(responses),
        }
    }

    fn merge_two_phase_agg(
        plan: &TwoPhaseAggPlan,
        responses: Vec<InternalRpcResponse>,
    ) -> Result<DistributedQueryResult> {
        let mut wire_bytes_transferred = 0usize;
        let mut series_order: Vec<String> = Vec::new();
        let mut aggs: HashMap<String, SeriesGlobalAgg> = HashMap::new();

        for resp in responses {
            wire_bytes_transferred += response_wire_bytes(&resp);
            if resp.code != TSStatusCode::SuccessStatus.code() {
                return Err(IoTDBError::status(
                    TSStatusCode::from_code(resp.code)
                        .unwrap_or(TSStatusCode::ExecuteStatementError),
                    resp.message,
                ));
            }
            if resp.columns.is_empty() || resp.tsblock_frames.is_empty() {
                continue;
            }
            let blk = TsBlock::deserialize_from_bytes(&resp.tsblock_frames[0])?;
            if blk.position_count() == 0 {
                continue;
            }

            // Collect this shard's partial values so `min_time` / `max_time` pair with
            // `first_value` / `last_value` from the exact same shard.
            let mut shard_min_times: HashMap<String, i64> = HashMap::new();
            let mut shard_max_times: HashMap<String, i64> = HashMap::new();
            let mut shard_entries: Vec<(String, String, TSDataType, Option<TsValue>)> =
                Vec::with_capacity(resp.columns.len());

            for (c_idx, col_name) in resp.columns.iter().enumerate() {
                let Some((func, path)) = parse_partial_col_header(col_name) else {
                    continue;
                };
                let Some(col) = blk.columns.get(c_idx) else {
                    continue;
                };
                let val_opt = col.values.first().cloned().flatten();
                if !series_order.contains(&path) {
                    series_order.push(path.clone());
                }
                if func == "min_time" {
                    if let Some(TsValue::Int64(t)) = val_opt {
                        shard_min_times.insert(path.clone(), t);
                    }
                } else if func == "max_time" {
                    if let Some(TsValue::Int64(t)) = val_opt {
                        shard_max_times.insert(path.clone(), t);
                    }
                }
                shard_entries.push((func, path, col.data_type, val_opt));
            }

            for (func, path, dt, val_opt) in shard_entries {
                let acc = aggs.entry(path.clone()).or_default();
                match func.as_str() {
                    "count" => {
                        if let Some(TsValue::Int64(c)) = val_opt {
                            *acc.count.get_or_insert(0) += c;
                        }
                    }
                    "sum" => {
                        if let Some(v) = val_opt.as_ref().and_then(ts_value_as_f64) {
                            *acc.sum.get_or_insert(0.0) += v;
                        }
                    }
                    "min_value" => {
                        acc.sample_type.get_or_insert(dt);
                        if let Some(v) = val_opt {
                            let replace = acc
                                .min_val
                                .as_ref()
                                .is_none_or(|(_, cur)| cmp_ts_values_global(&v, cur).is_lt());
                            if replace {
                                acc.min_val = Some((dt, v));
                            }
                        }
                    }
                    "max_value" => {
                        acc.sample_type.get_or_insert(dt);
                        if let Some(v) = val_opt {
                            let replace = acc
                                .max_val
                                .as_ref()
                                .is_none_or(|(_, cur)| cmp_ts_values_global(&v, cur).is_gt());
                            if replace {
                                acc.max_val = Some((dt, v));
                            }
                        }
                    }
                    "min_time" => {
                        if let Some(TsValue::Int64(t)) = val_opt {
                            acc.min_time = Some(acc.min_time.map_or(t, |cur| cur.min(t)));
                        }
                    }
                    "max_time" => {
                        if let Some(TsValue::Int64(t)) = val_opt {
                            acc.max_time = Some(acc.max_time.map_or(t, |cur| cur.max(t)));
                        }
                    }
                    "first_value" => {
                        acc.sample_type.get_or_insert(dt);
                        if let (Some(t), Some(v)) = (shard_min_times.get(&path).copied(), val_opt) {
                            let replace = acc
                                .first_val
                                .as_ref()
                                .is_none_or(|(cur_t, _, _)| t < *cur_t);
                            if replace {
                                acc.first_val = Some((t, dt, v));
                            }
                        }
                    }
                    "last_value" => {
                        acc.sample_type.get_or_insert(dt);
                        if let (Some(t), Some(v)) = (shard_max_times.get(&path).copied(), val_opt) {
                            let replace =
                                acc.last_val.as_ref().is_none_or(|(cur_t, _, _)| t > *cur_t);
                            if replace {
                                acc.last_val = Some((t, dt, v));
                            }
                        }
                    }
                    _ => {}
                }
            }
        }

        let mut out_cols = Vec::new();
        let mut out_types = Vec::new();
        let mut ts_columns = Vec::new();

        for item in &plan.items {
            let matched: Vec<&String> = series_order
                .iter()
                .filter(|p| arg_matches_series_path(&item.arg_expr, p))
                .collect();
            for path in &matched {
                let Some(acc) = aggs.get(*path) else {
                    continue;
                };
                let col_label = if matched.len() == 1 {
                    item.alias
                        .clone()
                        .unwrap_or_else(|| format!("{}({})", item.kind.display_name(), path))
                } else {
                    format!("{}({})", item.kind.display_name(), path)
                };
                let (dt, val) = match item.kind {
                    TwoPhaseAggKind::Count => (
                        TSDataType::Int64,
                        Some(TsValue::Int64(acc.count.unwrap_or(0))),
                    ),
                    TwoPhaseAggKind::Sum => (TSDataType::Double, acc.sum.map(TsValue::Double)),
                    TwoPhaseAggKind::Avg => {
                        let v = match (acc.sum, acc.count) {
                            (Some(s), Some(c)) if c > 0 => Some(TsValue::Double(s / c as f64)),
                            _ => None,
                        };
                        (TSDataType::Double, v)
                    }
                    TwoPhaseAggKind::MinValue => match &acc.min_val {
                        Some((dt, v)) => (*dt, Some(v.clone())),
                        None => (acc.sample_type.unwrap_or(TSDataType::Double), None),
                    },
                    TwoPhaseAggKind::MaxValue => match &acc.max_val {
                        Some((dt, v)) => (*dt, Some(v.clone())),
                        None => (acc.sample_type.unwrap_or(TSDataType::Double), None),
                    },
                    TwoPhaseAggKind::FirstValue => match &acc.first_val {
                        Some((_, dt, v)) => (*dt, Some(v.clone())),
                        None => (acc.sample_type.unwrap_or(TSDataType::Double), None),
                    },
                    TwoPhaseAggKind::LastValue => match &acc.last_val {
                        Some((_, dt, v)) => (*dt, Some(v.clone())),
                        None => (acc.sample_type.unwrap_or(TSDataType::Double), None),
                    },
                    TwoPhaseAggKind::MinTime => {
                        (TSDataType::Int64, acc.min_time.map(TsValue::Int64))
                    }
                    TwoPhaseAggKind::MaxTime => {
                        (TSDataType::Int64, acc.max_time.map(TsValue::Int64))
                    }
                };
                out_cols.push(col_label);
                out_types.push(dt.as_java_name().to_string());
                ts_columns.push(TsColumn::new(dt, vec![val]));
            }
        }

        let times = if ts_columns.is_empty() {
            Vec::new()
        } else {
            vec![0i64]
        };
        let block = TsBlock::new(times, ts_columns)?;
        Ok(DistributedQueryResult {
            columns: out_cols,
            data_types: out_types,
            block,
            wire_bytes_transferred,
            used_two_phase_agg: true,
        })
    }

    fn merge_responses(responses: Vec<InternalRpcResponse>) -> Result<DistributedQueryResult> {
        let mut wire_bytes_transferred = 0usize;
        let mut columns: Vec<String> = Vec::new();
        let mut data_types: Vec<String> = Vec::new();
        let mut col_types: Vec<TSDataType> = Vec::new();
        let mut merged_rows: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
        let mut seq_fallback: i64 = 0;

        for resp in responses {
            wire_bytes_transferred += response_wire_bytes(&resp);
            if resp.code != TSStatusCode::SuccessStatus.code() {
                return Err(IoTDBError::status(
                    TSStatusCode::from_code(resp.code)
                        .unwrap_or(TSStatusCode::ExecuteStatementError),
                    resp.message,
                ));
            }
            if columns.is_empty() && !resp.columns.is_empty() {
                columns = resp.columns.clone();
                data_types = resp.data_types.clone();
            }
            for raw in &resp.tsblock_frames {
                let blk = TsBlock::deserialize_from_bytes(raw)?;
                if blk.position_count() == 0 {
                    continue;
                }
                if col_types.is_empty() {
                    col_types = blk.columns.iter().map(|c| c.data_type).collect();
                }
                let col_cnt = col_types.len();
                for row_idx in 0..blk.position_count() {
                    let ts = if resp.ignore_time_stamp {
                        seq_fallback += 1;
                        seq_fallback
                    } else {
                        blk.times.get(row_idx).copied().unwrap_or_else(|| {
                            seq_fallback += 1;
                            seq_fallback
                        })
                    };
                    let entry = merged_rows.entry(ts).or_insert_with(|| vec![None; col_cnt]);
                    for (c_idx, col) in blk.columns.iter().enumerate().take(col_cnt) {
                        if let Some(val) = &col.values[row_idx] {
                            entry[c_idx] = Some(val.clone());
                        }
                    }
                }
            }
        }

        let row_cnt = merged_rows.len();
        let mut times = Vec::with_capacity(row_cnt);
        let mut cols: Vec<Vec<Option<TsValue>>> = col_types
            .iter()
            .map(|_| Vec::with_capacity(row_cnt))
            .collect();
        for (ts, vals) in merged_rows {
            times.push(ts);
            for (c_idx, v) in vals.into_iter().enumerate() {
                cols[c_idx].push(v);
            }
        }
        let ts_columns = col_types
            .into_iter()
            .zip(cols)
            .map(|(dt, vals)| TsColumn::new(dt, vals))
            .collect();
        let block = TsBlock::new(times, ts_columns)?;

        Ok(DistributedQueryResult {
            columns,
            data_types,
            block,
            wire_bytes_transferred,
            used_two_phase_agg: false,
        })
    }
}

/// Multi-process DataNode cluster coordinator runtime wired to `--seed-config-node`.
pub struct ClusterRuntime {
    node_id: RwLock<i32>,
    pub seed_config_nodes: Vec<String>,
    pub advertise_host: String,
    pub client_rpc_port: u16,
    pub internal_port: u16,
    pub data_consensus_port: u16,
    pub data_replication_factor: usize,
    pub data_dir: PathBuf,
    pub partition_cache: Arc<ClusterPartitionCache>,
    overview: RwLock<Option<ClusterOverview>>,
    pending_hints: RwLock<HashMap<i32, Vec<InternalRpcCommand>>>,
    consensus: RwLock<Option<Arc<DataRegionConsensusManager>>>,
    security: RwLock<Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>>,
    write_consistency: RwLock<WriteConsistency>,
    series_exec: SeriesPartitionExecutor,
    time_calc: TimePartitionCalculator,
}

impl ClusterRuntime {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        configured_node_id: i32,
        seed_config_nodes: Vec<String>,
        advertise_host: String,
        client_rpc_port: u16,
        internal_port: u16,
        data_replication_factor: usize,
        data_dir: PathBuf,
        partition_cache: Arc<ClusterPartitionCache>,
    ) -> Self {
        let initial_id = if configured_node_id > 0 {
            configured_node_id
        } else {
            Self::load_persisted_node_id(&data_dir).unwrap_or(0)
        };
        Self {
            node_id: RwLock::new(initial_id),
            seed_config_nodes,
            advertise_host,
            client_rpc_port,
            internal_port,
            data_consensus_port: internal_port,
            data_replication_factor: data_replication_factor.max(1),
            data_dir,
            partition_cache,
            overview: RwLock::new(None),
            pending_hints: RwLock::new(HashMap::new()),
            consensus: RwLock::new(None),
            security: RwLock::new(Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            )),
            write_consistency: RwLock::new(WriteConsistency::Local),
            series_exec: SeriesPartitionExecutor::default(),
            time_calc: TimePartitionCalculator::new(0, 604_800_000),
        }
    }

    /// Configures cluster write consistency (`Local` vs `Quorum`).
    pub fn with_write_consistency(self, consistency: WriteConsistency) -> Self {
        *self.write_consistency.write() = consistency;
        self
    }

    pub fn write_consistency(&self) -> WriteConsistency {
        *self.write_consistency.read()
    }

    /// Configures TLS/mTLS and shared cluster token for all outbound cluster RPCs.
    pub fn with_security(
        self,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
    ) -> Self {
        *self.security.write() = security;
        self
    }

    pub fn security(
        &self,
    ) -> Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig> {
        self.security.read().clone()
    }

    async fn call_confignode(&self, req: &ConfigControlRequest) -> Result<ConfigControlResponse> {
        let sec = self.security();
        ConfigControlClient::call_any_with_security(&self.seed_config_nodes, req, &sec).await
    }

    async fn send_internal_ep(
        &self,
        ep: &str,
        cmd: &InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        let sec = self.security();
        DataNodeInternalRpcClient::send_endpoint_with_security(ep, cmd, &sec).await
    }

    /// Configures the advertised `--data-consensus-port` for durable `IoTConsensus` replication.
    pub fn with_data_consensus_port(mut self, port: u16) -> Self {
        if port > 0 {
            self.data_consensus_port = port;
        }
        self
    }

    /// Attaches a durable [`DataRegionConsensusManager`] replacing volatile in-memory hints.
    pub fn attach_consensus(&self, consensus: Arc<DataRegionConsensusManager>) {
        consensus.set_write_consistency(self.write_consistency());
        let nid = self.node_id();
        if nid > 0 {
            consensus.set_node_id(nid);
        }
        if let Some(ov) = self.overview.read().as_ref() {
            consensus.sync_from_overview(ov);
        }
        *self.consensus.write() = Some(consensus);
    }

    pub fn consensus_manager(&self) -> Option<Arc<DataRegionConsensusManager>> {
        self.consensus.read().clone()
    }

    pub fn node_id(&self) -> i32 {
        *self.node_id.read()
    }

    pub fn set_write_consistency(&self, consistency: WriteConsistency) {
        *self.write_consistency.write() = consistency;
    }

    pub fn cached_overview(&self) -> Option<ClusterOverview> {
        self.overview.read().clone()
    }

    fn load_persisted_node_id(data_dir: &Path) -> Option<i32> {
        fs::read_to_string(data_dir.join("cluster_node_id"))
            .ok()
            .and_then(|s| s.trim().parse::<i32>().ok())
            .filter(|&id| id > 0)
    }

    fn persist_node_id(&self, id: i32) {
        let _ = fs::create_dir_all(&self.data_dir);
        let _ = fs::write(self.data_dir.join("cluster_node_id"), id.to_string());
    }

    pub fn is_registered(&self) -> bool {
        self.node_id() > 0 && self.overview.read().is_some()
    }

    /// Registers this DataNode against ConfigNode Leader and caches its assigned node ID & overview.
    pub async fn register_once(&self) -> Result<i32> {
        let cur_id = self.node_id();
        let loc = DataNodeLocation {
            node_id: cur_id,
            client_rpc_ip: self.advertise_host.clone(),
            client_rpc_port: self.client_rpc_port,
            internal_ip: self.advertise_host.clone(),
            internal_port: self.internal_port,
            mpp_port: self.internal_port,
            data_consensus_port: self.data_consensus_port,
            schema_consensus_port: self.data_consensus_port,
        };
        let cores = std::thread::available_parallelism()
            .map(|n| n.get() as u32)
            .unwrap_or(1);
        let req = ConfigControlRequest::RegisterDataNode {
            location: loc,
            cpu_cores: cores,
            max_memory_bytes: 2 * 1024 * 1024 * 1024,
        };
        match self.call_confignode(&req).await? {
            ConfigControlResponse::RegisteredDataNode { node_id, overview } => {
                *self.node_id.write() = node_id;
                self.persist_node_id(node_id);
                if let Some(cm) = self.consensus_manager() {
                    cm.set_node_id(node_id);
                    cm.sync_from_overview(&overview);
                }
                *self.overview.write() = Some(overview);
                Ok(node_id)
            }
            ConfigControlResponse::Error { code, message } => Err(IoTDBError::status(
                TSStatusCode::from_code(code).unwrap_or(TSStatusCode::InternalServerError),
                message,
            )),
            other => Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("unexpected ConfigNode register response: {other:?}"),
            )),
        }
    }

    /// Sends periodic heartbeat to ConfigNode Leader, refreshes overview, and replays queued
    /// replication hints to peer DataNodes that have recovered.
    pub async fn heartbeat_and_replay_hints(&self) {
        let nid = self.node_id();
        if nid <= 0 {
            if let Err(e) = self.register_once().await {
                debug!("DataNode registration retry pending: {e}");
            }
            return;
        }
        let resp = self
            .call_confignode(&ConfigControlRequest::Heartbeat { node_id: nid })
            .await;
        match resp {
            Ok(ConfigControlResponse::Overview(ov)) => {
                if let Some(cm) = self.consensus_manager() {
                    cm.sync_from_overview(&ov);
                }
                *self.overview.write() = Some(ov);
            }
            Ok(ConfigControlResponse::Error { message, .. }) if message.contains("re-register") => {
                let _ = self.register_once().await;
            }
            Err(e) => {
                debug!(node_id = nid, "DataNode heartbeat pending: {e}");
            }
            _ => {}
        }

        // Flush pending hinted-handoff writes to Running peer DataNodes.
        let targets: Vec<(i32, String, Vec<InternalRpcCommand>)> = {
            let ov_guard = self.overview.read();
            let Some(ov) = ov_guard.as_ref() else {
                return;
            };
            let mut hints = self.pending_hints.write();
            let mut ready = Vec::new();
            let ready_ids: Vec<i32> = hints
                .keys()
                .copied()
                .filter(|id| {
                    ov.data_nodes
                        .iter()
                        .any(|dn| dn.location.node_id == *id && dn.status == NodeStatus::Running)
                })
                .collect();
            for id in ready_ids {
                if let Some(dn) = ov.data_nodes.iter().find(|d| d.location.node_id == id) {
                    if let Some(cmds) = hints.remove(&id) {
                        if !cmds.is_empty() {
                            ready.push((
                                id,
                                format_host_port(
                                    &dn.location.internal_ip,
                                    dn.location.internal_port,
                                ),
                                cmds,
                            ));
                        }
                    }
                }
            }
            ready
        };

        for (target_id, ep, cmds) in targets {
            let mut remaining = Vec::new();
            let mut failed = false;
            for cmd in cmds {
                if failed {
                    remaining.push(cmd);
                    continue;
                }
                match self.send_internal_ep(&ep, &cmd).await {
                    Ok(r) if r.code == TSStatusCode::SuccessStatus.code() => {}
                    _ => {
                        failed = true;
                        remaining.push(cmd);
                    }
                }
            }
            if !remaining.is_empty() {
                let mut hints = self.pending_hints.write();
                let q = hints.entry(target_id).or_default();
                let mut combined = remaining;
                combined.append(q);
                combined.truncate(MAX_PENDING_HINTS_PER_NODE);
                *q = combined;
            }
        }
    }

    pub async fn refresh_overview(&self) -> Option<ClusterOverview> {
        if let Ok(ConfigControlResponse::Overview(ov)) = self
            .call_confignode(&ConfigControlRequest::GetClusterOverview)
            .await
        {
            if let Some(cm) = self.consensus_manager() {
                cm.sync_from_overview(&ov);
            }
            *self.overview.write() = Some(ov.clone());
            return Some(ov);
        }
        self.overview.read().clone()
    }

    fn queue_hint(&self, target_dn: i32, cmd: InternalRpcCommand) {
        let mut hints = self.pending_hints.write();
        let q = hints.entry(target_dn).or_default();
        if q.len() < MAX_PENDING_HINTS_PER_NODE {
            q.push(cmd);
        }
    }

    fn dn_endpoint_from_overview(ov: &ClusterOverview, node_id: i32) -> Option<String> {
        ov.data_nodes
            .iter()
            .find(|d| d.location.node_id == node_id)
            .map(|d| format_host_port(&d.location.internal_ip, d.location.internal_port))
    }

    fn dn_iot_endpoint_from_overview(ov: &ClusterOverview, node_id: i32) -> Option<String> {
        ov.data_nodes
            .iter()
            .find(|d| d.location.node_id == node_id)
            .map(|d| {
                let p = if d.location.data_consensus_port > 0 {
                    d.location.data_consensus_port
                } else {
                    d.location.internal_port
                };
                format_host_port(&d.location.internal_ip, p)
            })
    }

    async fn send_internal_to_dn(
        &self,
        server: &Arc<ClientRpcServer>,
        ov: &ClusterOverview,
        dn_id: i32,
        cmd: InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        if dn_id == self.node_id() {
            let srv = Arc::clone(server);
            let cache = Arc::clone(&self.partition_cache);
            let cm = self.consensus_manager();
            tokio::task::spawn_blocking(move || {
                dispatch_internal_command(&srv, &cache, cm.as_ref(), cmd)
            })
            .await
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("local internal RPC task join error: {e}"),
                )
            })
        } else {
            let ep = Self::dn_endpoint_from_overview(ov, dn_id).ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("no internal RPC endpoint found for DataNode {dn_id}"),
                )
            })?;
            self.send_internal_ep(&ep, &cmd).await
        }
    }

    async fn broadcast_partition_cache_invalidation(&self, ov: &ClusterOverview) {
        self.partition_cache.clear_all_partitions();
        let self_id = self.node_id();
        let sec = self.security();
        let mut tasks = Vec::new();
        for dn in &ov.data_nodes {
            if dn.location.node_id == self_id || dn.status != NodeStatus::Running {
                continue;
            }
            let ep = format_host_port(&dn.location.internal_ip, dn.location.internal_port);
            let sec_c = Arc::clone(&sec);
            tasks.push(tokio::spawn(async move {
                let _ = DataNodeInternalRpcClient::send_endpoint_with_security(
                    &ep,
                    &InternalRpcCommand::InvalidateAllPartitions,
                    &sec_c,
                )
                .await;
            }));
        }
        for t in tasks {
            let _ = t.await;
        }
    }

    async fn call_config_control_overview(
        &self,
        req: &ConfigControlRequest,
    ) -> Result<ClusterOverview> {
        match self.call_confignode(req).await? {
            ConfigControlResponse::Overview(ov) => {
                if let Some(cm) = self.consensus_manager() {
                    cm.sync_from_overview(&ov);
                }
                *self.overview.write() = Some(ov.clone());
                Ok(ov)
            }
            ConfigControlResponse::Error { code, message } => Err(IoTDBError::status(
                TSStatusCode::from_code(code).unwrap_or(TSStatusCode::InternalServerError),
                message,
            )),
            other => Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("unexpected ConfigNode control response: {other:?}"),
            )),
        }
    }

    /// Streams a verified TsFile + schema snapshot from `source_dn` to `target_dn` in 256 KiB
    /// chunks with per-chunk and full-file SHA-256 verification, loads it on `target_dn`, commits
    /// `ExtendRegion` in ConfigNode Raft, and replays all in-flight incremental writes captured
    /// since before snapshot start.
    async fn stream_snapshot_and_extend_region(
        &self,
        server: &Arc<ClientRpcServer>,
        ov: &ClusterOverview,
        region: &RegionReplicaSet,
        source_dn: i32,
        target_dn: i32,
    ) -> Result<(String, ClusterOverview)> {
        let to_iot_ep = Self::dn_iot_endpoint_from_overview(ov, target_dn).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::NoEnoughDataNode,
                format!("target DataNode {target_dn} not found in ClusterOverview"),
            )
        })?;

        // Capture pre-snapshot WAL watermarks on every existing replica so concurrent in-flight
        // writes during snapshot streaming are replayed losslessly to `target_dn`.
        let mut pre_watermarks: BTreeMap<i32, u64> = BTreeMap::new();
        for &dn_id in &region.data_node_ids {
            if let Ok(r) = self
                .send_internal_to_dn(
                    server,
                    ov,
                    dn_id,
                    InternalRpcCommand::QueryConsensusWatermark {
                        region_id: region.region_id,
                    },
                )
                .await
            {
                if r.code == TSStatusCode::SuccessStatus.code() {
                    let wm = r.message.trim().parse::<u64>().unwrap_or(0);
                    pre_watermarks.insert(dn_id, wm);
                }
            }
        }

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let transfer_id = format!(
            "mig_r{}_{source_dn}_to_{target_dn}_{nanos}",
            region.region_id.id
        );

        // Phase 1: Flush + SnapshotTaker + SHA-256 manifest on source_dn.
        let prep = self
            .send_internal_to_dn(
                server,
                ov,
                source_dn,
                InternalRpcCommand::PrepareRegionSnapshot {
                    transfer_id: transfer_id.clone(),
                    region_id: region.region_id,
                    database: region.database.clone(),
                },
            )
            .await?;
        if prep.code != TSStatusCode::SuccessStatus.code() {
            return Err(IoTDBError::status(
                TSStatusCode::from_code(prep.code).unwrap_or(TSStatusCode::StorageEngineError),
                prep.message,
            ));
        }
        let manifest: RegionSnapshotManifest =
            serde_json::from_str(&prep.message).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("decode RegionSnapshotManifest: {e}"),
                )
            })?;

        // Phase 2: Chunked streaming transfer (256 KiB chunks, per-chunk + full-file SHA-256).
        for file_entry in &manifest.files {
            if file_entry.size_bytes == 0 {
                let recv = self
                    .send_internal_to_dn(
                        server,
                        ov,
                        target_dn,
                        InternalRpcCommand::ReceiveSnapshotChunk {
                            transfer_id: transfer_id.clone(),
                            rel_path: file_entry.rel_path.clone(),
                            offset: 0,
                            data: Vec::new(),
                            chunk_sha256: file_entry.sha256.clone(),
                            is_last_chunk: true,
                            file_sha256: Some(file_entry.sha256.clone()),
                        },
                    )
                    .await?;
                if recv.code != TSStatusCode::SuccessStatus.code() {
                    return Err(IoTDBError::status(
                        TSStatusCode::from_code(recv.code)
                            .unwrap_or(TSStatusCode::StorageEngineError),
                        recv.message,
                    ));
                }
                continue;
            }

            let mut offset = 0u64;
            while offset < file_entry.size_bytes {
                let remain = (file_entry.size_bytes - offset) as usize;
                let chunk_len = remain.min(SNAPSHOT_CHUNK_BYTES);
                let read_resp = self
                    .send_internal_to_dn(
                        server,
                        ov,
                        source_dn,
                        InternalRpcCommand::ReadSnapshotChunk {
                            transfer_id: transfer_id.clone(),
                            rel_path: file_entry.rel_path.clone(),
                            offset,
                            length: chunk_len,
                        },
                    )
                    .await?;
                if read_resp.code != TSStatusCode::SuccessStatus.code() {
                    return Err(IoTDBError::status(
                        TSStatusCode::from_code(read_resp.code)
                            .unwrap_or(TSStatusCode::StorageEngineError),
                        read_resp.message,
                    ));
                }
                let data = read_resp
                    .tsblock_frames
                    .into_iter()
                    .next()
                    .unwrap_or_default();
                let chunk_sha = read_resp.message;
                let next_offset = offset + data.len() as u64;
                let is_last = next_offset >= file_entry.size_bytes;

                let recv = self
                    .send_internal_to_dn(
                        server,
                        ov,
                        target_dn,
                        InternalRpcCommand::ReceiveSnapshotChunk {
                            transfer_id: transfer_id.clone(),
                            rel_path: file_entry.rel_path.clone(),
                            offset,
                            data,
                            chunk_sha256: chunk_sha,
                            is_last_chunk: is_last,
                            file_sha256: is_last.then(|| file_entry.sha256.clone()),
                        },
                    )
                    .await?;
                if recv.code != TSStatusCode::SuccessStatus.code() {
                    return Err(IoTDBError::status(
                        TSStatusCode::from_code(recv.code)
                            .unwrap_or(TSStatusCode::StorageEngineError),
                        recv.message,
                    ));
                }
                if next_offset == offset {
                    break;
                }
                offset = next_offset;
            }
        }

        // Phase 3: SnapshotLoader mount + open IoTConsensus group on target_dn.
        let load_resp = self
            .send_internal_to_dn(
                server,
                ov,
                target_dn,
                InternalRpcCommand::LoadRegionSnapshot {
                    transfer_id: transfer_id.clone(),
                    region_id: region.region_id,
                    database: region.database.clone(),
                    peer_ids: region.data_node_ids.clone(),
                },
            )
            .await?;
        if load_resp.code != TSStatusCode::SuccessStatus.code() {
            return Err(IoTDBError::status(
                TSStatusCode::from_code(load_resp.code).unwrap_or(TSStatusCode::StorageEngineError),
                load_resp.message,
            ));
        }

        // Phase 4a: Atomically extend RegionReplicaSet in ConfigNode Raft, broadcast partition
        // invalidation, and synchronously catch up all in-flight incremental writes to target_dn.
        let extended_ov = self
            .call_config_control_overview(&ConfigControlRequest::ExtendRegion {
                region_id: region.region_id,
                to_dn_id: target_dn,
            })
            .await?;
        self.broadcast_partition_cache_invalidation(&extended_ov)
            .await;

        for &dn_id in &region.data_node_ids {
            let wm = pre_watermarks.get(&dn_id).copied().unwrap_or(0);
            let sync_resp = self
                .send_internal_to_dn(
                    server,
                    &extended_ov,
                    dn_id,
                    InternalRpcCommand::SyncRegionConsensusPeer {
                        region_id: region.region_id,
                        database: region.database.clone(),
                        add_peer_id: Some(target_dn),
                        add_peer_endpoint: Some(to_iot_ep.clone()),
                        start_index: Some(wm),
                        flush_peer_id: Some(target_dn),
                        remove_peer_id: None,
                    },
                )
                .await?;
            if sync_resp.code != TSStatusCode::SuccessStatus.code() {
                return Err(IoTDBError::status(
                    TSStatusCode::from_code(sync_resp.code)
                        .unwrap_or(TSStatusCode::WriteProcessError),
                    sync_resp.message,
                ));
            }
        }

        Ok((transfer_id, extended_ov))
    }

    /// Executes `MIGRATE REGION <region_id> FROM <from_dn> TO <to_dn>` end-to-end with zero
    /// write downtime: snapshot + SHA-256 streaming transfer -> `ExtendRegion` + in-flight delta
    /// catch-up -> `RemoveRegion` -> final delta flush -> safe deferred source cleanup.
    pub async fn migrate_region_e2e(
        &self,
        server: &Arc<ClientRpcServer>,
        region_id: i32,
        from_dn: i32,
        to_dn: i32,
    ) -> Result<()> {
        if from_dn == to_dn {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "source and target DataNode IDs must differ",
            ));
        }
        let ov = self.refresh_overview().await.ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "unable to fetch ClusterOverview from ConfigNode",
            )
        })?;
        let region = ov
            .regions
            .iter()
            .find(|r| r.region_id.id == region_id)
            .cloned()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("region {region_id} not found"),
                )
            })?;
        if !region.data_node_ids.contains(&from_dn) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("DataNode {from_dn} does not host region {region_id}"),
            ));
        }
        if region.data_node_ids.contains(&to_dn) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("DataNode {to_dn} already hosts region {region_id}"),
            ));
        }
        if !ov
            .data_nodes
            .iter()
            .any(|d| d.location.node_id == to_dn && d.status == NodeStatus::Running)
        {
            return Err(IoTDBError::status(
                TSStatusCode::NoEnoughDataNode,
                format!("target DataNode {to_dn} is not Running"),
            ));
        }

        let (transfer_id, _extended_ov) = self
            .stream_snapshot_and_extend_region(server, &ov, &region, from_dn, to_dn)
            .await?;

        // Phase 4b: Atomically commit removal of `from_dn` from RegionReplicaSet in ConfigNode Raft
        // and invalidate partition caches on every DataNode so no new writes route to `from_dn`.
        let final_ov = self
            .call_config_control_overview(&ConfigControlRequest::RemoveRegion {
                region_id: region.region_id,
                from_dn_id: from_dn,
            })
            .await?;
        self.broadcast_partition_cache_invalidation(&final_ov).await;

        // Final delta flush from `from_dn` -> `to_dn` for any write that entered `from_dn` right
        // before partition cache invalidation completed, guaranteeing zero data loss.
        let _ = self
            .send_internal_to_dn(
                server,
                &final_ov,
                from_dn,
                InternalRpcCommand::SyncRegionConsensusPeer {
                    region_id: region.region_id,
                    database: region.database.clone(),
                    add_peer_id: None,
                    add_peer_endpoint: None,
                    start_index: None,
                    flush_peer_id: Some(to_dn),
                    remove_peer_id: None,
                },
            )
            .await;

        // Phase 5: Remove `from_dn` from remaining replicas' consensus peer sets and safely
        // defer-delete old TsFiles on `from_dn` (only if `from_dn` hosts no other region of the DB).
        let surviving_peers: Vec<i32> = final_ov
            .regions
            .iter()
            .find(|r| r.region_id == region.region_id)
            .map(|r| r.data_node_ids.clone())
            .unwrap_or_default();
        for dn_id in surviving_peers {
            let _ = self
                .send_internal_to_dn(
                    server,
                    &final_ov,
                    dn_id,
                    InternalRpcCommand::SyncRegionConsensusPeer {
                        region_id: region.region_id,
                        database: region.database.clone(),
                        add_peer_id: None,
                        add_peer_endpoint: None,
                        start_index: None,
                        flush_peer_id: None,
                        remove_peer_id: Some(from_dn),
                    },
                )
                .await;
        }
        let still_hosts_same_db = final_ov.regions.iter().any(|r| {
            r.region_id != region.region_id
                && r.database == region.database
                && r.data_node_ids.contains(&from_dn)
        });
        let _ = self
            .send_internal_to_dn(
                server,
                &final_ov,
                from_dn,
                InternalRpcCommand::CleanupMigratedRegion {
                    transfer_id: Some(transfer_id),
                    region_id: region.region_id,
                    database: region.database.clone(),
                    purge_local_files: !still_hosts_same_db,
                },
            )
            .await;

        info!(
            region_id = region_id,
            from_dn = from_dn,
            to_dn = to_dn,
            "Completed online Region migration with SHA-256 snapshot verification"
        );
        Ok(())
    }

    /// Executes `EXTEND REGION <region_id> TO <to_dn>` end-to-end with real TsFile snapshot
    /// streaming and incremental WAL catch-up.
    pub async fn extend_region_e2e(
        &self,
        server: &Arc<ClientRpcServer>,
        region_id: i32,
        to_dn: i32,
    ) -> Result<()> {
        let ov = self.refresh_overview().await.ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "unable to fetch ClusterOverview from ConfigNode",
            )
        })?;
        let region = ov
            .regions
            .iter()
            .find(|r| r.region_id.id == region_id)
            .cloned()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("region {region_id} not found"),
                )
            })?;
        if region.data_node_ids.contains(&to_dn) {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("DataNode {to_dn} already hosts region {region_id}"),
            ));
        }
        let source_dn = Self::pick_healthy_replicas_ordered(&ov, &region)
            .into_iter()
            .next()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::NoEnoughDataNode,
                    format!("no healthy source replica available for region {region_id}"),
                )
            })?;
        let (transfer_id, extended_ov) = self
            .stream_snapshot_and_extend_region(server, &ov, &region, source_dn, to_dn)
            .await?;
        let _ = self
            .send_internal_to_dn(
                server,
                &extended_ov,
                source_dn,
                InternalRpcCommand::CleanupMigratedRegion {
                    transfer_id: Some(transfer_id),
                    region_id: region.region_id,
                    database: region.database.clone(),
                    purge_local_files: false,
                },
            )
            .await;
        Ok(())
    }

    /// Executes `REMOVE REGION <region_id> FROM <from_dn>` end-to-end: commits Raft removal,
    /// invalidates partition caches, detaches consensus peers, and defer-deletes old TsFiles.
    pub async fn remove_region_e2e(
        &self,
        server: &Arc<ClientRpcServer>,
        region_id: i32,
        from_dn: i32,
    ) -> Result<()> {
        let ov = self.refresh_overview().await.ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "unable to fetch ClusterOverview from ConfigNode",
            )
        })?;
        let region = ov
            .regions
            .iter()
            .find(|r| r.region_id.id == region_id)
            .cloned()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("region {region_id} not found"),
                )
            })?;
        let final_ov = self
            .call_config_control_overview(&ConfigControlRequest::RemoveRegion {
                region_id: region.region_id,
                from_dn_id: from_dn,
            })
            .await?;
        self.broadcast_partition_cache_invalidation(&final_ov).await;

        let surviving_peers: Vec<i32> = final_ov
            .regions
            .iter()
            .find(|r| r.region_id == region.region_id)
            .map(|r| r.data_node_ids.clone())
            .unwrap_or_default();
        for dn_id in surviving_peers {
            let _ = self
                .send_internal_to_dn(
                    server,
                    &final_ov,
                    dn_id,
                    InternalRpcCommand::SyncRegionConsensusPeer {
                        region_id: region.region_id,
                        database: region.database.clone(),
                        add_peer_id: None,
                        add_peer_endpoint: None,
                        start_index: None,
                        flush_peer_id: None,
                        remove_peer_id: Some(from_dn),
                    },
                )
                .await;
        }
        let still_hosts_same_db = final_ov.regions.iter().any(|r| {
            r.region_id != region.region_id
                && r.database == region.database
                && r.data_node_ids.contains(&from_dn)
        });
        let _ = self
            .send_internal_to_dn(
                server,
                &final_ov,
                from_dn,
                InternalRpcCommand::CleanupMigratedRegion {
                    transfer_id: None,
                    region_id: region.region_id,
                    database: region.database.clone(),
                    purge_local_files: !still_hosts_same_db,
                },
            )
            .await;
        Ok(())
    }

    /// Executes `REMOVE DATANODE <dn_id>` end-to-end: migrates every hosted Region with full
    /// data-plane snapshot transfer onto the least-loaded surviving DataNodes, then removes the
    /// DataNode record in ConfigNode Raft.
    pub async fn remove_datanode_e2e(
        &self,
        server: &Arc<ClientRpcServer>,
        dn_id: i32,
    ) -> Result<()> {
        let mut ov = self.refresh_overview().await.ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                "unable to fetch ClusterOverview from ConfigNode",
            )
        })?;
        let hosted_regions: Vec<RegionReplicaSet> = ov
            .regions
            .iter()
            .filter(|r| r.data_node_ids.contains(&dn_id))
            .cloned()
            .collect();

        for reg in hosted_regions {
            let surviving: Vec<i32> = ov
                .data_nodes
                .iter()
                .filter(|d| d.status == NodeStatus::Running && d.location.node_id != dn_id)
                .map(|d| d.location.node_id)
                .collect();
            let mut load: HashMap<i32, usize> = surviving.iter().map(|&id| (id, 0)).collect();
            for r in &ov.regions {
                for &d in &r.data_node_ids {
                    if let Some(c) = load.get_mut(&d) {
                        *c += 1;
                    }
                }
            }
            let mut candidates: Vec<i32> = surviving
                .iter()
                .copied()
                .filter(|id| !reg.data_node_ids.contains(id))
                .collect();
            candidates.sort_by_key(|id| (load[id], *id));

            if !candidates.is_empty() {
                let mut migrated = false;
                let mut last_err: Option<IoTDBError> = None;
                for target_dn in candidates {
                    match self
                        .migrate_region_e2e(server, reg.region_id.id, dn_id, target_dn)
                        .await
                    {
                        Ok(()) => {
                            migrated = true;
                            break;
                        }
                        Err(e)
                            if e.status_code() == TSStatusCode::InternalRequestTimeOut
                                || e.status_code() == TSStatusCode::NoEnoughDataNode =>
                        {
                            last_err = Some(e);
                        }
                        Err(e) => return Err(e),
                    }
                }
                if !migrated {
                    if reg.data_node_ids.len() > 1 {
                        self.remove_region_e2e(server, reg.region_id.id, dn_id)
                            .await?;
                    } else {
                        return Err(last_err.unwrap_or_else(|| {
                            IoTDBError::status(
                                TSStatusCode::NoEnoughDataNode,
                                format!(
                                    "no reachable surviving DataNode available for region {} from DataNode {dn_id}",
                                    reg.region_id.id
                                ),
                            )
                        }));
                    }
                }
            } else if reg.data_node_ids.len() > 1 {
                self.remove_region_e2e(server, reg.region_id.id, dn_id)
                    .await?;
            } else {
                return Err(IoTDBError::status(
                    TSStatusCode::NoEnoughDataNode,
                    format!(
                        "no surviving DataNode available to take over replica of region {} from DataNode {dn_id}",
                        reg.region_id.id
                    ),
                ));
            }
            ov = self.refresh_overview().await.unwrap_or(ov);
        }

        let final_ov = self
            .call_config_control_overview(&ConfigControlRequest::RemoveDataNode {
                dn_id,
                metadata_only: true,
            })
            .await?;
        self.broadcast_partition_cache_invalidation(&final_ov).await;
        Ok(())
    }

    async fn submit_ddl_procedure_best_effort(&self, kind: ProcedureKind) {
        let _ = self
            .call_confignode(&ConfigControlRequest::SubmitProcedure { kind })
            .await;
    }

    /// Executes `MIGRATE REGION`, `EXTEND REGION`, `REMOVE REGION`, or `REMOVE DATANODE` SQL
    /// after verifying `SystemPrivilege::Maintain`.
    pub async fn execute_cluster_ops_command(
        &self,
        server: &Arc<ClientRpcServer>,
        username: &str,
        cmd: ClusterOpsCommand,
    ) -> Result<()> {
        server
            .auth
            .check_system_privilege(username, SystemPrivilege::Maintain)?;
        match cmd {
            ClusterOpsCommand::MigrateRegion {
                region_id,
                from_dn,
                to_dn,
            } => {
                self.migrate_region_e2e(server, region_id, from_dn, to_dn)
                    .await
            }
            ClusterOpsCommand::ExtendRegion { region_id, to_dn } => {
                self.extend_region_e2e(server, region_id, to_dn).await
            }
            ClusterOpsCommand::RemoveRegion { region_id, from_dn } => {
                self.remove_region_e2e(server, region_id, from_dn).await
            }
            ClusterOpsCommand::RemoveDataNodes { dn_ids } => {
                for dn_id in dn_ids {
                    self.remove_datanode_e2e(server, dn_id).await?;
                }
                Ok(())
            }
        }
    }

    fn status_label(status: NodeStatus) -> &'static str {
        match status {
            NodeStatus::Running => "Running",
            NodeStatus::Unknown => "Unknown",
            NodeStatus::ReadOnly => "ReadOnly",
            NodeStatus::Removing => "Removing",
        }
    }

    /// Formats `SHOW CLUSTER`, `SHOW DATANODES`, or `SHOW REGIONS` from [`ClusterOverview`].
    pub fn format_cluster_show(
        trimmed_upper: &str,
        ov: &ClusterOverview,
    ) -> Option<InternalRpcResponse> {
        let tokens: Vec<&str> = trimmed_upper.split_whitespace().collect();
        let show_cn = tokens.as_slice() == ["SHOW", "CLUSTER"];
        let show_dn = show_cn || tokens.as_slice() == ["SHOW", "DATANODES"];
        if show_dn {
            let mut nids = Vec::new();
            let mut ntypes = Vec::new();
            let mut statuses = Vec::new();
            let mut addrs = Vec::new();
            let mut ports = Vec::new();
            let mut versions = Vec::new();

            if show_cn {
                for cn in &ov.config_nodes {
                    let is_leader = ov.leader_id == Some(cn.location.node_id);
                    nids.push(Some(TsValue::Int32(cn.location.node_id)));
                    ntypes.push(Some(TsValue::Text(Binary::from_str_utf8("ConfigNode"))));
                    statuses.push(Some(TsValue::Text(Binary::from_str_utf8(
                        Self::status_label(cn.status),
                    ))));
                    addrs.push(Some(TsValue::Text(Binary::from_str_utf8(
                        &cn.location.internal_ip,
                    ))));
                    ports.push(Some(TsValue::Int32(cn.location.consensus_port as i32)));
                    let ver = if is_leader {
                        format!("{IOTDB_VERSION} (Leader)")
                    } else {
                        IOTDB_VERSION.to_string()
                    };
                    versions.push(Some(TsValue::Text(Binary::from_str_utf8(&ver))));
                }
            }
            for dn in &ov.data_nodes {
                nids.push(Some(TsValue::Int32(dn.location.node_id)));
                ntypes.push(Some(TsValue::Text(Binary::from_str_utf8("DataNode"))));
                statuses.push(Some(TsValue::Text(Binary::from_str_utf8(
                    Self::status_label(dn.status),
                ))));
                addrs.push(Some(TsValue::Text(Binary::from_str_utf8(
                    &dn.location.internal_ip,
                ))));
                ports.push(Some(TsValue::Int32(dn.location.client_rpc_port as i32)));
                versions.push(Some(TsValue::Text(Binary::from_str_utf8(IOTDB_VERSION))));
            }
            if show_cn {
                for an in &ov.ai_nodes {
                    nids.push(Some(TsValue::Int32(an.location.node_id)));
                    ntypes.push(Some(TsValue::Text(Binary::from_str_utf8("AINode"))));
                    statuses.push(Some(TsValue::Text(Binary::from_str_utf8(
                        Self::status_label(an.status),
                    ))));
                    addrs.push(Some(TsValue::Text(Binary::from_str_utf8(
                        &an.location.internal_ip,
                    ))));
                    ports.push(Some(TsValue::Int32(an.location.internal_port as i32)));
                    versions.push(Some(TsValue::Text(Binary::from_str_utf8(IOTDB_VERSION))));
                }
            }
            let blk = TsBlock::new(
                vec![0; nids.len()],
                vec![
                    TsColumn::new(TSDataType::Int32, nids),
                    TsColumn::new(TSDataType::Text, ntypes),
                    TsColumn::new(TSDataType::Text, statuses),
                    TsColumn::new(TSDataType::Text, addrs),
                    TsColumn::new(TSDataType::Int32, ports),
                    TsColumn::new(TSDataType::Text, versions),
                ],
            )
            .ok()?;
            let frame = blk.serialize_to_bytes().ok()?;
            return Some(InternalRpcResponse {
                code: TSStatusCode::SuccessStatus.code(),
                message: "OK".to_string(),
                columns: vec![
                    "NodeID".into(),
                    "NodeType".into(),
                    "Status".into(),
                    "InternalAddress".into(),
                    "InternalPort".into(),
                    "Version".into(),
                ],
                data_types: vec![
                    "INT32".into(),
                    "TEXT".into(),
                    "TEXT".into(),
                    "TEXT".into(),
                    "INT32".into(),
                    "TEXT".into(),
                ],
                ignore_time_stamp: true,
                tsblock_frames: vec![frame],
            });
        }

        if tokens.as_slice() == ["SHOW", "AINODES"] {
            let mut nids = Vec::with_capacity(ov.ai_nodes.len());
            let mut statuses = Vec::with_capacity(ov.ai_nodes.len());
            let mut addrs = Vec::with_capacity(ov.ai_nodes.len());
            let mut ports = Vec::with_capacity(ov.ai_nodes.len());
            for an in &ov.ai_nodes {
                nids.push(Some(TsValue::Int32(an.location.node_id)));
                statuses.push(Some(TsValue::Text(Binary::from_str_utf8(
                    Self::status_label(an.status),
                ))));
                addrs.push(Some(TsValue::Text(Binary::from_str_utf8(
                    &an.location.internal_ip,
                ))));
                ports.push(Some(TsValue::Int32(an.location.internal_port as i32)));
            }
            let frames = if nids.is_empty() {
                Vec::new()
            } else {
                let blk = TsBlock::new(
                    vec![0; nids.len()],
                    vec![
                        TsColumn::new(TSDataType::Int32, nids),
                        TsColumn::new(TSDataType::Text, statuses),
                        TsColumn::new(TSDataType::Text, addrs),
                        TsColumn::new(TSDataType::Int32, ports),
                    ],
                )
                .ok()?;
                vec![blk.serialize_to_bytes().ok()?]
            };
            return Some(InternalRpcResponse {
                code: TSStatusCode::SuccessStatus.code(),
                message: "OK".to_string(),
                columns: vec![
                    "NodeID".into(),
                    "Status".into(),
                    "InternalAddress".into(),
                    "InternalPort".into(),
                ],
                data_types: vec!["INT32".into(), "TEXT".into(), "TEXT".into(), "INT32".into()],
                ignore_time_stamp: true,
                tsblock_frames: frames,
            });
        }

        if tokens.as_slice() == ["SHOW", "REGIONS"] {
            let mut rids = Vec::new();
            let mut rtypes = Vec::new();
            let mut rstatuses = Vec::new();
            let mut dbs = Vec::new();
            let mut dn_ids = Vec::new();
            for reg in &ov.regions {
                for &dn_id in &reg.data_node_ids {
                    let st = ov
                        .data_nodes
                        .iter()
                        .find(|d| d.location.node_id == dn_id)
                        .map(|d| Self::status_label(d.status))
                        .unwrap_or("Unknown");
                    rids.push(Some(TsValue::Int32(reg.region_id.id)));
                    rtypes.push(Some(TsValue::Text(Binary::from_str_utf8(
                        match reg.region_id.group_type {
                            ConsensusGroupType::DataRegion => "DataRegion",
                            ConsensusGroupType::SchemaRegion => "SchemaRegion",
                            ConsensusGroupType::ConfigRegion => "ConfigRegion",
                        },
                    ))));
                    rstatuses.push(Some(TsValue::Text(Binary::from_str_utf8(st))));
                    dbs.push(Some(TsValue::Text(Binary::from_str_utf8(&reg.database))));
                    dn_ids.push(Some(TsValue::Int32(dn_id)));
                }
            }
            let blk = TsBlock::new(
                vec![0; rids.len()],
                vec![
                    TsColumn::new(TSDataType::Int32, rids),
                    TsColumn::new(TSDataType::Text, rtypes),
                    TsColumn::new(TSDataType::Text, rstatuses),
                    TsColumn::new(TSDataType::Text, dbs),
                    TsColumn::new(TSDataType::Int32, dn_ids),
                ],
            )
            .ok()?;
            let frame = blk.serialize_to_bytes().ok()?;
            return Some(InternalRpcResponse {
                code: TSStatusCode::SuccessStatus.code(),
                message: "OK".to_string(),
                columns: vec![
                    "RegionId".into(),
                    "Type".into(),
                    "Status".into(),
                    "Database".into(),
                    "DataNodeId".into(),
                ],
                data_types: vec![
                    "INT32".into(),
                    "TEXT".into(),
                    "TEXT".into(),
                    "TEXT".into(),
                    "INT32".into(),
                ],
                ignore_time_stamp: true,
                tsblock_frames: vec![frame],
            });
        }
        None
    }

    fn extract_db_from_device(device: &str) -> String {
        let mut parts = device.split('.');
        match (parts.next(), parts.next()) {
            (Some(p0), Some(p1)) if p0.eq_ignore_ascii_case("root") && !p1.contains('*') => {
                format!("root.{p1}")
            }
            _ => "root.default".to_string(),
        }
    }

    async fn resolve_data_partition(
        &self,
        db: &str,
        device: &str,
        timestamp: i64,
    ) -> Result<RegionReplicaSet> {
        let s_slot = self.series_exec.get_series_partition_slot(device);
        let t_slot = self.time_calc.time_partition_id(timestamp);
        if let Some(hit) = self.partition_cache.get_data_partition(db, s_slot, t_slot) {
            return Ok(hit);
        }
        let resp = self
            .call_confignode(&ConfigControlRequest::GetOrCreateDataPartition {
                database: db.to_string(),
                device_id: device.to_string(),
                timestamp,
                replication_factor: self.data_replication_factor,
            })
            .await?;
        match resp {
            ConfigControlResponse::Partition { region } => {
                self.partition_cache
                    .put_data_partition(db, s_slot, t_slot, region.clone());
                Ok(region)
            }
            ConfigControlResponse::Error { code, message } => Err(IoTDBError::status(
                TSStatusCode::from_code(code).unwrap_or(TSStatusCode::InternalServerError),
                message,
            )),
            other => Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("unexpected ConfigNode partition response: {other:?}"),
            )),
        }
    }

    async fn replicate_write_to_region<F>(
        &self,
        region: &RegionReplicaSet,
        local_exec: F,
        remote_cmd: InternalRpcCommand,
    ) -> Result<()>
    where
        F: FnOnce() -> Result<()>,
    {
        let self_id = self.node_id();
        let ov = match self.cached_overview() {
            Some(ov) if !ov.data_nodes.is_empty() => ov,
            _ => self.refresh_overview().await.unwrap_or(ClusterOverview {
                leader_id: None,
                term: 0,
                config_nodes: Vec::new(),
                data_nodes: Vec::new(),
                ai_nodes: Vec::new(),
                models: Vec::new(),
                regions: Vec::new(),
            }),
        };

        // Durable IoTConsensus path (M2.1): write into the owning DataRegion's persistent
        // `iot_wal.redb` (directly if local is a replica, or routed to a healthy replica via
        // `ReplicateInRegion` so non-replica coordinators never lose un-replicated writes).
        if let Some(cm) = self.consensus_manager() {
            cm.sync_from_overview(&ov);
            if region.data_node_ids.contains(&self_id) {
                let reg_clone = region.clone();
                let resp = tokio::task::spawn_blocking(move || {
                    cm.commit_data_region_sync(&reg_clone, remote_cmd)
                })
                .await
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        format!("IoTConsensus write task join error: {e}"),
                    )
                })??;
                if resp.code == TSStatusCode::SuccessStatus.code() {
                    return Ok(());
                }
                return Err(IoTDBError::status(
                    TSStatusCode::from_code(resp.code).unwrap_or(TSStatusCode::WriteProcessError),
                    resp.message,
                ));
            }

            let candidates = Self::pick_healthy_replicas_ordered(&ov, region);
            let wrapped = InternalRpcCommand::ReplicateInRegion {
                region: region.clone(),
                command: Box::new(remote_cmd),
            };
            let mut last_err: Option<IoTDBError> = None;
            for dn_id in candidates {
                let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) else {
                    continue;
                };
                match self.send_internal_ep(&ep, &wrapped).await {
                    Ok(r) if r.code == TSStatusCode::SuccessStatus.code() => return Ok(()),
                    Ok(r) => {
                        let err = IoTDBError::status(
                            TSStatusCode::from_code(r.code)
                                .unwrap_or(TSStatusCode::WriteProcessError),
                            r.message,
                        );
                        if r.code != TSStatusCode::InternalRequestTimeOut.code()
                            && r.code != TSStatusCode::InternalServerError.code()
                        {
                            return Err(err);
                        }
                        last_err = Some(err);
                    }
                    Err(e) => last_err = Some(e),
                }
            }
            return Err(last_err.unwrap_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::WriteProcessError,
                    format!(
                        "no reachable replica accepted durable IoTConsensus write for region {}",
                        region.region_id
                    ),
                )
            }));
        }

        let mut acks = 0usize;
        let mut last_err: Option<IoTDBError> = None;

        if region.data_node_ids.contains(&self_id) {
            match local_exec() {
                Ok(()) => acks += 1,
                Err(e) => last_err = Some(e),
            }
        }

        let mut remote_tasks = Vec::new();
        for &dn_id in &region.data_node_ids {
            if dn_id == self_id {
                continue;
            }
            let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) else {
                self.queue_hint(dn_id, remote_cmd.clone());
                continue;
            };
            let cmd_clone = remote_cmd.clone();
            let sec_c = self.security();
            remote_tasks.push((
                dn_id,
                cmd_clone.clone(),
                tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint_with_security(&ep, &cmd_clone, &sec_c)
                        .await
                }),
            ));
        }

        for (dn_id, cmd_copy, task) in remote_tasks {
            match task.await {
                Ok(Ok(r)) if r.code == TSStatusCode::SuccessStatus.code() => acks += 1,
                Ok(Ok(r)) => {
                    last_err = Some(IoTDBError::status(
                        TSStatusCode::from_code(r.code).unwrap_or(TSStatusCode::WriteProcessError),
                        r.message,
                    ));
                }
                Ok(Err(e)) => {
                    self.queue_hint(dn_id, cmd_copy);
                    last_err = Some(e);
                }
                Err(e) => {
                    self.queue_hint(dn_id, cmd_copy);
                    last_err = Some(IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        e.to_string(),
                    ));
                }
            }
        }

        let required = if self.write_consistency() == WriteConsistency::Quorum
            || region.data_node_ids.len() >= 3
        {
            region.data_node_ids.len() / 2 + 1
        } else {
            1
        };
        if acks >= required {
            Ok(())
        } else {
            Err(last_err.unwrap_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::WriteProcessError,
                    format!(
                        "write replication achieved only {acks}/{required} acks for region {}",
                        region.region_id
                    ),
                )
            }))
        }
    }

    async fn broadcast_ddl(&self, server: &ClientRpcServer, db: &str, sql: &str) -> Result<()> {
        if let Some(cm) = self.consensus_manager() {
            let ov = self.refresh_overview().await;
            let all_peers: BTreeSet<i32> = ov
                .as_ref()
                .map(|o| {
                    cm.sync_from_overview(o);
                    o.data_nodes.iter().map(|d| d.location.node_id).collect()
                })
                .unwrap_or_default();
            let cmd = InternalRpcCommand::ForwardSqlWrite {
                database: db.to_string(),
                sql: sql.to_string(),
            };
            let resp =
                tokio::task::spawn_blocking(move || cm.commit_schema_ddl_sync(&all_peers, cmd))
                    .await
                    .map_err(|e| {
                        IoTDBError::status(
                            TSStatusCode::InternalServerError,
                            format!("IoTConsensus DDL task join error: {e}"),
                        )
                    })??;
            if resp.code == TSStatusCode::SuccessStatus.code() {
                return Ok(());
            }
            return Err(IoTDBError::status(
                TSStatusCode::from_code(resp.code).unwrap_or(TSStatusCode::ExecuteStatementError),
                resp.message,
            ));
        }

        execute_tree_ddl_or_insert_sql(
            sql,
            &server.tree_schema,
            &server.storage,
            &server.tree_write_config,
        )?;
        let ov = self.refresh_overview().await;
        let Some(ov) = ov else {
            return Ok(());
        };
        let self_id = self.node_id();
        let cmd = InternalRpcCommand::ForwardSqlWrite {
            database: db.to_string(),
            sql: sql.to_string(),
        };
        for dn in &ov.data_nodes {
            if dn.location.node_id == self_id {
                continue;
            }
            let ep = format_host_port(&dn.location.internal_ip, dn.location.internal_port);
            if self.send_internal_ep(&ep, &cmd).await.is_err() {
                self.queue_hint(dn.location.node_id, cmd.clone());
            }
        }
        Ok(())
    }

    /// Executes or routes a REST/Tree non-query SQL statement across the cluster.
    pub async fn execute_tree_non_query(&self, server: &ClientRpcServer, sql: &str) -> Result<()> {
        self.execute_tree_non_query_inner(server, None, "root", sql)
            .await
    }

    /// Executes or routes a REST/Tree non-query SQL statement (including cluster Region/DataNode
    /// migration SQL) on behalf of `username`.
    pub async fn execute_tree_non_query_as_user(
        &self,
        server: &Arc<ClientRpcServer>,
        username: &str,
        sql: &str,
    ) -> Result<()> {
        self.execute_tree_non_query_inner(server.as_ref(), Some(server), username, sql)
            .await
    }

    async fn execute_tree_non_query_inner(
        &self,
        server: &ClientRpcServer,
        server_arc: Option<&Arc<ClientRpcServer>>,
        username: &str,
        sql: &str,
    ) -> Result<()> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if let Some(ops_cmd) = parse_cluster_ops_sql(trimmed) {
            let srv_arc = server_arc.ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    "cluster ops execution requires Arc<ClientRpcServer>",
                )
            })?;
            return self
                .execute_cluster_ops_command(srv_arc, username, ops_cmd)
                .await;
        }
        let upper = trimmed.to_ascii_uppercase();
        if upper.starts_with("LOAD ")
            && !upper.starts_with("LOAD CONFIGURATION")
            && !upper.starts_with("LOAD MODEL ")
        {
            return self
                .execute_tree_load_clustered(server, username, trimmed)
                .await;
        }
        let stmt = parse_tree_sql(trimmed)?;
        match stmt {
            TreeStatement::Insert {
                device_path,
                is_aligned,
                columns,
                rows,
            } => {
                let db = Self::extract_db_from_device(&device_path);
                let time_idx = columns
                    .iter()
                    .position(|c| {
                        c.eq_ignore_ascii_case("time") || c.eq_ignore_ascii_case("timestamp")
                    })
                    .unwrap_or(0);
                // Group rows by target DataRegion across all time partitions so multi-partition
                // INSERT batches never route all rows to only the first timestamp's region!
                let mut by_region: BTreeMap<i32, (RegionReplicaSet, Vec<usize>)> = BTreeMap::new();
                for (row_idx, row) in rows.iter().enumerate() {
                    let ts = row
                        .get(time_idx)
                        .and_then(|lit| match lit {
                            TreeLiteral::Int(v) => Some(*v),
                            _ => None,
                        })
                        .unwrap_or(0);
                    let region = self.resolve_data_partition(&db, &device_path, ts).await?;
                    by_region
                        .entry(region.region_id.id)
                        .or_insert_with(|| (region, Vec::new()))
                        .1
                        .push(row_idx);
                }
                if by_region.len() <= 1 {
                    let region = match by_region.into_values().next() {
                        Some((r, _)) => r,
                        None => self.resolve_data_partition(&db, &device_path, 0).await?,
                    };
                    self.replicate_write_to_region(
                        &region,
                        || {
                            execute_tree_ddl_or_insert_sql(
                                sql,
                                &server.tree_schema,
                                &server.storage,
                                &server.tree_write_config,
                            )
                        },
                        InternalRpcCommand::ForwardSqlWrite {
                            database: db,
                            sql: sql.to_string(),
                        },
                    )
                    .await
                } else {
                    let aligned_kw = if is_aligned { "ALIGNED " } else { "" };
                    let cols_joined = columns.join(", ");
                    for (_, (region, row_idxs)) in by_region {
                        let vals_sql: Vec<String> = row_idxs
                            .iter()
                            .map(|&ri| {
                                let cells: Vec<String> =
                                    rows[ri].iter().map(format_tree_literal_sql).collect();
                                format!("({})", cells.join(", "))
                            })
                            .collect();
                        let sub_sql = format!(
                            "INSERT INTO {device_path}({cols_joined}) {aligned_kw}VALUES {}",
                            vals_sql.join(", ")
                        );
                        let sub_sql_local = sub_sql.clone();
                        self.replicate_write_to_region(
                            &region,
                            || {
                                execute_tree_ddl_or_insert_sql(
                                    &sub_sql_local,
                                    &server.tree_schema,
                                    &server.storage,
                                    &server.tree_write_config,
                                )
                            },
                            InternalRpcCommand::ForwardSqlWrite {
                                database: db.clone(),
                                sql: sub_sql,
                            },
                        )
                        .await?;
                    }
                    Ok(())
                }
            }
            TreeStatement::DeleteData { paths, .. } => {
                self.execute_tree_delete_sql_clustered(server, &paths, sql)
                    .await
            }
            TreeStatement::CreateDatabase { path, .. } => {
                let db = Self::extract_db_from_device(&path);
                self.broadcast_ddl(server, &db, sql).await?;
                self.submit_ddl_procedure_best_effort(ProcedureKind::CreateDatabase {
                    database: db,
                    ttl_ms: None,
                    schema_rf: 1,
                    data_rf: self.data_replication_factor,
                    step: CreateDbStep::PersistMeta,
                })
                .await;
                Ok(())
            }
            TreeStatement::DeleteDatabase { patterns } => {
                self.broadcast_ddl(server, "root", sql).await?;
                for pat in patterns {
                    self.submit_ddl_procedure_best_effort(ProcedureKind::DropDatabase {
                        database: pat,
                        step: DropDbStep::InvalidateDataNodes,
                    })
                    .await;
                }
                Ok(())
            }
            TreeStatement::SetTtl { path, .. }
            | TreeStatement::UnsetTtl { path }
            | TreeStatement::CreateTimeseries { path, .. }
            | TreeStatement::AlterTimeseries { path, .. } => {
                let db = Self::extract_db_from_device(&path);
                self.broadcast_ddl(server, &db, sql).await
            }
            TreeStatement::CreateAlignedTimeseries { device_path, .. } => {
                let db = Self::extract_db_from_device(&device_path);
                self.broadcast_ddl(server, &db, sql).await
            }
            TreeStatement::AdminCommand { .. } => {
                let resp = self.broadcast_tree_admin_sql(server, sql, username).await;
                if resp.status.code == TSStatusCode::SuccessStatus.code() {
                    Ok(())
                } else {
                    Err(IoTDBError::status(
                        TSStatusCode::from_code(resp.status.code)
                            .unwrap_or(TSStatusCode::ExecuteStatementError),
                        resp.status
                            .message
                            .map(|m| m.to_string())
                            .unwrap_or_else(|| "admin command failed".to_string()),
                    ))
                }
            }
            _ => self.broadcast_ddl(server, "root", sql).await,
        }
    }

    /// Routes and replicates an `insertTablet` payload across target `DataRegion`s, splitting
    /// rows by time partition whenever timestamps span multiple `DataRegion`s.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_insert_tablet(
        &self,
        server: &ClientRpcServer,
        device: String,
        timestamps: Vec<i64>,
        measurements: Vec<String>,
        data_types: Vec<String>,
        values_json: Vec<Vec<Value>>,
        is_aligned: bool,
    ) -> Result<()> {
        let db = Self::extract_db_from_device(&device);
        if timestamps.is_empty() {
            return Ok(());
        }
        let mut by_region: BTreeMap<i32, (RegionReplicaSet, Vec<usize>)> = BTreeMap::new();
        for (row_idx, &ts) in timestamps.iter().enumerate() {
            let region = self.resolve_data_partition(&db, &device, ts).await?;
            by_region
                .entry(region.region_id.id)
                .or_insert_with(|| (region, Vec::new()))
                .1
                .push(row_idx);
        }
        if by_region.len() <= 1 {
            let (region, _) = by_region.into_values().next().unwrap();
            let remote_cmd = InternalRpcCommand::ForwardInsertTablet {
                device: device.clone(),
                timestamps: timestamps.clone(),
                measurements: measurements.clone(),
                data_types: data_types.clone(),
                values_json: values_json.clone(),
                is_aligned,
            };
            return self
                .replicate_write_to_region(
                    &region,
                    || {
                        execute_tree_insert_tablet_local(
                            &device,
                            &timestamps,
                            &measurements,
                            &data_types,
                            &values_json,
                            is_aligned,
                            &server.tree_schema,
                            &server.storage,
                            &server.tree_write_config,
                        )
                    },
                    remote_cmd,
                )
                .await;
        }
        for (_, (region, idxs)) in by_region {
            let sub_ts: Vec<i64> = idxs.iter().map(|&i| timestamps[i]).collect();
            let sub_vals: Vec<Vec<Value>> = values_json
                .iter()
                .map(|col| {
                    idxs.iter()
                        .map(|&i| col.get(i).cloned().unwrap_or(Value::Null))
                        .collect()
                })
                .collect();
            let remote_cmd = InternalRpcCommand::ForwardInsertTablet {
                device: device.clone(),
                timestamps: sub_ts.clone(),
                measurements: measurements.clone(),
                data_types: data_types.clone(),
                values_json: sub_vals.clone(),
                is_aligned,
            };
            self.replicate_write_to_region(
                &region,
                || {
                    execute_tree_insert_tablet_local(
                        &device,
                        &sub_ts,
                        &measurements,
                        &data_types,
                        &sub_vals,
                        is_aligned,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_write_config,
                    )
                },
                remote_cmd,
            )
            .await?;
        }
        Ok(())
    }

    /// Routes an MQTT published message through the cluster partition router and replica writer.
    pub async fn execute_mqtt_write(
        &self,
        server: &ClientRpcServer,
        msg: &MqttMessage,
    ) -> Result<()> {
        let data_types: Vec<String> = msg
            .types
            .iter()
            .zip(msg.values.iter())
            .map(|(dt_opt, v_opt)| {
                dt_opt
                    .or_else(|| v_opt.as_ref().map(ts_value_data_type))
                    .unwrap_or(TSDataType::Text)
                    .as_java_name()
                    .to_string()
            })
            .collect();
        let values_json: Vec<Vec<Value>> = msg
            .values
            .iter()
            .map(|v_opt| vec![ts_value_opt_to_json(v_opt.as_ref())])
            .collect();
        self.execute_insert_tablet(
            server,
            msg.device.clone(),
            vec![msg.timestamp],
            msg.measurements.clone(),
            data_types,
            values_json,
            false,
        )
        .await
    }

    /// Broadcasts a native Thrift DDL / schema template RPC across all DataNodes in the cluster.
    pub async fn broadcast_thrift_ddl(
        &self,
        server: &ClientRpcServer,
        method: &str,
        username: &str,
        thrift_bytes: Vec<u8>,
    ) -> Result<()> {
        let cmd = InternalRpcCommand::ForwardThriftWrite {
            method: method.to_string(),
            is_table: false,
            database: None,
            username: username.to_string(),
            thrift_bytes,
        };
        if let Some(cm) = self.consensus_manager() {
            let ov = self.refresh_overview().await;
            let all_peers: BTreeSet<i32> = ov
                .as_ref()
                .map(|o| {
                    cm.sync_from_overview(o);
                    o.data_nodes.iter().map(|d| d.location.node_id).collect()
                })
                .unwrap_or_default();
            let resp =
                tokio::task::spawn_blocking(move || cm.commit_schema_ddl_sync(&all_peers, cmd))
                    .await
                    .map_err(|e| {
                        IoTDBError::status(
                            TSStatusCode::InternalServerError,
                            format!("IoTConsensus Thrift DDL task join error: {e}"),
                        )
                    })??;
            if resp.code == TSStatusCode::SuccessStatus.code() {
                return Ok(());
            }
            return Err(IoTDBError::status(
                TSStatusCode::from_code(resp.code).unwrap_or(TSStatusCode::ExecuteStatementError),
                resp.message,
            ));
        }

        let local_resp = execute_local_internal_command(server, &self.partition_cache, cmd.clone());
        if local_resp.code != TSStatusCode::SuccessStatus.code() {
            return Err(IoTDBError::status(
                TSStatusCode::from_code(local_resp.code)
                    .unwrap_or(TSStatusCode::ExecuteStatementError),
                local_resp.message,
            ));
        }
        let Some(ov) = self.refresh_overview().await else {
            return Ok(());
        };
        let self_id = self.node_id();
        for dn in &ov.data_nodes {
            if dn.location.node_id == self_id {
                continue;
            }
            let ep = format_host_port(&dn.location.internal_ip, dn.location.internal_port);
            if self.send_internal_ep(&ep, &cmd).await.is_err() {
                self.queue_hint(dn.location.node_id, cmd.clone());
            }
        }
        Ok(())
    }

    /// Replicates a native Thrift `deleteData` RPC across all owning DataRegions for `req.paths`.
    pub async fn execute_thrift_delete_data(
        &self,
        server: &ClientRpcServer,
        req: &TsDeleteDataReq,
        username: &str,
    ) -> Result<()> {
        let paths: Vec<String> = req.paths.iter().map(|s| s.to_string()).collect();
        for p in &paths {
            let prefix = p.trim_end_matches(".*").trim_end_matches(".**");
            server.tree_last_cache.invalidate_prefix(prefix);
        }
        let thrift_bytes = encode_thrift_msg(req)?;
        let remote_cmd = InternalRpcCommand::ForwardThriftWrite {
            method: "deleteData".to_string(),
            is_table: false,
            database: None,
            username: username.to_string(),
            thrift_bytes,
        };
        let regions = self.collect_regions_for_tree_paths(&paths).await;
        if regions.is_empty() {
            return execute_tree_delete_data(
                &paths,
                req.start_time,
                req.end_time,
                &server.tree_schema,
                &server.storage,
                &server.tree_last_cache,
            );
        }
        for region in regions {
            self.replicate_write_to_region(
                &region,
                || {
                    execute_tree_delete_data(
                        &paths,
                        req.start_time,
                        req.end_time,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_last_cache,
                    )
                },
                remote_cmd.clone(),
            )
            .await?;
        }
        Ok(())
    }

    async fn execute_tree_delete_sql_clustered(
        &self,
        server: &ClientRpcServer,
        paths: &[String],
        sql: &str,
    ) -> Result<()> {
        for p in paths {
            let prefix = p.trim_end_matches(".*").trim_end_matches(".**");
            server.tree_last_cache.invalidate_prefix(prefix);
        }
        let regions = self.collect_regions_for_tree_paths(paths).await;
        if regions.is_empty() {
            return execute_tree_ddl_or_insert_sql(
                sql,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
            );
        }
        for region in regions {
            let db = region.database.clone();
            self.replicate_write_to_region(
                &region,
                || {
                    execute_tree_ddl_or_insert_sql(
                        sql,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_write_config,
                    )
                },
                InternalRpcCommand::ForwardSqlWrite {
                    database: db,
                    sql: sql.to_string(),
                },
            )
            .await?;
        }
        Ok(())
    }

    async fn collect_regions_for_tree_paths(&self, paths: &[String]) -> Vec<RegionReplicaSet> {
        let Some(ov) = self.refresh_overview().await else {
            return Vec::new();
        };
        let mut target_dbs = BTreeSet::new();
        let mut wildcard_all = false;
        for p in paths {
            let mut segs = p.split('.');
            match (segs.next(), segs.next()) {
                (Some(p0), Some(p1)) if p0.eq_ignore_ascii_case("root") && !p1.contains('*') => {
                    target_dbs.insert(format!("root.{p1}").to_ascii_lowercase());
                }
                _ => wildcard_all = true,
            }
        }
        ov.regions
            .into_iter()
            .filter(|r| {
                r.region_id.group_type == ConsensusGroupType::DataRegion
                    && (wildcard_all || target_dbs.is_empty() || target_dbs.contains(&r.database))
            })
            .collect()
    }

    async fn broadcast_tree_admin_sql(
        &self,
        server: &ClientRpcServer,
        sql: &str,
        username: &str,
    ) -> TsExecuteStatementResp {
        let cmd = InternalRpcCommand::ForwardTreeAdminSql {
            sql: sql.to_string(),
            username: username.to_string(),
        };
        if let Some(cm) = self.consensus_manager() {
            let ov = self.refresh_overview().await;
            let all_peers: BTreeSet<i32> = ov
                .as_ref()
                .map(|o| {
                    cm.sync_from_overview(o);
                    o.data_nodes.iter().map(|d| d.location.node_id).collect()
                })
                .unwrap_or_default();
            return match tokio::task::spawn_blocking(move || {
                cm.commit_schema_ddl_sync(&all_peers, cmd)
            })
            .await
            {
                Ok(Ok(r)) => r.into_ts_execute_resp(),
                Ok(Err(e)) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: e.status_code().code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Err(e) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::InternalServerError.code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
        }
        let local = execute_local_internal_command(server, &self.partition_cache, cmd.clone());
        if local.code != TSStatusCode::SuccessStatus.code() {
            return local.into_ts_execute_resp();
        }
        if let Some(ov) = self.refresh_overview().await {
            let self_id = self.node_id();
            for dn in &ov.data_nodes {
                if dn.location.node_id == self_id {
                    continue;
                }
                let ep = format_host_port(&dn.location.internal_ip, dn.location.internal_port);
                if self.send_internal_ep(&ep, &cmd).await.is_err() {
                    self.queue_hint(dn.location.node_id, cmd.clone());
                }
            }
        }
        local.into_ts_execute_resp()
    }

    async fn execute_tree_load_clustered(
        &self,
        server: &ClientRpcServer,
        username: &str,
        raw_sql: &str,
    ) -> Result<()> {
        if server
            .auth
            .check_system_privilege(username, SystemPrivilege::Maintain)
            .is_err()
            && server
                .auth
                .check_system_privilege(username, SystemPrivilege::System)
                .is_err()
        {
            return Err(IoTDBError::status(
                TSStatusCode::NoPermission,
                format!("User '{username}' lacks MAINTAIN / SYSTEM privilege"),
            ));
        }
        let (path_str, opts) = parse_load_tsfile_sql(raw_sql)?;
        let src_path = PathBuf::from(&path_str);
        let mut files = Vec::new();
        if src_path.is_file() {
            files.push(src_path.clone());
        } else if src_path.is_dir() {
            for entry in fs::read_dir(&src_path)? {
                let p = entry?.path();
                if p.extension().is_some_and(|e| e == "tsfile") {
                    files.push(p);
                }
            }
        } else {
            return Err(IoTDBError::status(
                TSStatusCode::LoadFileError,
                format!("LOAD path does not exist: '{path_str}'"),
            ));
        }
        for file_path in files {
            let reader = tsfile::reader::TsFileSequenceReader::open(&file_path)?;
            let devices = reader.all_devices_with_is_aligned()?;
            for (dev_id, is_aligned) in devices {
                let dev_str = dev_id.to_string();
                let ts_metas = reader.read_device_timeseries_metadata(&dev_id, true)?;
                let mut meas_names = Vec::new();
                let mut data_types = Vec::new();
                let mut by_time: BTreeMap<i64, Vec<Value>> = BTreeMap::new();
                for meta in ts_metas {
                    if meta.measurement_id.is_empty() {
                        continue;
                    }
                    let col_idx = meas_names.len();
                    meas_names.push(meta.measurement_id.clone());
                    data_types.push(meta.data_type.as_java_name().to_string());
                    let pts = reader.query_series(
                        &dev_id,
                        &meta.measurement_id,
                        None,
                        tsfile::reader::Pagination::default(),
                    )?;
                    for (t, v_opt) in pts.points {
                        let row = by_time.entry(t).or_default();
                        if row.len() <= col_idx {
                            row.resize(col_idx + 1, Value::Null);
                        }
                        row[col_idx] = ts_value_opt_to_json(v_opt.as_ref());
                    }
                }
                if meas_names.is_empty() || by_time.is_empty() {
                    continue;
                }
                let ncols = meas_names.len();
                let mut timestamps = Vec::with_capacity(by_time.len());
                let mut cols_json: Vec<Vec<Value>> = (0..ncols)
                    .map(|_| Vec::with_capacity(by_time.len()))
                    .collect();
                for (t, mut row) in by_time {
                    row.resize(ncols, Value::Null);
                    timestamps.push(t);
                    for (c, v) in row.into_iter().enumerate() {
                        cols_json[c].push(v);
                    }
                }
                self.execute_insert_tablet(
                    server, dev_str, timestamps, meas_names, data_types, cols_json, is_aligned,
                )
                .await?;
            }
            if opts.on_success_delete {
                let _ = fs::remove_file(&file_path);
            }
        }
        Ok(())
    }

    fn execute_local_tree_query(
        server: &ClientRpcServer,
        sql: &str,
        username: &str,
    ) -> InternalRpcResponse {
        let sess = ClientSession {
            session_id: 0,
            username: username.to_string(),
            zone_id: "UTC".to_string(),
            database: None,
            sql_dialect: SqlDialect::Tree,
            statement_ids: Default::default(),
        };
        let resp = execute_tree_statement(
            sql,
            &sess,
            &server.auth,
            &server.tree_schema,
            &server.storage,
            &server.tree_write_config,
            &server.tree_last_cache,
        );
        InternalRpcResponse {
            code: resp.status.code,
            message: resp
                .status
                .message
                .map(|m| m.to_string())
                .unwrap_or_else(|| "OK".to_string()),
            columns: resp
                .columns
                .unwrap_or_default()
                .into_iter()
                .map(|c| c.to_string())
                .collect(),
            data_types: resp
                .data_type_list
                .unwrap_or_default()
                .into_iter()
                .map(|d| d.to_string())
                .collect(),
            ignore_time_stamp: resp.ignore_time_stamp.unwrap_or(false),
            tsblock_frames: resp
                .query_result
                .unwrap_or_default()
                .into_iter()
                .map(|b| b.to_vec())
                .collect(),
        }
    }

    fn pick_healthy_replicas_ordered(ov: &ClusterOverview, region: &RegionReplicaSet) -> Vec<i32> {
        let mut ordered = Vec::with_capacity(region.data_node_ids.len());
        let is_running = |id: i32| {
            ov.data_nodes
                .iter()
                .any(|d| d.location.node_id == id && d.status == NodeStatus::Running)
        };
        if is_running(region.leader_id) && region.data_node_ids.contains(&region.leader_id) {
            ordered.push(region.leader_id);
        }
        for &id in &region.data_node_ids {
            if !ordered.contains(&id) && is_running(id) {
                ordered.push(id);
            }
        }
        // Append remaining non-Running replicas as last resort in case heartbeat lag masked recovery.
        for &id in &region.data_node_ids {
            if !ordered.contains(&id) {
                ordered.push(id);
            }
        }
        ordered
    }

    /// Executes a Tree query in cluster mode (`SHOW CLUSTER/DATANODES/REGIONS`, single-region
    /// routed `SELECT`, or multi-shard distributed fan-out `SELECT`).
    pub async fn execute_tree_query(
        &self,
        server: &ClientRpcServer,
        sql: &str,
        username: &str,
    ) -> InternalRpcResponse {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();
        if matches!(
            upper.split_whitespace().collect::<Vec<_>>().as_slice(),
            ["SHOW", "CLUSTER"] | ["SHOW", "DATANODES"] | ["SHOW", "REGIONS"]
        ) {
            if let Some(ov) = self.refresh_overview().await {
                if let Some(resp) = Self::format_cluster_show(&upper, &ov) {
                    return resp;
                }
            }
            return Self::execute_local_tree_query(server, sql, username);
        }

        let Ok(TreeStatement::Select(sel)) = parse_tree_sql(trimmed) else {
            return Self::execute_local_tree_query(server, sql, username);
        };

        let Some(ov) = self.refresh_overview().await else {
            return Self::execute_local_tree_query(server, sql, username);
        };

        // Determine if all FROM paths belong to a single specific database.
        let mut target_dbs = BTreeSet::new();
        let mut has_wildcard_db = false;
        for p in &sel.from_paths {
            let mut segs = p.split('.');
            match (segs.next(), segs.next()) {
                (Some(p0), Some(p1)) if p0.eq_ignore_ascii_case("root") && !p1.contains('*') => {
                    target_dbs.insert(format!("root.{p1}").to_ascii_lowercase());
                }
                _ => has_wildcard_db = true,
            }
        }

        let matching_regions: Vec<&RegionReplicaSet> = ov
            .regions
            .iter()
            .filter(|r| {
                r.region_id.group_type == ConsensusGroupType::DataRegion
                    && (has_wildcard_db
                        || target_dbs.is_empty()
                        || target_dbs.contains(&r.database))
            })
            .collect();

        if matching_regions.is_empty() {
            return Self::execute_local_tree_query(server, sql, username);
        }

        let self_id = self.node_id();
        // Single-region fast path: forward directly (with replica failover) so aggregations,
        // ORDER BY, and LIMIT execute intact on one authoritative healthy replica.
        // Never silently fall back to empty local execution on a non-replica node if all replicas failed!
        if matching_regions.len() == 1 {
            let candidates = Self::pick_healthy_replicas_ordered(&ov, matching_regions[0]);
            let mut last_err: Option<InternalRpcResponse> = None;
            for dn_id in candidates {
                if dn_id == self_id {
                    return Self::execute_local_tree_query(server, sql, username);
                }
                if let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) {
                    let cmd = InternalRpcCommand::ExecuteQueryFragment {
                        sql: sql.to_string(),
                        username: username.to_string(),
                    };
                    match self.send_internal_ep(&ep, &cmd).await {
                        Ok(r) if r.code == TSStatusCode::SuccessStatus.code() => return r,
                        Ok(r) => last_err = Some(r),
                        Err(e) => {
                            last_err = Some(InternalRpcResponse::err(
                                e.status_code().code(),
                                e.to_string(),
                            ));
                        }
                    }
                }
            }
            return last_err.unwrap_or_else(|| {
                InternalRpcResponse::err(
                    TSStatusCode::InternalRequestTimeOut.code(),
                    format!(
                        "all replicas unavailable for region {}",
                        matching_regions[0].region_id
                    ),
                )
            });
        }

        // Multi-region fan-out: query 1 healthy replica per distinct DataRegion (failing over
        // across all replicas of each region). If ANY shard fails across all of its replicas,
        // return an explicit error instead of silently returning partial data with 200 OK!
        let two_phase = plan_two_phase_tree_aggregation(trimmed);
        let shard_sql = two_phase
            .as_ref()
            .map(|p| p.partial_sql.as_str())
            .unwrap_or(sql);

        // Deduplicate regions sharing the exact same replica set (e.g. multiple time partitions
        // colocated on the same DataNodes) so we never execute or double-count the same node twice.
        let mut seen_replica_sets: BTreeSet<BTreeSet<i32>> = BTreeSet::new();
        let mut unique_regions = Vec::with_capacity(matching_regions.len());
        for reg in matching_regions {
            let rset: BTreeSet<i32> = reg.data_node_ids.iter().copied().collect();
            if seen_replica_sets.insert(rset) {
                unique_regions.push(reg);
            }
        }

        let mut region_tasks = Vec::with_capacity(unique_regions.len());
        let mut queried_nodes: BTreeSet<i32> = BTreeSet::new();
        let mut responses = Vec::with_capacity(unique_regions.len());
        for reg in unique_regions {
            let candidates = Self::pick_healthy_replicas_ordered(&ov, reg);
            if candidates.is_empty() {
                return InternalRpcResponse::err(
                    TSStatusCode::InternalRequestTimeOut.code(),
                    format!("no replicas available for region {}", reg.region_id),
                );
            }
            if candidates[0] == self_id {
                if queried_nodes.insert(self_id) {
                    let r = Self::execute_local_tree_query(server, shard_sql, username);
                    if r.code != TSStatusCode::SuccessStatus.code() {
                        return r;
                    }
                    responses.push(r);
                }
                continue;
            }
            // Build ordered remote failover list (plus optional local fallback if `self_id` is a replica).
            let mut endpoints = Vec::new();
            let mut has_local_fallback = false;
            for dn_id in candidates {
                if dn_id == self_id {
                    has_local_fallback = true;
                } else if let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) {
                    endpoints.push((dn_id, ep));
                }
            }
            let rid = reg.region_id;
            let cmd = InternalRpcCommand::ExecuteQueryFragment {
                sql: shard_sql.to_string(),
                username: username.to_string(),
            };
            let sec_c = self.security();
            region_tasks.push((
                rid,
                has_local_fallback,
                tokio::spawn(async move {
                    let mut last_err: Option<InternalRpcResponse> = None;
                    for (dn_id, ep) in endpoints {
                        match DataNodeInternalRpcClient::send_endpoint_with_security(
                            &ep, &cmd, &sec_c,
                        )
                        .await
                        {
                            Ok(r) if r.code == TSStatusCode::SuccessStatus.code() => {
                                return Ok((dn_id, r));
                            }
                            Ok(r) => last_err = Some(r),
                            Err(e) => {
                                last_err = Some(InternalRpcResponse::err(
                                    e.status_code().code(),
                                    e.to_string(),
                                ));
                            }
                        }
                    }
                    Err(last_err.unwrap_or_else(|| {
                        InternalRpcResponse::err(
                            TSStatusCode::InternalRequestTimeOut.code(),
                            format!("all remote replicas unreachable for region {rid}"),
                        )
                    }))
                }),
            ));
        }

        for (rid, has_local_fallback, task) in region_tasks {
            match task.await {
                Ok(Ok((dn_id, r))) => {
                    if queried_nodes.insert(dn_id) {
                        responses.push(r);
                    }
                }
                Ok(Err(err_resp)) => {
                    if has_local_fallback {
                        if queried_nodes.insert(self_id) {
                            let r = Self::execute_local_tree_query(server, shard_sql, username);
                            if r.code != TSStatusCode::SuccessStatus.code() {
                                return r;
                            }
                            responses.push(r);
                        }
                    } else {
                        return InternalRpcResponse::err(
                            err_resp.code,
                            format!(
                                "distributed query aborted: shard region {rid} failed: {}",
                                err_resp.message
                            ),
                        );
                    }
                }
                Err(e) => {
                    return InternalRpcResponse::err(
                        TSStatusCode::InternalServerError.code(),
                        format!("distributed shard task for region {rid} panicked: {e}"),
                    );
                }
            }
        }

        let merged_res = match two_phase.as_ref() {
            Some(plan) => DistributedTcpExchange::merge_two_phase_agg(plan, responses),
            None => DistributedTcpExchange::merge_responses(responses),
        };
        match merged_res {
            Ok(merged) => {
                let frame = merged.block.serialize_to_bytes().unwrap_or_default();
                InternalRpcResponse {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "OK".to_string(),
                    columns: merged.columns,
                    data_types: merged.data_types,
                    ignore_time_stamp: merged.used_two_phase_agg,
                    tsblock_frames: if frame.is_empty() {
                        vec![]
                    } else {
                        vec![frame]
                    },
                }
            }
            Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
        }
    }

    /// Executes a Thrift Tree SQL statement in cluster mode: routes `SELECT` across DataRegions,
    /// routes `INSERT` / Tree DDL / cluster ops via `execute_tree_non_query_as_user`, and serves
    /// live `SHOW CLUSTER/DATANODES/REGIONS`.
    pub async fn execute_tree_statement_clustered(
        &self,
        server: &Arc<ClientRpcServer>,
        sql: &str,
        session: &ClientSession,
    ) -> TsExecuteStatementResp {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();
        if matches!(
            upper.split_whitespace().collect::<Vec<_>>().as_slice(),
            ["SHOW", "CLUSTER"] | ["SHOW", "DATANODES"] | ["SHOW", "REGIONS"]
        ) {
            if let Some(ov) = self.refresh_overview().await {
                if let Some(resp) = Self::format_cluster_show(&upper, &ov) {
                    return resp.into_ts_execute_resp();
                }
            }
        }
        if let Some(ops_cmd) = parse_cluster_ops_sql(trimmed) {
            return match self
                .execute_cluster_ops_command(server, &session.username, ops_cmd)
                .await
            {
                Ok(()) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: Some("EXECUTE_STATEMENT_SUCCESS".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Err(e) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: e.status_code().code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
        }

        if upper.starts_with("LOAD ")
            && !upper.starts_with("LOAD CONFIGURATION")
            && !upper.starts_with("LOAD MODEL ")
        {
            return match self
                .execute_tree_load_clustered(server, &session.username, trimmed)
                .await
            {
                Ok(()) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: Some("EXECUTE_STATEMENT_SUCCESS".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Err(e) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: e.status_code().code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
        }

        match parse_tree_sql(trimmed) {
            Ok(TreeStatement::Select(_)) => self
                .execute_tree_query(server, sql, &session.username)
                .await
                .into_ts_execute_resp(),
            Ok(
                TreeStatement::Insert { .. }
                | TreeStatement::DeleteData { .. }
                | TreeStatement::CreateDatabase { .. }
                | TreeStatement::DeleteDatabase { .. }
                | TreeStatement::CreateTimeseries { .. }
                | TreeStatement::CreateAlignedTimeseries { .. }
                | TreeStatement::DeleteTimeseries { .. }
                | TreeStatement::AlterTimeseries { .. }
                | TreeStatement::SetTtl { .. }
                | TreeStatement::UnsetTtl { .. },
            ) => {
                if let Err(e) = crate::tree_executor::check_tree_ddl_or_dml_rbac(
                    &server.auth,
                    &session.username,
                    sql,
                ) {
                    return TsExecuteStatementResp {
                        status: TsStatus {
                            code: e.status_code().code(),
                            message: Some(e.to_string().into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    };
                }
                match self
                    .execute_tree_non_query_as_user(server, &session.username, sql)
                    .await
                {
                    Ok(()) => TsExecuteStatementResp {
                        status: TsStatus {
                            code: TSStatusCode::SuccessStatus.code(),
                            message: Some("EXECUTE_STATEMENT_SUCCESS".into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    Err(e) => TsExecuteStatementResp {
                        status: TsStatus {
                            code: e.status_code().code(),
                            message: Some(e.to_string().into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                }
            }
            Ok(TreeStatement::AdminCommand { ref verb, .. })
                if matches!(
                    verb.to_ascii_uppercase().as_str(),
                    "CREATE" | "DROP" | "GRANT" | "REVOKE" | "ALTER"
                ) =>
            {
                self.broadcast_tree_admin_sql(server, sql, &session.username)
                    .await
            }
            _ => execute_tree_statement(
                sql,
                session,
                &server.auth,
                &server.tree_schema,
                &server.storage,
                &server.tree_write_config,
                &server.tree_last_cache,
            ),
        }
    }

    async fn execute_local_table_sql(
        server: &Arc<ClientRpcServer>,
        sql: &str,
        username: &str,
        session_db: Option<String>,
        caller_session_id: Option<i64>,
        stmt_id: i64,
    ) -> TsExecuteStatementResp {
        let srv = Arc::clone(server);
        let sql_owned = sql.to_string();
        let user_owned = username.to_string();
        tokio::task::spawn_blocking(move || match caller_session_id {
            Some(sid) => execute_statement_with_forecast_backend(
                &sql_owned,
                sid,
                stmt_id,
                &srv.sessions,
                &srv.catalog,
                &srv.storage,
                Some(&srv.auth),
                Some(&srv.audit),
                Some(srv.forecast_backend()),
            ),
            None => {
                let sid = srv.sessions.create_authenticated_session(
                    &user_owned,
                    "UTC",
                    SqlDialect::Table,
                    session_db,
                );
                let sid_stmt = srv.sessions.request_statement_id(sid).unwrap_or(stmt_id);
                let resp = execute_statement_with_forecast_backend(
                    &sql_owned,
                    sid,
                    sid_stmt,
                    &srv.sessions,
                    &srv.catalog,
                    &srv.storage,
                    Some(&srv.auth),
                    Some(&srv.audit),
                    Some(srv.forecast_backend()),
                );
                let _ = srv.sessions.close_session(sid);
                resp
            }
        })
        .await
        .unwrap_or_else(|e| TsExecuteStatementResp {
            status: TsStatus {
                code: TSStatusCode::InternalServerError.code(),
                message: Some(format!("table SQL task join error: {e}").into()),
                ..Default::default()
            },
            ..Default::default()
        })
    }

    async fn broadcast_table_ddl(
        &self,
        server: &Arc<ClientRpcServer>,
        sql: &str,
        username: &str,
        session_db: Option<String>,
        caller_session_id: Option<i64>,
        stmt_id: i64,
    ) -> TsExecuteStatementResp {
        if let Some(cm) = self.consensus_manager() {
            let ov = self.refresh_overview().await;
            let all_peers: BTreeSet<i32> = ov
                .as_ref()
                .map(|o| {
                    cm.sync_from_overview(o);
                    o.data_nodes.iter().map(|d| d.location.node_id).collect()
                })
                .unwrap_or_default();
            let cmd = InternalRpcCommand::ForwardTableSql {
                database: session_db,
                sql: sql.to_string(),
                username: username.to_string(),
            };
            return match tokio::task::spawn_blocking(move || {
                cm.commit_schema_ddl_sync(&all_peers, cmd)
            })
            .await
            {
                Ok(Ok(r)) => r.into_ts_execute_resp(),
                Ok(Err(e)) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: e.status_code().code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Err(e) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::InternalServerError.code(),
                        message: Some(format!("schema consensus task join error: {e}").into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
        }

        let local_resp = Self::execute_local_table_sql(
            server,
            sql,
            username,
            session_db.clone(),
            caller_session_id,
            stmt_id,
        )
        .await;
        if local_resp.status.code != TSStatusCode::SuccessStatus.code() {
            return local_resp;
        }
        let Some(ov) = self.refresh_overview().await else {
            return local_resp;
        };
        let self_id = self.node_id();
        let cmd = InternalRpcCommand::ForwardTableSql {
            database: session_db,
            sql: sql.to_string(),
            username: username.to_string(),
        };
        let mut tasks = Vec::new();
        for dn in &ov.data_nodes {
            if dn.location.node_id == self_id {
                continue;
            }
            let dn_id = dn.location.node_id;
            let ep = format_host_port(&dn.location.internal_ip, dn.location.internal_port);
            let cmd_clone = cmd.clone();
            let sec_c = self.security();
            tasks.push((
                dn_id,
                cmd_clone.clone(),
                tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint_with_security(&ep, &cmd_clone, &sec_c)
                        .await
                }),
            ));
        }
        for (dn_id, cmd_copy, task) in tasks {
            match task.await {
                Ok(Ok(_)) => {}
                _ => self.queue_hint(dn_id, cmd_copy),
            }
        }
        local_resp
    }

    #[allow(clippy::too_many_arguments)]
    async fn replicate_table_write_to_region(
        &self,
        server: &Arc<ClientRpcServer>,
        region: &RegionReplicaSet,
        sql: &str,
        username: &str,
        session_db: Option<String>,
        caller_session_id: Option<i64>,
        stmt_id: i64,
    ) -> TsExecuteStatementResp {
        let self_id = self.node_id();
        let ov = match self.cached_overview() {
            Some(ov) if !ov.data_nodes.is_empty() => ov,
            _ => self.refresh_overview().await.unwrap_or(ClusterOverview {
                leader_id: None,
                term: 0,
                config_nodes: Vec::new(),
                data_nodes: Vec::new(),
                ai_nodes: Vec::new(),
                models: Vec::new(),
                regions: Vec::new(),
            }),
        };

        let remote_cmd = InternalRpcCommand::ForwardTableSql {
            database: session_db.clone(),
            sql: sql.to_string(),
            username: username.to_string(),
        };

        // Durable IoTConsensus path (M2.1) for Table DML writes.
        if let Some(cm) = self.consensus_manager() {
            cm.sync_from_overview(&ov);
            if region.data_node_ids.contains(&self_id) {
                let reg_clone = region.clone();
                return match tokio::task::spawn_blocking(move || {
                    cm.commit_data_region_sync(&reg_clone, remote_cmd)
                })
                .await
                {
                    Ok(Ok(r)) => r.into_ts_execute_resp(),
                    Ok(Err(e)) => TsExecuteStatementResp {
                        status: TsStatus {
                            code: e.status_code().code(),
                            message: Some(e.to_string().into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    Err(e) => TsExecuteStatementResp {
                        status: TsStatus {
                            code: TSStatusCode::InternalServerError.code(),
                            message: Some(format!("table consensus task join error: {e}").into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                };
            }

            let candidates = Self::pick_healthy_replicas_ordered(&ov, region);
            let wrapped = InternalRpcCommand::ReplicateInRegion {
                region: region.clone(),
                command: Box::new(remote_cmd),
            };
            let mut last_err_resp: Option<TsExecuteStatementResp> = None;
            for dn_id in candidates {
                let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) else {
                    continue;
                };
                match self.send_internal_ep(&ep, &wrapped).await {
                    Ok(r) if r.code == TSStatusCode::SuccessStatus.code() => {
                        return r.into_ts_execute_resp();
                    }
                    Ok(r)
                        if r.code != TSStatusCode::InternalRequestTimeOut.code()
                            && r.code != TSStatusCode::InternalServerError.code() =>
                    {
                        return r.into_ts_execute_resp();
                    }
                    Ok(r) => last_err_resp = Some(r.into_ts_execute_resp()),
                    Err(e) => {
                        last_err_resp = Some(TsExecuteStatementResp {
                            status: TsStatus {
                                code: e.status_code().code(),
                                message: Some(e.to_string().into()),
                                ..Default::default()
                            },
                            ..Default::default()
                        });
                    }
                }
            }
            return last_err_resp.unwrap_or_else(|| TsExecuteStatementResp {
                status: TsStatus {
                    code: TSStatusCode::WriteProcessError.code(),
                    message: Some(
                        format!(
                            "no reachable replica accepted durable table write for region {}",
                            region.region_id
                        )
                        .into(),
                    ),
                    ..Default::default()
                },
                ..Default::default()
            });
        }

        let mut acks = 0usize;
        let mut ok_resp: Option<TsExecuteStatementResp> = None;
        let mut last_err_resp: Option<TsExecuteStatementResp> = None;

        if region.data_node_ids.contains(&self_id) {
            let r = Self::execute_local_table_sql(
                server,
                sql,
                username,
                session_db,
                caller_session_id,
                stmt_id,
            )
            .await;
            if r.status.code == TSStatusCode::SuccessStatus.code() {
                acks += 1;
                ok_resp = Some(r);
            } else {
                last_err_resp = Some(r);
            }
        }

        let mut remote_tasks = Vec::new();
        for &dn_id in &region.data_node_ids {
            if dn_id == self_id {
                continue;
            }
            let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) else {
                self.queue_hint(dn_id, remote_cmd.clone());
                continue;
            };
            let cmd_clone = remote_cmd.clone();
            let sec_c = self.security();
            remote_tasks.push((
                dn_id,
                cmd_clone.clone(),
                tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint_with_security(&ep, &cmd_clone, &sec_c)
                        .await
                }),
            ));
        }

        for (dn_id, cmd_copy, task) in remote_tasks {
            match task.await {
                Ok(Ok(r)) if r.code == TSStatusCode::SuccessStatus.code() => {
                    acks += 1;
                    if ok_resp.is_none() {
                        ok_resp = Some(r.into_ts_execute_resp());
                    }
                }
                Ok(Ok(r)) => {
                    last_err_resp = Some(r.into_ts_execute_resp());
                }
                Ok(Err(e)) => {
                    self.queue_hint(dn_id, cmd_copy);
                    last_err_resp = Some(TsExecuteStatementResp {
                        status: TsStatus {
                            code: e.status_code().code(),
                            message: Some(e.to_string().into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                }
                Err(e) => {
                    self.queue_hint(dn_id, cmd_copy);
                    last_err_resp = Some(TsExecuteStatementResp {
                        status: TsStatus {
                            code: TSStatusCode::InternalServerError.code(),
                            message: Some(e.to_string().into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                }
            }
        }

        let required = if self.write_consistency() == WriteConsistency::Quorum
            || region.data_node_ids.len() >= 3
        {
            region.data_node_ids.len() / 2 + 1
        } else {
            1
        };
        if acks >= required {
            ok_resp.unwrap_or_else(|| TsExecuteStatementResp {
                status: TsStatus {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: Some("EXECUTE_STATEMENT_SUCCESS".into()),
                    ..Default::default()
                },
                ..Default::default()
            })
        } else {
            last_err_resp.unwrap_or_else(|| TsExecuteStatementResp {
                status: TsStatus {
                    code: TSStatusCode::WriteProcessError.code(),
                    message: Some(
                        format!(
                            "table write replication achieved only {acks}/{required} acks for region {}",
                            region.region_id
                        )
                        .into(),
                    ),
                    ..Default::default()
                },
                ..Default::default()
            })
        }
    }

    /// Executes a Table-model SQL statement (from REST `/rest/table/v1/*` or Thrift Table
    /// dialect) with full cluster routing: DDL broadcast + hinted handoff, partitioned DML
    /// replication, and healthy-replica query forwarding with automatic failover.
    pub async fn execute_table_sql(
        &self,
        server: &Arc<ClientRpcServer>,
        sql: &str,
        username: &str,
        session_db: Option<String>,
        caller_session_id: Option<i64>,
        stmt_id: i64,
    ) -> TsExecuteStatementResp {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let upper = trimmed.to_ascii_uppercase();
        if matches!(
            upper.split_whitespace().collect::<Vec<_>>().as_slice(),
            ["SHOW", "CLUSTER"] | ["SHOW", "DATANODES"] | ["SHOW", "REGIONS"]
        ) {
            if let Some(ov) = self.refresh_overview().await {
                if let Some(resp) = Self::format_cluster_show(&upper, &ov) {
                    return resp.into_ts_execute_resp();
                }
            }
        }
        if let Some(ops_cmd) = parse_cluster_ops_sql(trimmed) {
            return match self
                .execute_cluster_ops_command(server, username, ops_cmd)
                .await
            {
                Ok(()) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: Some("EXECUTE_STATEMENT_SUCCESS".into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                Err(e) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: e.status_code().code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
        }

        let Ok(stmt) = parse_sql(trimmed) else {
            return Self::execute_local_table_sql(
                server,
                sql,
                username,
                session_db,
                caller_session_id,
                stmt_id,
            )
            .await;
        };

        match &stmt {
            Statement::ExecutePrepared { name, parameters } => {
                if let Some(sid) = caller_session_id {
                    match server
                        .sessions
                        .get_prepared_statement(sid, name)
                        .and_then(|e| bind_prepared_sql(&e.sql, parameters))
                    {
                        Ok(bound_sql) => {
                            Box::pin(self.execute_table_sql(
                                server,
                                &bound_sql,
                                username,
                                session_db,
                                caller_session_id,
                                stmt_id,
                            ))
                            .await
                        }
                        Err(e) => TsExecuteStatementResp {
                            status: TsStatus {
                                code: e.status_code().code(),
                                message: Some(e.to_string().into()),
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    }
                } else {
                    Self::execute_local_table_sql(
                        server,
                        sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    )
                    .await
                }
            }
            Statement::ExecuteImmediate {
                sql: inner_sql,
                parameters,
            } => match bind_prepared_sql(inner_sql, parameters) {
                Ok(bound_sql) => {
                    Box::pin(self.execute_table_sql(
                        server,
                        &bound_sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    ))
                    .await
                }
                Err(e) => TsExecuteStatementResp {
                    status: TsStatus {
                        code: e.status_code().code(),
                        message: Some(e.to_string().into()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            },
            // Mutating RBAC SQL: apply locally and broadcast across all peer DataNodes.
            Statement::Auth(
                TableAuthStatement::CreateUser { .. }
                | TableAuthStatement::DropUser { .. }
                | TableAuthStatement::AlterUserPassword { .. }
                | TableAuthStatement::CreateRole { .. }
                | TableAuthStatement::DropRole { .. }
                | TableAuthStatement::GrantRole { .. }
                | TableAuthStatement::RevokeRole { .. }
                | TableAuthStatement::Grant { .. }
                | TableAuthStatement::Revoke { .. },
            ) => {
                self.broadcast_table_ddl(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                )
                .await
            }
            // Table DDL: apply locally and broadcast to all peer DataNodes with hinted handoff.
            Statement::CreateDB { name, .. } => {
                let resp = self
                    .broadcast_table_ddl(
                        server,
                        sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    )
                    .await;
                if resp.status.code == TSStatusCode::SuccessStatus.code() {
                    let db_key = format!("table:{}", strip_ident_quotes(name));
                    self.submit_ddl_procedure_best_effort(ProcedureKind::CreateDatabase {
                        database: db_key,
                        ttl_ms: None,
                        schema_rf: 1,
                        data_rf: self.data_replication_factor,
                        step: CreateDbStep::PersistMeta,
                    })
                    .await;
                }
                resp
            }
            Statement::CreateTable { target, .. } => {
                let db_opt = target
                    .database
                    .as_deref()
                    .or(session_db.as_deref())
                    .map(strip_ident_quotes);
                let resp = self
                    .broadcast_table_ddl(
                        server,
                        sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    )
                    .await;
                if resp.status.code == TSStatusCode::SuccessStatus.code() {
                    if let Some(db) = db_opt {
                        let tbl = strip_ident_quotes(&target.name);
                        self.submit_ddl_procedure_best_effort(ProcedureKind::CreateTable {
                            database: format!("table:{db}"),
                            table: tbl,
                            schema_json: sql.to_string(),
                            step: CreateTableStep::PreCreate,
                        })
                        .await;
                    }
                }
                resp
            }
            Statement::AlterDB { .. } | Statement::AlterTable { .. } => {
                self.broadcast_table_ddl(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                )
                .await
            }
            Statement::DropDB { name, .. } => {
                let resp = self
                    .broadcast_table_ddl(
                        server,
                        sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    )
                    .await;
                if resp.status.code == TSStatusCode::SuccessStatus.code() {
                    let db_key = format!("table:{}", strip_ident_quotes(name));
                    self.partition_cache.invalidate_database(&db_key);
                    self.submit_ddl_procedure_best_effort(ProcedureKind::DropDatabase {
                        database: db_key,
                        step: DropDbStep::InvalidateDataNodes,
                    })
                    .await;
                }
                resp
            }
            Statement::DropTable { target, .. } => {
                let db_opt = target
                    .database
                    .as_deref()
                    .or(session_db.as_deref())
                    .map(strip_ident_quotes);
                let resp = self
                    .broadcast_table_ddl(
                        server,
                        sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    )
                    .await;
                if resp.status.code == TSStatusCode::SuccessStatus.code() {
                    if let Some(db) = db_opt {
                        let db_key = format!("table:{db}");
                        let tbl = strip_ident_quotes(&target.name);
                        self.partition_cache.invalidate_table(&db_key, &tbl);
                        self.submit_ddl_procedure_best_effort(ProcedureKind::DropTable {
                            database: db_key,
                            table: tbl,
                            step: DropTableStep::InvalidateDataNodes,
                        })
                        .await;
                    }
                }
                resp
            }

            // Table DML: route and replicate to the owning DataRegion replicas.
            Statement::Insert(_) | Statement::Update(_) | Statement::Delete(_) => {
                let Some((db, tbl)) = extract_table_target_for_dml(&stmt, session_db.as_deref())
                else {
                    return Self::execute_local_table_sql(
                        server,
                        sql,
                        username,
                        session_db,
                        caller_session_id,
                        stmt_id,
                    )
                    .await;
                };
                let (db_key, device_key) = table_partition_keys(&db, &tbl);
                let region = match self.resolve_data_partition(&db_key, &device_key, 0).await {
                    Ok(r) => r,
                    Err(e) => {
                        return TsExecuteStatementResp {
                            status: TsStatus {
                                code: e.status_code().code(),
                                message: Some(e.to_string().into()),
                                ..Default::default()
                            },
                            ..Default::default()
                        };
                    }
                };
                self.replicate_table_write_to_region(
                    server,
                    &region,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                )
                .await
            }

            // Table data reads: route to a healthy replica owning the target table's DataRegion.
            Statement::ShowDevices { target, .. } | Statement::CountDevices { target, .. } => {
                let db_opt = target
                    .database
                    .as_deref()
                    .or(session_db.as_deref())
                    .map(strip_ident_quotes);
                let refs = match db_opt {
                    Some(db) => vec![(db, strip_ident_quotes(&target.name))],
                    None => Vec::new(),
                };
                self.route_table_read_query(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                    &refs,
                )
                .await
            }
            Statement::Query(q) => {
                let mut refs = Vec::new();
                extract_tables_from_query(q, session_db.as_deref(), &mut refs);
                self.route_table_read_query(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                    &refs,
                )
                .await
            }
            Statement::IoTDBAdmin { kind, .. } if kind == "IOTDB_QUERY_EXT" => {
                let mut refs = Vec::new();
                extract_tables_from_ext_sql(sql, session_db.as_deref(), &server.catalog, &mut refs);
                self.route_table_read_query(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                    &refs,
                )
                .await
            }
            Statement::Explain { statement, .. } => {
                let mut refs = Vec::new();
                match statement.as_ref() {
                    Statement::Query(q) => {
                        extract_tables_from_query(q, session_db.as_deref(), &mut refs);
                    }
                    Statement::IoTDBAdmin { kind, .. } if kind == "IOTDB_QUERY_EXT" => {
                        extract_tables_from_ext_sql(
                            sql,
                            session_db.as_deref(),
                            &server.catalog,
                            &mut refs,
                        );
                    }
                    _ => {}
                }
                self.route_table_read_query(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                    &refs,
                )
                .await
            }

            // Session-scoped / catalog-replicated metadata statements run locally.
            _ => {
                Self::execute_local_table_sql(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                )
                .await
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn route_table_read_query(
        &self,
        server: &Arc<ClientRpcServer>,
        sql: &str,
        username: &str,
        session_db: Option<String>,
        caller_session_id: Option<i64>,
        stmt_id: i64,
        table_refs: &[(String, String)],
    ) -> TsExecuteStatementResp {
        if table_refs.is_empty()
            || table_refs
                .iter()
                .any(|(db, _)| db.eq_ignore_ascii_case("information_schema"))
        {
            return Self::execute_local_table_sql(
                server,
                sql,
                username,
                session_db,
                caller_session_id,
                stmt_id,
            )
            .await;
        }

        let Some(ov) = self.refresh_overview().await else {
            return Self::execute_local_table_sql(
                server,
                sql,
                username,
                session_db,
                caller_session_id,
                stmt_id,
            )
            .await;
        };

        let mut unique_refs = Vec::new();
        for pair in table_refs {
            if !unique_refs.contains(pair) {
                unique_refs.push(pair.clone());
            }
        }

        let mut resolved_regions = Vec::new();
        for (db, tbl) in &unique_refs {
            let (db_key, device_key) = table_partition_keys(db, tbl);
            let db_has_region = ov.regions.iter().any(|r| {
                r.region_id.group_type == ConsensusGroupType::DataRegion && r.database == db_key
            });
            if !db_has_region {
                continue;
            }
            if let Ok(region) = self.resolve_data_partition(&db_key, &device_key, 0).await {
                resolved_regions.push(region);
            }
        }

        if resolved_regions.is_empty() {
            return Self::execute_local_table_sql(
                server,
                sql,
                username,
                session_db,
                caller_session_id,
                stmt_id,
            )
            .await;
        }

        // Order candidate DataNodes: prefer any healthy replica that hosts all referenced tables.
        let mut candidates = Self::pick_healthy_replicas_ordered(&ov, &resolved_regions[0]);
        if resolved_regions.len() > 1 {
            let common: Vec<i32> = candidates
                .iter()
                .copied()
                .filter(|dn| {
                    resolved_regions[1..]
                        .iter()
                        .all(|r| r.data_node_ids.contains(dn))
                })
                .collect();
            if !common.is_empty() {
                let mut prioritized = common;
                for c in candidates {
                    if !prioritized.contains(&c) {
                        prioritized.push(c);
                    }
                }
                candidates = prioritized;
            }
        }

        let self_id = self.node_id();
        let mut last_err: Option<TsExecuteStatementResp> = None;
        for dn_id in candidates {
            if dn_id == self_id {
                return Self::execute_local_table_sql(
                    server,
                    sql,
                    username,
                    session_db,
                    caller_session_id,
                    stmt_id,
                )
                .await;
            }
            let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) else {
                continue;
            };
            let cmd = InternalRpcCommand::ForwardTableSql {
                database: session_db.clone(),
                sql: sql.to_string(),
                username: username.to_string(),
            };
            match DataNodeInternalRpcClient::send_endpoint(&ep, &cmd).await {
                Ok(r) if r.code == TSStatusCode::SuccessStatus.code() => {
                    return r.into_ts_execute_resp();
                }
                Ok(r)
                    if r.code != TSStatusCode::InternalRequestTimeOut.code()
                        && r.code != TSStatusCode::InternalServerError.code() =>
                {
                    return r.into_ts_execute_resp();
                }
                Ok(r) => {
                    last_err = Some(r.into_ts_execute_resp());
                }
                Err(e) => {
                    last_err = Some(TsExecuteStatementResp {
                        status: TsStatus {
                            code: e.status_code().code(),
                            message: Some(e.to_string().into()),
                            ..Default::default()
                        },
                        ..Default::default()
                    });
                }
            }
        }

        if let Some(err) = last_err {
            return err;
        }
        Self::execute_local_table_sql(
            server,
            sql,
            username,
            session_db,
            caller_session_id,
            stmt_id,
        )
        .await
    }

    /// Routes and replicates a single-target Thrift binary write RPC (`insertTablet` Tree/Table,
    /// `insertRecord`, `insertRecordsOfOneDevice`, `insertStringRecord`,
    /// `insertStringRecordsOfOneDevice`) across the target `DataRegion`'s replicas.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_thrift_write<F>(
        &self,
        method: &str,
        is_table: bool,
        database: Option<String>,
        username: &str,
        db_key: &str,
        device_key: &str,
        timestamp: i64,
        thrift_bytes: Vec<u8>,
        local_exec: F,
    ) -> Result<()>
    where
        F: FnOnce() -> Result<()>,
    {
        let region = self
            .resolve_data_partition(db_key, device_key, timestamp)
            .await?;
        let remote_cmd = InternalRpcCommand::ForwardThriftWrite {
            method: method.to_string(),
            is_table,
            database,
            username: username.to_string(),
            thrift_bytes,
        };
        self.replicate_write_to_region(&region, local_exec, remote_cmd)
            .await
    }

    /// Routes a Thrift `insertTablet` (both Tree and Table `write_to_table=true`) across replicas.
    pub async fn execute_thrift_insert_tablet(
        &self,
        server: &ClientRpcServer,
        req: &TsInsertTabletReq,
        session: &ClientSession,
    ) -> Result<()> {
        let is_tree = req.write_to_table != Some(true)
            && (session.sql_dialect == SqlDialect::Tree || req.prefix_path.starts_with("root."));
        let thrift_bytes = encode_thrift_msg(req)?;
        if is_tree {
            let db = Self::extract_db_from_device(req.prefix_path.as_str());
            // Check all distinct time partitions present in `req.timestamps` so a multi-partition
            // Thrift tablet routes to every spanned DataRegion (not only `timestamps[0]`).
            let mut seen_slots = BTreeSet::new();
            let mut target_regions: BTreeMap<i32, RegionReplicaSet> = BTreeMap::new();
            for chunk in req.timestamps.as_ref().chunks_exact(8) {
                let ts = i64::from_be_bytes(chunk.try_into().unwrap());
                let slot = self.time_calc.time_partition_id(ts);
                if seen_slots.insert(slot) {
                    let region = self
                        .resolve_data_partition(&db, req.prefix_path.as_str(), ts)
                        .await?;
                    target_regions.entry(region.region_id.id).or_insert(region);
                }
            }
            if target_regions.is_empty() {
                let ts0 = first_be_i64(req.timestamps.as_ref()).unwrap_or(0);
                let region = self
                    .resolve_data_partition(&db, req.prefix_path.as_str(), ts0)
                    .await?;
                target_regions.insert(region.region_id.id, region);
            }
            for (_, region) in target_regions {
                let remote_cmd = InternalRpcCommand::ForwardThriftWrite {
                    method: "insertTablet".to_string(),
                    is_table: false,
                    database: None,
                    username: session.username.clone(),
                    thrift_bytes: thrift_bytes.clone(),
                };
                self.replicate_write_to_region(
                    &region,
                    || {
                        execute_tree_insert_tablet(
                            req,
                            &server.tree_schema,
                            &server.storage,
                            &server.tree_write_config,
                        )
                    },
                    remote_cmd,
                )
                .await?;
            }
            Ok(())
        } else {
            let (db_name, tbl_name) =
                split_qualified_name(req.prefix_path.as_str(), session.database.as_deref())
                    .ok_or_else(|| {
                        IoTDBError::status(
                            TSStatusCode::SemanticError,
                            "database is not set on session for insertTablet",
                        )
                    })?;
            let (db_key, device_key) = table_partition_keys(&db_name, &tbl_name);
            self.execute_thrift_write(
                "insertTablet",
                true,
                session.database.clone(),
                &session.username,
                &db_key,
                &device_key,
                0,
                thrift_bytes,
                || handle_insert_tablet_rpc(req, session, &server.catalog, &server.storage),
            )
            .await
        }
    }

    /// Routes a Thrift `insertTablets` batch by grouping tablets per target `DataRegion`.
    pub async fn execute_thrift_insert_tablets(
        &self,
        server: &ClientRpcServer,
        req: &TsInsertTabletsReq,
        username: &str,
    ) -> Result<()> {
        if req.prefix_paths.is_empty() {
            return Ok(());
        }
        let mut by_region: BTreeMap<i32, (RegionReplicaSet, Vec<usize>)> = BTreeMap::new();
        for i in 0..req.prefix_paths.len() {
            let dev = req.prefix_paths[i].as_str();
            let db = Self::extract_db_from_device(dev);
            let ts0 = req
                .timestamps_list
                .get(i)
                .and_then(|b| first_be_i64(b.as_ref()))
                .unwrap_or(0);
            let region = self.resolve_data_partition(&db, dev, ts0).await?;
            by_region
                .entry(region.region_id.id)
                .or_insert_with(|| (region, Vec::new()))
                .1
                .push(i);
        }
        for (_, (region, idxs)) in by_region {
            let sub = TsInsertTabletsReq {
                session_id: req.session_id,
                prefix_paths: idxs.iter().map(|&i| req.prefix_paths[i].clone()).collect(),
                measurements_list: idxs
                    .iter()
                    .map(|&i| req.measurements_list[i].clone())
                    .collect(),
                values_list: idxs.iter().map(|&i| req.values_list[i].clone()).collect(),
                timestamps_list: idxs
                    .iter()
                    .map(|&i| req.timestamps_list[i].clone())
                    .collect(),
                types_list: idxs.iter().map(|&i| req.types_list[i].clone()).collect(),
                size_list: idxs.iter().map(|&i| req.size_list[i]).collect(),
                is_aligned: req.is_aligned,
            };
            let bytes = encode_thrift_msg(&sub)?;
            let remote_cmd = InternalRpcCommand::ForwardThriftWrite {
                method: "insertTablets".to_string(),
                is_table: false,
                database: None,
                username: username.to_string(),
                thrift_bytes: bytes,
            };
            self.replicate_write_to_region(
                &region,
                || {
                    execute_tree_insert_tablets(
                        &sub,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_write_config,
                    )
                },
                remote_cmd,
            )
            .await?;
        }
        Ok(())
    }

    /// Routes a Thrift `insertRecords` batch by grouping records per target `DataRegion`.
    pub async fn execute_thrift_insert_records(
        &self,
        server: &ClientRpcServer,
        req: &TsInsertRecordsReq,
        username: &str,
    ) -> Result<()> {
        if req.prefix_paths.is_empty() {
            return Ok(());
        }
        let mut by_region: BTreeMap<i32, (RegionReplicaSet, Vec<usize>)> = BTreeMap::new();
        for i in 0..req.prefix_paths.len() {
            let dev = req.prefix_paths[i].as_str();
            let db = Self::extract_db_from_device(dev);
            let ts = req.timestamps.get(i).copied().unwrap_or(0);
            let region = self.resolve_data_partition(&db, dev, ts).await?;
            by_region
                .entry(region.region_id.id)
                .or_insert_with(|| (region, Vec::new()))
                .1
                .push(i);
        }
        for (_, (region, idxs)) in by_region {
            let sub = TsInsertRecordsReq {
                session_id: req.session_id,
                prefix_paths: idxs.iter().map(|&i| req.prefix_paths[i].clone()).collect(),
                measurements_list: idxs
                    .iter()
                    .map(|&i| req.measurements_list[i].clone())
                    .collect(),
                values_list: idxs.iter().map(|&i| req.values_list[i].clone()).collect(),
                timestamps: idxs.iter().map(|&i| req.timestamps[i]).collect(),
                is_aligned: req.is_aligned,
            };
            let bytes = encode_thrift_msg(&sub)?;
            let remote_cmd = InternalRpcCommand::ForwardThriftWrite {
                method: "insertRecords".to_string(),
                is_table: false,
                database: None,
                username: username.to_string(),
                thrift_bytes: bytes,
            };
            self.replicate_write_to_region(
                &region,
                || {
                    execute_tree_insert_records(
                        &sub,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_write_config,
                    )
                },
                remote_cmd,
            )
            .await?;
        }
        Ok(())
    }

    /// Routes a Thrift `insertStringRecords` batch by grouping records per target `DataRegion`.
    pub async fn execute_thrift_insert_string_records(
        &self,
        server: &ClientRpcServer,
        req: &TsInsertStringRecordsReq,
        username: &str,
    ) -> Result<()> {
        if req.prefix_paths.is_empty() {
            return Ok(());
        }
        let mut by_region: BTreeMap<i32, (RegionReplicaSet, Vec<usize>)> = BTreeMap::new();
        for i in 0..req.prefix_paths.len() {
            let dev = req.prefix_paths[i].as_str();
            let db = Self::extract_db_from_device(dev);
            let ts = req.timestamps.get(i).copied().unwrap_or(0);
            let region = self.resolve_data_partition(&db, dev, ts).await?;
            by_region
                .entry(region.region_id.id)
                .or_insert_with(|| (region, Vec::new()))
                .1
                .push(i);
        }
        for (_, (region, idxs)) in by_region {
            let sub = TsInsertStringRecordsReq {
                session_id: req.session_id,
                prefix_paths: idxs.iter().map(|&i| req.prefix_paths[i].clone()).collect(),
                measurements_list: idxs
                    .iter()
                    .map(|&i| req.measurements_list[i].clone())
                    .collect(),
                values_list: idxs.iter().map(|&i| req.values_list[i].clone()).collect(),
                timestamps: idxs.iter().map(|&i| req.timestamps[i]).collect(),
                is_aligned: req.is_aligned,
            };
            let bytes = encode_thrift_msg(&sub)?;
            let remote_cmd = InternalRpcCommand::ForwardThriftWrite {
                method: "insertStringRecords".to_string(),
                is_table: false,
                database: None,
                username: username.to_string(),
                thrift_bytes: bytes,
            };
            self.replicate_write_to_region(
                &region,
                || {
                    execute_tree_insert_string_records(
                        &sub,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_write_config,
                    )
                },
                remote_cmd,
            )
            .await?;
        }
        Ok(())
    }

    /// Public helper extracting `root.<db>` from a Tree device path.
    pub fn tree_db_from_device(device: &str) -> String {
        Self::extract_db_from_device(device)
    }
}

fn first_be_i64(buf: &[u8]) -> Option<i64> {
    if buf.len() < 8 {
        return None;
    }
    Some(i64::from_be_bytes([
        buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
    ]))
}

fn strip_ident_quotes(s: &str) -> String {
    let trimmed = s.trim();
    let stripped = trimmed
        .strip_prefix('`')
        .and_then(|x| x.strip_suffix('`'))
        .or_else(|| trimmed.strip_prefix('"').and_then(|x| x.strip_suffix('"')))
        .unwrap_or(trimmed);
    stripped.to_ascii_lowercase()
}

fn split_qualified_name(raw: &str, default_db: Option<&str>) -> Option<(String, String)> {
    let trimmed = raw.trim();
    if let Some((db, tbl)) = trimmed.split_once('.') {
        Some((strip_ident_quotes(db), strip_ident_quotes(tbl)))
    } else {
        let db = default_db?;
        Some((strip_ident_quotes(db), strip_ident_quotes(trimmed)))
    }
}

fn table_partition_keys(db: &str, table: &str) -> (String, String) {
    let db_norm = strip_ident_quotes(db);
    let tbl_norm = strip_ident_quotes(table);
    (
        format!("table:{db_norm}"),
        format!("table:{db_norm}.{tbl_norm}"),
    )
}

fn extract_table_target_for_dml(
    stmt: &Statement,
    default_db: Option<&str>,
) -> Option<(String, String)> {
    match stmt {
        Statement::Insert(ins) => split_qualified_name(&ins.table.to_string(), default_db),
        Statement::Delete(del) => {
            let tables = match &del.from {
                FromTable::WithFromKeyword(t) | FromTable::WithoutKeyword(t) => t,
            };
            for twj in tables {
                if let TableFactor::Table { name, .. } = &twj.relation {
                    if let Some(pair) = split_qualified_name(&name.to_string(), default_db) {
                        return Some(pair);
                    }
                }
            }
            None
        }
        Statement::Update(sp) => {
            if let SpStatement::Update { table, .. } = sp.as_ref() {
                if let TableFactor::Table { name, .. } = &table.relation {
                    return split_qualified_name(&name.to_string(), default_db);
                }
            }
            None
        }
        _ => None,
    }
}

fn extract_tables_from_factor(
    factor: &TableFactor,
    default_db: Option<&str>,
    out: &mut Vec<(String, String)>,
) {
    match factor {
        TableFactor::Table { name, args, .. } => {
            if let Some(tf_args) = args {
                for (idx, farg) in tf_args.args.iter().enumerate() {
                    let (param_name, arg_expr) = match farg {
                        sqlparser::ast::FunctionArg::Named { name, arg, .. } => {
                            (Some(name.value.to_ascii_uppercase()), arg)
                        }
                        sqlparser::ast::FunctionArg::ExprNamed { arg, .. } => (None, arg),
                        sqlparser::ast::FunctionArg::Unnamed(arg) => (None, arg),
                    };
                    let is_table_param = match param_name.as_deref() {
                        Some("DATA" | "INPUT" | "TABLE" | "TARGETS") => true,
                        None => idx == 0,
                        _ => false,
                    };
                    if let sqlparser::ast::FunctionArgExpr::Expr(e) = arg_expr {
                        match e {
                            sqlparser::ast::Expr::Identifier(ident) if is_table_param => {
                                if let Some(pair) = split_qualified_name(&ident.value, default_db) {
                                    out.push(pair);
                                }
                            }
                            sqlparser::ast::Expr::CompoundIdentifier(idents)
                                if is_table_param && idents.len() == 2 =>
                            {
                                let q = format!("{}.{}", idents[0].value, idents[1].value);
                                if let Some(pair) = split_qualified_name(&q, default_db) {
                                    out.push(pair);
                                }
                            }
                            sqlparser::ast::Expr::Subquery(sub) => {
                                extract_tables_from_query(sub, default_db, out);
                            }
                            sqlparser::ast::Expr::Nested(inner) => {
                                if let sqlparser::ast::Expr::Subquery(sub) = inner.as_ref() {
                                    extract_tables_from_query(sub, default_db, out);
                                }
                            }
                            _ => {}
                        }
                    }
                }
            } else if let Some(pair) = split_qualified_name(&name.to_string(), default_db) {
                out.push(pair);
            }
        }
        TableFactor::Derived { subquery, .. } => {
            extract_tables_from_query(subquery, default_db, out);
        }
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => {
            extract_tables_from_factor(&table_with_joins.relation, default_db, out);
            for j in &table_with_joins.joins {
                extract_tables_from_factor(&j.relation, default_db, out);
            }
        }
        _ => {}
    }
}

fn extract_tables_from_ext_sql(
    sql: &str,
    default_db: Option<&str>,
    catalog: &crate::catalog::Catalog,
    out: &mut Vec<(String, String)>,
) {
    let mut stripped = String::with_capacity(sql.len());
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    while i < n {
        if bytes[i] == b'\'' {
            stripped.push(' ');
            i += 1;
            while i < n {
                if bytes[i] == b'\'' {
                    i += 1;
                    if i < n && bytes[i] == b'\'' {
                        i += 1;
                    } else {
                        break;
                    }
                } else {
                    i += 1;
                }
            }
        } else if bytes[i] == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            stripped.push(' ');
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
        } else if bytes[i] == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            stripped.push(' ');
            i += 2;
            while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(n);
        } else {
            let ch = sql[i..].chars().next().unwrap();
            if ch.is_alphanumeric() || matches!(ch, '_' | '.' | '$' | '"' | '`') {
                stripped.push(ch);
            } else {
                stripped.push(' ');
            }
            i += ch.len_utf8();
        }
    }

    let cur_db = default_db.map(strip_ident_quotes);
    for raw_tok in stripped.split_whitespace() {
        let tok = raw_tok
            .trim_matches('.')
            .trim_matches('"')
            .trim_matches('`');
        if tok.is_empty() {
            continue;
        }
        if let Some((d, t)) = tok.split_once('.') {
            let db = strip_ident_quotes(d);
            let tbl = strip_ident_quotes(t);
            if !db.eq_ignore_ascii_case("information_schema")
                && catalog.get_table(&db, &tbl).is_some()
            {
                out.push((db, tbl));
            }
        } else if let Some(ref db) = cur_db {
            let tbl = strip_ident_quotes(tok);
            if !db.eq_ignore_ascii_case("information_schema")
                && catalog.get_table(db, &tbl).is_some()
            {
                out.push((db.clone(), tbl));
            }
        }
    }
}

fn extract_tables_from_set_expr(
    expr: &SetExpr,
    default_db: Option<&str>,
    out: &mut Vec<(String, String)>,
) {
    match expr {
        SetExpr::Select(sel) => {
            for twj in &sel.from {
                extract_tables_from_factor(&twj.relation, default_db, out);
                for j in &twj.joins {
                    extract_tables_from_factor(&j.relation, default_db, out);
                }
            }
        }
        SetExpr::Query(sub) => extract_tables_from_query(sub, default_db, out),
        SetExpr::SetOperation { left, right, .. } => {
            extract_tables_from_set_expr(left, default_db, out);
            extract_tables_from_set_expr(right, default_db, out);
        }
        _ => {}
    }
}

fn extract_tables_from_query(
    q: &sqlparser::ast::Query,
    default_db: Option<&str>,
    out: &mut Vec<(String, String)>,
) {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            extract_tables_from_query(&cte.query, default_db, out);
        }
    }
    extract_tables_from_set_expr(&q.body, default_db, out);
}

fn format_tree_literal_sql(lit: &TreeLiteral) -> String {
    match lit {
        TreeLiteral::Null => "NULL".to_string(),
        TreeLiteral::Bool(b) => if *b { "true" } else { "false" }.to_string(),
        TreeLiteral::Int(i) => i.to_string(),
        TreeLiteral::Float(f) => {
            if f.is_nan() {
                "NaN".to_string()
            } else if f.is_infinite() {
                if f.is_sign_positive() {
                    "Infinity".to_string()
                } else {
                    "-Infinity".to_string()
                }
            } else {
                f.to_string()
            }
        }
        TreeLiteral::String(s) => format!("'{}'", s.replace('\'', "''")),
        TreeLiteral::Raw(raw) => raw.clone(),
    }
}

fn ts_value_data_type(v: &TsValue) -> TSDataType {
    match v {
        TsValue::Boolean(_) => TSDataType::Boolean,
        TsValue::Int32(_) => TSDataType::Int32,
        TsValue::Date(_) => TSDataType::Date,
        TsValue::Int64(_) => TSDataType::Int64,
        TsValue::Timestamp(_) => TSDataType::Timestamp,
        TsValue::Float(_) => TSDataType::Float,
        TsValue::Double(_) => TSDataType::Double,
        TsValue::Text(_) => TSDataType::Text,
        TsValue::String(_) => TSDataType::String,
        TsValue::Blob(_) => TSDataType::Blob,
    }
}

fn ts_value_opt_to_json(v: Option<&TsValue>) -> Value {
    match v {
        None => Value::Null,
        Some(TsValue::Boolean(b)) => Value::Bool(*b),
        Some(TsValue::Int32(i)) | Some(TsValue::Date(i)) => Value::from(*i),
        Some(TsValue::Int64(i)) | Some(TsValue::Timestamp(i)) => Value::from(*i),
        Some(TsValue::Float(f)) => serde_json::Number::from_f64(f64::from(*f))
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Some(TsValue::Double(d)) => serde_json::Number::from_f64(*d)
            .map(Value::Number)
            .unwrap_or(Value::Null),
        Some(TsValue::Text(b)) | Some(TsValue::String(b)) | Some(TsValue::Blob(b)) => {
            Value::String(b.to_string_lossy().into_owned())
        }
    }
}

/// Spawns the background DataNode registration + ConfigNode heartbeat + durable `IoTConsensus`
/// catch-up / hint-replay task.
pub fn spawn_datanode_cluster_loop(
    runtime: Arc<ClusterRuntime>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        // Retry registration quickly at boot until a ConfigNode Leader is elected.
        for _ in 0..30 {
            if *shutdown.borrow() {
                return;
            }
            match runtime.register_once().await {
                Ok(id) => {
                    info!(
                        node_id = id,
                        advertise = %runtime.advertise_host,
                        internal_port = runtime.internal_port,
                        data_consensus_port = runtime.data_consensus_port,
                        "Registered DataNode with ConfigNode cluster"
                    );
                    break;
                }
                Err(e) => {
                    debug!("Waiting for ConfigNode Leader to register DataNode: {e}");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        }

        // Spawn dedicated background IoTConsensus catch-up & WAL GC task if attached.
        let consensus_task = runtime.consensus_manager().map(|cm| {
            let mut c_shutdown = shutdown.clone();
            let c_runtime = Arc::clone(&runtime);
            tokio::spawn(async move {
                let notify = cm.sync_notify();
                let mut sync_tick = tokio::time::interval(Duration::from_millis(250));
                loop {
                    tokio::select! {
                        _ = c_shutdown.changed() => {
                            if *c_shutdown.borrow() {
                                break;
                            }
                        }
                        _ = sync_tick.tick() => {}
                        _ = notify.notified() => {}
                    }
                    if *c_shutdown.borrow() {
                        break;
                    }
                    if let Some(ov) = c_runtime.cached_overview() {
                        cm.sync_from_overview(&ov);
                    }
                    let cm_clone = Arc::clone(&cm);
                    let _ = tokio::task::spawn_blocking(move || {
                        cm_clone.sync_all_groups();
                    })
                    .await;
                }
            })
        });

        let mut ticker = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                _ = ticker.tick() => {
                    runtime.heartbeat_and_replay_hints().await;
                }
            }
        }
        if let Some(h) = consensus_task {
            let _ = h.await;
        }
    })
}
