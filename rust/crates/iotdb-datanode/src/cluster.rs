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
use iotdb_common::{IoTDBError, Result, TSStatusCode, TimePartitionCalculator, IOTDB_VERSION};
use iotdb_confignode::{
    ClusterOverview, ConfigControlClient, ConfigControlRequest, ConfigControlResponse,
    DataNodeLocation, DataNodeSyncHook, NodeStatus, PartitionManager, RegionReplicaSet,
    SeriesPartitionExecutor,
};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusGroupType, ConsensusRequest, ConsensusResponse, IoTConsensusNode,
    MultiGroupTcpIoTServer, StateMachine, TcpIoTTransport,
};
use iotdb_schema::SchemaRegion;
use iotdb_sql::{
    parse_sql, parse_tree_sql, Statement, TableAuthStatement, TreeLiteral, TreeStatement,
};
use iotdb_storage::{SnapshotLoader, SnapshotTaker, SNAPSHOT_LOG_FILENAME};
use iotdb_thrift::client::{
    TsExecuteStatementResp, TsInsertRecordReq, TsInsertRecordsOfOneDeviceReq, TsInsertRecordsReq,
    TsInsertStringRecordReq, TsInsertStringRecordsOfOneDeviceReq, TsInsertStringRecordsReq,
    TsInsertTabletReq, TsInsertTabletsReq,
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

use crate::executor::execute_statement_with_auth;
use crate::prepared::bind_prepared_sql;
use crate::rpc::ClientRpcServer;
use crate::session::{ClientSession, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::tree_executor::execute_tree_statement;
use crate::tree_write::{
    execute_tree_ddl_or_insert_sql, execute_tree_insert_record, execute_tree_insert_records,
    execute_tree_insert_records_of_one_device, execute_tree_insert_string_record,
    execute_tree_insert_string_records, execute_tree_insert_string_records_of_one_device,
    execute_tree_insert_tablet, execute_tree_insert_tablets, write_tree_row, TreeWriteConfig,
};
use crate::tsblock::{TsBlock, TsColumn};
use crate::write::handle_insert_tablet_rpc;

const MAX_INTERNAL_RPC_FRAME: usize = 64 * 1024 * 1024;
const MAX_PENDING_HINTS_PER_NODE: usize = 4096;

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
    /// Native Thrift write RPC (`insertTablet`, `insertRecord`, etc.) forwarded losslessly.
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
}

impl DataNodeInternalRpcServer {
    pub fn new(server: Arc<ClientRpcServer>, partition_cache: Arc<ClusterPartitionCache>) -> Self {
        Self {
            server,
            partition_cache,
            consensus: RwLock::new(None),
        }
    }

    /// Attaches a durable [`DataRegionConsensusManager`] so `ReplicateInRegion` RPCs forwarded
    /// from non-replica coordinators persist into the local replica's `IoTConsensusNode`.
    pub fn attach_consensus(&self, consensus: Arc<DataRegionConsensusManager>) {
        *self.consensus.write() = Some(consensus);
    }

    pub fn handle_command(&self, cmd: InternalRpcCommand) -> InternalRpcResponse {
        match cmd {
            InternalRpcCommand::ReplicateInRegion { region, command } => {
                if let Some(cm) = self.consensus.read().clone() {
                    match cm.commit_data_region_sync(&region, *command) {
                        Ok(resp) => resp,
                        Err(e) => InternalRpcResponse::err(e.status_code().code(), e.to_string()),
                    }
                } else {
                    execute_local_internal_command(&self.server, &self.partition_cache, *command)
                }
            }
            other => execute_local_internal_command(&self.server, &self.partition_cache, other),
        }
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> anyhow::Result<()> {
        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    if *shutdown.borrow() {
                        break;
                    }
                }
                res = listener.accept() => {
                    let (mut stream, _) = res?;
                    let _ = stream.set_nodelay(true);
                    let this = Arc::clone(&self);
                    tokio::spawn(async move {
                        let io_timeout = Duration::from_secs(10);
                        let mut len_buf = [0u8; 4];
                        if tokio::time::timeout(io_timeout, stream.read_exact(&mut len_buf))
                            .await
                            .ok()
                            .and_then(|r| r.ok())
                            .is_none()
                        {
                            return;
                        }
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
            let resp = execute_statement_with_auth(
                &sql,
                sid,
                stmt_id,
                &server.sessions,
                &server.catalog,
                &server.storage,
                Some(&server.auth),
                Some(&server.audit),
            );
            let _ = server.sessions.close_session(sid);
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
        InternalRpcCommand::CreateRegion { .. } | InternalRpcCommand::DropRegion { .. } => {
            InternalRpcResponse::ok()
        }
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
        let transport = Arc::new(TcpIoTTransport::new(IOT_PEER_CONNECT_TIMEOUT));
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
            let ep = format!("{}:{}", dn.location.internal_ip, port);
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
        let (_idx, resp) = node.write_local_only(ConsensusRequest(payload))?;
        self.sync_node_best_effort(&node, true);
        self.sync_notify.notify_one();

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
        let (_idx, resp) = node.write_local_only(ConsensusRequest(payload))?;
        self.sync_node_best_effort(&node, true);
        self.sync_notify.notify_one();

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
}

/// Real TCP client for forwarding [`InternalRpcCommand`] frames to remote DataNodes.
pub struct DataNodeInternalRpcClient;

impl DataNodeInternalRpcClient {
    pub async fn send(addr: SocketAddr, cmd: &InternalRpcCommand) -> Result<InternalRpcResponse> {
        let stream = tokio::time::timeout(Duration::from_millis(1500), TcpStream::connect(addr))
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
        Self::exchange_on_stream(stream, cmd).await
    }

    /// Resolves `endpoint` (`host:port`) dynamically via DNS and sends `cmd` over TCP.
    pub async fn send_endpoint(
        endpoint: &str,
        cmd: &InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        let mut addrs = tokio::net::lookup_host(endpoint).await.map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("resolve DataNode internal endpoint {endpoint}: {e}"),
            )
        })?;
        let sock = addrs.next().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("no socket address for DataNode endpoint {endpoint}"),
            )
        })?;
        Self::send(sock, cmd).await
    }

    async fn exchange_on_stream(
        mut stream: TcpStream,
        cmd: &InternalRpcCommand,
    ) -> Result<InternalRpcResponse> {
        let _ = stream.set_nodelay(true);
        let payload = serde_json::to_vec(cmd).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode cmd: {e}"),
            )
        })?;
        tokio::time::timeout(Duration::from_secs(5), async {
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
}

/// Parallel TCP MPP Exchange coordinator: fans out a SQL query fragment to all target
/// shard DataNodes over real TCP (`DataNodeInternalRpcClient`), deserializes returned
/// `TsBlock` frames, and merges rows across shards in ascending timestamp order.
pub struct DistributedTcpExchange;

impl DistributedTcpExchange {
    /// Executes `sql` in parallel on every DataNode internal RPC endpoint in `shard_addrs`
    /// and merges all returned `TsBlock` batches in ascending timestamp order.
    pub async fn query_shards(
        shard_addrs: &[SocketAddr],
        sql: &str,
        username: &str,
    ) -> Result<DistributedQueryResult> {
        let mut tasks = Vec::with_capacity(shard_addrs.len());
        for &addr in shard_addrs {
            let cmd = InternalRpcCommand::ExecuteQueryFragment {
                sql: sql.to_string(),
                username: username.to_string(),
            };
            tasks.push(tokio::spawn(async move {
                DataNodeInternalRpcClient::send(addr, &cmd).await
            }));
        }
        Self::collect_and_merge_tasks(tasks).await
    }

    /// Executes `sql` in parallel across DNS `host:port` endpoints and merges returned `TsBlock`s.
    pub async fn query_shards_endpoints(
        shard_endpoints: &[String],
        sql: &str,
        username: &str,
    ) -> Result<DistributedQueryResult> {
        let mut tasks = Vec::with_capacity(shard_endpoints.len());
        for ep in shard_endpoints {
            let endpoint = ep.clone();
            let cmd = InternalRpcCommand::ExecuteQueryFragment {
                sql: sql.to_string(),
                username: username.to_string(),
            };
            tasks.push(tokio::spawn(async move {
                DataNodeInternalRpcClient::send_endpoint(&endpoint, &cmd).await
            }));
        }
        Self::collect_and_merge_tasks(tasks).await
    }

    async fn collect_and_merge_tasks(
        tasks: Vec<tokio::task::JoinHandle<Result<InternalRpcResponse>>>,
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
        Self::merge_responses(responses)
    }

    fn merge_responses(responses: Vec<InternalRpcResponse>) -> Result<DistributedQueryResult> {
        let mut columns: Vec<String> = Vec::new();
        let mut data_types: Vec<String> = Vec::new();
        let mut col_types: Vec<TSDataType> = Vec::new();
        let mut merged_rows: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();
        let mut seq_fallback: i64 = 0;

        for resp in responses {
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
            series_exec: SeriesPartitionExecutor::default(),
            time_calc: TimePartitionCalculator::new(0, 604_800_000),
        }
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
        match ConfigControlClient::call_any(&self.seed_config_nodes, &req).await? {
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
        let resp = ConfigControlClient::call_any(
            &self.seed_config_nodes,
            &ConfigControlRequest::Heartbeat { node_id: nid },
        )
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
                                format!(
                                    "{}:{}",
                                    dn.location.internal_ip, dn.location.internal_port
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
                match DataNodeInternalRpcClient::send_endpoint(&ep, &cmd).await {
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
        if let Ok(ConfigControlResponse::Overview(ov)) = ConfigControlClient::call_any(
            &self.seed_config_nodes,
            &ConfigControlRequest::GetClusterOverview,
        )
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
            .map(|d| format!("{}:{}", d.location.internal_ip, d.location.internal_port))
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
        let resp = ConfigControlClient::call_any(
            &self.seed_config_nodes,
            &ConfigControlRequest::GetOrCreateDataPartition {
                database: db.to_string(),
                device_id: device.to_string(),
                timestamp,
                replication_factor: self.data_replication_factor,
            },
        )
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
                match DataNodeInternalRpcClient::send_endpoint(&ep, &wrapped).await {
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
            remote_tasks.push((
                dn_id,
                cmd_clone.clone(),
                tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint(&ep, &cmd_clone).await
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

        let required = if region.data_node_ids.len() >= 3 {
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
            let ep = format!("{}:{}", dn.location.internal_ip, dn.location.internal_port);
            if DataNodeInternalRpcClient::send_endpoint(&ep, &cmd)
                .await
                .is_err()
            {
                self.queue_hint(dn.location.node_id, cmd.clone());
            }
        }
        Ok(())
    }

    /// Executes or routes a REST/Tree non-query SQL statement across the cluster.
    pub async fn execute_tree_non_query(&self, server: &ClientRpcServer, sql: &str) -> Result<()> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        let stmt = parse_tree_sql(trimmed)?;
        match stmt {
            TreeStatement::Insert {
                device_path, rows, ..
            } => {
                let db = Self::extract_db_from_device(&device_path);
                let ts0 = rows
                    .first()
                    .and_then(|r| r.first())
                    .and_then(|lit| match lit {
                        TreeLiteral::Int(v) => Some(*v),
                        _ => None,
                    })
                    .unwrap_or(0);
                let region = self.resolve_data_partition(&db, &device_path, ts0).await?;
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
            }
            TreeStatement::CreateDatabase { path, .. }
            | TreeStatement::SetTtl { path, .. }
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
            _ => self.broadcast_ddl(server, "root", sql).await,
        }
    }

    /// Routes and replicates an `insertTablet` payload across the target `DataRegion`'s replicas.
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
        let ts0 = timestamps.first().copied().unwrap_or(0);
        let region = self.resolve_data_partition(&db, &device, ts0).await?;
        let remote_cmd = InternalRpcCommand::ForwardInsertTablet {
            device: device.clone(),
            timestamps: timestamps.clone(),
            measurements: measurements.clone(),
            data_types: data_types.clone(),
            values_json: values_json.clone(),
            is_aligned,
        };
        self.replicate_write_to_region(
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
        .await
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
        if matching_regions.len() == 1 {
            let candidates = Self::pick_healthy_replicas_ordered(&ov, matching_regions[0]);
            for dn_id in candidates {
                if dn_id == self_id {
                    return Self::execute_local_tree_query(server, sql, username);
                }
                if let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) {
                    let cmd = InternalRpcCommand::ExecuteQueryFragment {
                        sql: sql.to_string(),
                        username: username.to_string(),
                    };
                    if let Ok(r) = DataNodeInternalRpcClient::send_endpoint(&ep, &cmd).await {
                        if r.code == TSStatusCode::SuccessStatus.code() {
                            return r;
                        }
                    }
                }
            }
            return Self::execute_local_tree_query(server, sql, username);
        }

        // Multi-region fan-out: query 1 healthy replica per distinct DataRegion.
        let mut shard_ids = Vec::new();
        for reg in matching_regions {
            if let Some(dn_id) = Self::pick_healthy_replicas_ordered(&ov, reg)
                .into_iter()
                .next()
            {
                if !shard_ids.contains(&dn_id) {
                    shard_ids.push(dn_id);
                }
            }
        }

        let mut responses = Vec::with_capacity(shard_ids.len());
        let mut remote_endpoints = Vec::new();
        for dn_id in shard_ids {
            if dn_id == self_id {
                responses.push(Self::execute_local_tree_query(server, sql, username));
            } else if let Some(ep) = Self::dn_endpoint_from_overview(&ov, dn_id) {
                remote_endpoints.push(ep);
            }
        }
        if !remote_endpoints.is_empty() {
            let cmd = InternalRpcCommand::ExecuteQueryFragment {
                sql: sql.to_string(),
                username: username.to_string(),
            };
            let mut tasks = Vec::with_capacity(remote_endpoints.len());
            for ep in remote_endpoints {
                let c = cmd.clone();
                tasks.push(tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint(&ep, &c).await
                }));
            }
            for t in tasks {
                if let Ok(Ok(r)) = t.await {
                    responses.push(r);
                }
            }
        }

        match DistributedTcpExchange::merge_responses(responses) {
            Ok(merged) => {
                let frame = merged.block.serialize_to_bytes().unwrap_or_default();
                InternalRpcResponse {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "OK".to_string(),
                    columns: merged.columns,
                    data_types: merged.data_types,
                    ignore_time_stamp: false,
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
    /// routes `INSERT` / Tree DDL via `execute_tree_non_query`, and serves live `SHOW CLUSTER/DATANODES/REGIONS`.
    pub async fn execute_tree_statement_clustered(
        &self,
        server: &ClientRpcServer,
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

        match parse_tree_sql(trimmed) {
            Ok(TreeStatement::Select(_)) => self
                .execute_tree_query(server, sql, &session.username)
                .await
                .into_ts_execute_resp(),
            Ok(
                TreeStatement::Insert { .. }
                | TreeStatement::CreateDatabase { .. }
                | TreeStatement::DeleteDatabase { .. }
                | TreeStatement::CreateTimeseries { .. }
                | TreeStatement::CreateAlignedTimeseries { .. }
                | TreeStatement::DeleteTimeseries { .. }
                | TreeStatement::AlterTimeseries { .. },
            ) => match self.execute_tree_non_query(server, sql).await {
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
            },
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
            Some(sid) => execute_statement_with_auth(
                &sql_owned,
                sid,
                stmt_id,
                &srv.sessions,
                &srv.catalog,
                &srv.storage,
                Some(&srv.auth),
                Some(&srv.audit),
            ),
            None => {
                let sid = srv.sessions.create_authenticated_session(
                    &user_owned,
                    "UTC",
                    SqlDialect::Table,
                    session_db,
                );
                let sid_stmt = srv.sessions.request_statement_id(sid).unwrap_or(stmt_id);
                let resp = execute_statement_with_auth(
                    &sql_owned,
                    sid,
                    sid_stmt,
                    &srv.sessions,
                    &srv.catalog,
                    &srv.storage,
                    Some(&srv.auth),
                    Some(&srv.audit),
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
            let ep = format!("{}:{}", dn.location.internal_ip, dn.location.internal_port);
            let cmd_clone = cmd.clone();
            tasks.push((
                dn_id,
                cmd_clone.clone(),
                tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint(&ep, &cmd_clone).await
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
                match DataNodeInternalRpcClient::send_endpoint(&ep, &wrapped).await {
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
            remote_tasks.push((
                dn_id,
                cmd_clone.clone(),
                tokio::spawn(async move {
                    DataNodeInternalRpcClient::send_endpoint(&ep, &cmd_clone).await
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

        let required = if region.data_node_ids.len() >= 3 {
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
            Statement::CreateDB { .. }
            | Statement::AlterDB { .. }
            | Statement::CreateTable { .. }
            | Statement::AlterTable { .. } => {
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
                        self.partition_cache
                            .invalidate_table(&db_key, &strip_ident_quotes(&target.name));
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
            Statement::Explain { statement, .. } => {
                let mut refs = Vec::new();
                if let Statement::Query(q) = statement.as_ref() {
                    extract_tables_from_query(q, session_db.as_deref(), &mut refs);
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
            let ts0 = first_be_i64(req.timestamps.as_ref()).unwrap_or(0);
            self.execute_thrift_write(
                "insertTablet",
                false,
                None,
                &session.username,
                &db,
                req.prefix_path.as_str(),
                ts0,
                thrift_bytes,
                || {
                    execute_tree_insert_tablet(
                        req,
                        &server.tree_schema,
                        &server.storage,
                        &server.tree_write_config,
                    )
                },
            )
            .await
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
        TableFactor::Table { name, .. } => {
            if let Some(pair) = split_qualified_name(&name.to_string(), default_db) {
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
