// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/DataNodeInternalRPCServiceImpl.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/cache/partition/PartitionCache.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode, TimePartitionCalculator, IOTDB_VERSION};
use iotdb_confignode::{
    ClusterOverview, ConfigControlClient, ConfigControlRequest, ConfigControlResponse,
    DataNodeLocation, DataNodeSyncHook, NodeStatus, PartitionManager, RegionReplicaSet,
    SeriesPartitionExecutor,
};
use iotdb_consensus::{ConsensusGroupId, ConsensusGroupType};
use iotdb_schema::SchemaRegion;
use iotdb_sql::{parse_tree_sql, TreeLiteral, TreeStatement};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::rpc::ClientRpcServer;
use crate::session::{ClientSession, SqlDialect};
use crate::storage_engine::StorageEngine;
use crate::tree_executor::execute_tree_statement;
use crate::tree_write::{execute_tree_ddl_or_insert_sql, write_tree_row, TreeWriteConfig};
use crate::tsblock::{TsBlock, TsColumn};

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
    /// Distributed query fragment executed on a remote shard DataNode, returning wire `TsBlock`s.
    ExecuteQueryFragment {
        sql: String,
        username: String,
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
}

impl DataNodeInternalRpcServer {
    pub fn new(server: Arc<ClientRpcServer>, partition_cache: Arc<ClusterPartitionCache>) -> Self {
        Self {
            server,
            partition_cache,
        }
    }

    pub fn handle_command(&self, cmd: InternalRpcCommand) -> InternalRpcResponse {
        match cmd {
            InternalRpcCommand::ForwardSqlWrite { sql, .. } => {
                match execute_tree_ddl_or_insert_sql(
                    &sql,
                    &self.server.tree_schema,
                    &self.server.storage,
                    &self.server.tree_write_config,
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
                    &self.server.tree_schema,
                    &self.server.storage,
                    &self.server.tree_write_config,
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
                    &self.server.auth,
                    &self.server.tree_schema,
                    &self.server.storage,
                    &self.server.tree_write_config,
                    &self.server.tree_last_cache,
                );
                let frames = resp
                    .query_result
                    .unwrap_or_default()
                    .into_iter()
                    .map(|b| b.to_vec())
                    .collect();
                let columns = resp
                    .columns
                    .unwrap_or_default()
                    .into_iter()
                    .map(|c| c.to_string())
                    .collect();
                let data_types = resp
                    .data_type_list
                    .unwrap_or_default()
                    .into_iter()
                    .map(|d| d.to_string())
                    .collect();
                InternalRpcResponse {
                    code: resp.status.code,
                    message: resp
                        .status
                        .message
                        .map(|m| m.to_string())
                        .unwrap_or_else(|| "OK".to_string()),
                    columns,
                    data_types,
                    ignore_time_stamp: resp.ignore_time_stamp.unwrap_or(false),
                    tsblock_frames: frames,
                }
            }
            InternalRpcCommand::InvalidateTableCache { database, table } => {
                self.partition_cache.invalidate_table(&database, &table);
                InternalRpcResponse::ok()
            }
            InternalRpcCommand::InvalidateDatabaseCache { database } => {
                self.partition_cache.invalidate_database(&database);
                InternalRpcResponse::ok()
            }
            InternalRpcCommand::CreateRegion { .. } | InternalRpcCommand::DropRegion { .. } => {
                InternalRpcResponse::ok()
            }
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
                            Ok(cmd) => this.handle_command(cmd),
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
    pub data_replication_factor: usize,
    pub data_dir: PathBuf,
    pub partition_cache: Arc<ClusterPartitionCache>,
    overview: RwLock<Option<ClusterOverview>>,
    pending_hints: RwLock<HashMap<i32, Vec<InternalRpcCommand>>>,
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
            data_replication_factor: data_replication_factor.max(1),
            data_dir,
            partition_cache,
            overview: RwLock::new(None),
            pending_hints: RwLock::new(HashMap::new()),
            series_exec: SeriesPartitionExecutor::default(),
            time_calc: TimePartitionCalculator::new(0, 604_800_000),
        }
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
            data_consensus_port: self.internal_port,
            schema_consensus_port: self.internal_port,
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
}

/// Spawns the background DataNode registration + ConfigNode heartbeat + hint-replay task.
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
    })
}
