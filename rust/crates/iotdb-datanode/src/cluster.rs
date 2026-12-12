// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/DataNodeInternalRPCServiceImpl.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/cache/partition/PartitionCache.java

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_confignode::{DataNodeSyncHook, PartitionManager, RegionReplicaSet};
use iotdb_consensus::ConsensusGroupId;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;

use crate::rpc::ClientRpcServer;
use crate::session::{ClientSession, SqlDialect};
use crate::tree_executor::execute_tree_statement;
use crate::tree_write::execute_tree_ddl_or_insert_sql;
use crate::tsblock::{TsBlock, TsColumn};

const MAX_INTERNAL_RPC_FRAME: usize = 64 * 1024 * 1024;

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
    pub tsblock_frames: Vec<Vec<u8>>,
}

impl InternalRpcResponse {
    fn ok() -> Self {
        Self {
            code: TSStatusCode::SuccessStatus.code(),
            message: "OK".to_string(),
            columns: Vec::new(),
            data_types: Vec::new(),
            tsblock_frames: Vec::new(),
        }
    }

    fn err(code: i32, message: String) -> Self {
        Self {
            code,
            message,
            columns: Vec::new(),
            data_types: Vec::new(),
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
    /// Distributed query fragment executed on a remote shard DataNode, returning wire `TsBlock`s.
    ExecuteQueryFragment {
        sql: String,
        username: String,
    },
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
        let mut stream = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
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
        let _ = stream.set_nodelay(true);
        let payload = serde_json::to_vec(cmd).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode cmd: {e}"),
            )
        })?;
        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .await?;
        stream.write_all(&payload).await?;
        stream.flush().await?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > MAX_INTERNAL_RPC_FRAME {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("invalid internal RPC response frame size {len}"),
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await?;
        serde_json::from_slice(&buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("decode resp: {e}"),
            )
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

        let mut columns: Vec<String> = Vec::new();
        let mut data_types: Vec<String> = Vec::new();
        let mut col_types: Vec<TSDataType> = Vec::new();
        let mut merged_rows: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();

        for task in tasks {
            let resp = task.await.map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("exchange shard task join error: {e}"),
                )
            })??;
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
                    let ts = blk.times[row_idx];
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
