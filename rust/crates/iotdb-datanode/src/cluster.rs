// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/DataNodeInternalRPCServiceImpl.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/cache/partition/PartitionCache.java

use std::collections::HashMap;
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

use crate::rpc::ClientRpcServer;
use crate::tree_write::execute_tree_ddl_or_insert_sql;

const MAX_INTERNAL_RPC_FRAME: usize = 64 * 1024 * 1024;

/// Response returned by [`DataNodeInternalRpcServer`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalRpcResponse {
    pub code: i32,
    pub message: String,
}

/// Internal RPC commands sent between ConfigNode and DataNodes (`datanode.thrift`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum InternalRpcCommand {
    CreateRegion { region: RegionReplicaSet },
    DropRegion { region_id: ConsensusGroupId },
    InvalidateTableCache { database: String, table: String },
    InvalidateDatabaseCache { database: String },
    ForwardSqlWrite { database: String, sql: String },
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
                    Ok(()) => InternalRpcResponse {
                        code: TSStatusCode::SuccessStatus.code(),
                        message: "OK".to_string(),
                    },
                    Err(e) => InternalRpcResponse {
                        code: e.status_code().code(),
                        message: e.to_string(),
                    },
                }
            }
            InternalRpcCommand::InvalidateTableCache { database, table } => {
                self.partition_cache.invalidate_table(&database, &table);
                InternalRpcResponse {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "OK".to_string(),
                }
            }
            InternalRpcCommand::InvalidateDatabaseCache { database } => {
                self.partition_cache.invalidate_database(&database);
                InternalRpcResponse {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "OK".to_string(),
                }
            }
            InternalRpcCommand::CreateRegion { .. } | InternalRpcCommand::DropRegion { .. } => {
                InternalRpcResponse {
                    code: TSStatusCode::SuccessStatus.code(),
                    message: "OK".to_string(),
                }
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
                            Err(e) => InternalRpcResponse {
                                code: TSStatusCode::IllegalParameter.code(),
                                message: format!("decode InternalRpcCommand: {e}"),
                            },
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
