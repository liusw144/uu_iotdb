// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/IoTConsensus.java
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/IoTConsensusServerImpl.java
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/logdispatcher/LogDispatcher.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::{Mutex, RwLock};
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::traits::StateMachine;
use crate::types::{ConsensusGroupId, ConsensusRequest, ConsensusResponse};

const IOT_META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("iot_meta");
const IOT_LOG_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("iot_log");

/// One replicated WAL/write entry in `IoTConsensus`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IoTLogEntry {
    pub search_index: u64,
    pub payload: Vec<u8>,
}

/// RPC requests exchanged between `IoTConsensus` replicas (`iotconsensus.thrift`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum IoTRpcRequest {
    SyncLogEntries {
        from_node: i32,
        entries: Vec<IoTLogEntry>,
    },
    SendSnapshot {
        from_node: i32,
        snapshot_index: u64,
        files: BTreeMap<String, Vec<u8>>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IoTRpcResponse {
    pub ok: bool,
    pub ack_index: u64,
}

/// Transport abstraction for `IoTConsensus` replication.
pub trait IoTTransport: Send + Sync {
    fn send(&self, from: i32, to: i32, req: IoTRpcRequest) -> Result<IoTRpcResponse>;
}

struct IoTLogStore {
    db: Database,
    next_search_index: u64,
    min_retained_index: u64,
    entries: BTreeMap<u64, Vec<u8>>,
}

impl IoTLogStore {
    fn open(path: &Path) -> Result<Self> {
        if let Some(p) = path.parent() {
            fs::create_dir_all(p)?;
        }
        let db = Database::create(path).map_err(redb_err)?;
        {
            let txn = db.begin_write().map_err(redb_err)?;
            let _ = txn.open_table(IOT_META_TABLE).map_err(redb_err)?;
            let _ = txn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            txn.commit().map_err(redb_err)?;
        }

        let mut entries = BTreeMap::new();
        let next_search_index;
        let min_retained_index;
        {
            let rtxn = db.begin_read().map_err(redb_err)?;
            let mt = rtxn.open_table(IOT_META_TABLE).map_err(redb_err)?;
            next_search_index = mt
                .get("next_search_index")
                .map_err(redb_err)?
                .map(|v| v.value())
                .unwrap_or(1);
            min_retained_index = mt
                .get("min_retained_index")
                .map_err(redb_err)?
                .map(|v| v.value())
                .unwrap_or(1);
            let lt = rtxn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            for item in lt.iter().map_err(redb_err)? {
                let (k, v) = item.map_err(redb_err)?;
                entries.insert(k.value(), v.value().to_vec());
            }
        }

        Ok(Self {
            db,
            next_search_index,
            min_retained_index,
            entries,
        })
    }

    fn append(&mut self, payload: Vec<u8>) -> Result<u64> {
        let idx = self.next_search_index;
        self.next_search_index += 1;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            lt.insert(idx, payload.as_slice()).map_err(redb_err)?;
            let mut mt = txn.open_table(IOT_META_TABLE).map_err(redb_err)?;
            mt.insert("next_search_index", self.next_search_index)
                .map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        self.entries.insert(idx, payload);
        Ok(idx)
    }

    fn purge_through(&mut self, safe_index: u64) -> Result<usize> {
        let keys: Vec<u64> = self.entries.range(..=safe_index).map(|(&k, _)| k).collect();
        if keys.is_empty() {
            return Ok(0);
        }
        let new_min = safe_index + 1;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            for k in &keys {
                lt.remove(*k).map_err(redb_err)?;
            }
            let mut mt = txn.open_table(IOT_META_TABLE).map_err(redb_err)?;
            mt.insert("min_retained_index", new_min).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        for k in &keys {
            self.entries.remove(k);
        }
        self.min_retained_index = new_min;
        Ok(keys.len())
    }
}

struct IoTInner {
    log: IoTLogStore,
    /// Remote peer_id -> highest `search_index` acknowledged by that peer.
    peer_sync_index: BTreeMap<i32, u64>,
    /// Deduplication watermark per remote sender: `from_node -> highest applied search_index`.
    remote_applied_index: HashMap<i32, u64>,
}

/// Multi-replica `IoTConsensus` participant for `DataRegion` (`IoTConsensusServerImpl.java`).
pub struct IoTConsensusNode {
    pub node_id: i32,
    pub group_id: ConsensusGroupId,
    storage_dir: PathBuf,
    state_machine: Arc<dyn StateMachine>,
    transport: Arc<dyn IoTTransport>,
    inner: Mutex<IoTInner>,
}

impl IoTConsensusNode {
    pub fn open(
        node_id: i32,
        group_id: ConsensusGroupId,
        storage_dir: impl AsRef<Path>,
        remote_peers: BTreeSet<i32>,
        state_machine: Arc<dyn StateMachine>,
        transport: Arc<dyn IoTTransport>,
    ) -> Result<Self> {
        let dir = storage_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let log = IoTLogStore::open(&dir.join("iot_wal.redb"))?;
        let mut peer_sync_index = BTreeMap::new();
        for p in remote_peers {
            if p != node_id {
                peer_sync_index.insert(p, 0);
            }
        }
        Ok(Self {
            node_id,
            group_id,
            storage_dir: dir,
            state_machine,
            transport,
            inner: Mutex::new(IoTInner {
                log,
                peer_sync_index,
                remote_applied_index: HashMap::new(),
            }),
        })
    }

    /// Write locally (assigning monotonic `search_index`, persisting to log, applying to local
    /// `StateMachine`), then trigger best-effort replication to remote peers.
    pub fn write(&self, req: ConsensusRequest) -> Result<ConsensusResponse> {
        let resp = {
            let mut st = self.inner.lock();
            let _idx = st.log.append(req.0.clone())?;
            self.state_machine.write(&req)?
        };
        let _ = self.sync_all_peers();
        Ok(resp)
    }

    pub fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        self.state_machine.read(req)
    }

    /// Add a new remote peer and transfer a full snapshot + trailing log entries so it catches up.
    pub fn add_remote_peer(&self, peer_id: i32) -> Result<()> {
        if peer_id == self.node_id {
            return Ok(());
        }
        self.inner.lock().peer_sync_index.insert(peer_id, 0);
        self.sync_snapshot_to_peer(peer_id)?;
        self.sync_peer(peer_id)
    }

    pub fn remove_remote_peer(&self, peer_id: i32) {
        self.inner.lock().peer_sync_index.remove(&peer_id);
    }

    /// Highest `search_index` safely replicated to ALL current remote peers (`SafelyDeletedSearchIndex`).
    pub fn safely_deleted_search_index(&self) -> u64 {
        let st = self.inner.lock();
        if st.peer_sync_index.is_empty() {
            return st.log.next_search_index.saturating_sub(1);
        }
        st.peer_sync_index.values().copied().min().unwrap_or(0)
    }

    /// Purge WAL/log entries `<= safely_deleted_search_index` that all peers have acknowledged.
    pub fn purge_safe_logs(&self) -> Result<usize> {
        let mut st = self.inner.lock();
        let safe = if st.peer_sync_index.is_empty() {
            st.log.next_search_index.saturating_sub(1)
        } else {
            st.peer_sync_index.values().copied().min().unwrap_or(0)
        };
        st.log.purge_through(safe)
    }

    /// Synchronize pending log entries to all remote peers.
    pub fn sync_all_peers(&self) -> Result<()> {
        let peers: Vec<i32> = self.inner.lock().peer_sync_index.keys().copied().collect();
        for p in peers {
            let _ = self.sync_peer(p);
        }
        Ok(())
    }

    /// Synchronize pending log entries to a single remote peer (falling back to snapshot if logs were purged).
    pub fn sync_peer(&self, peer_id: i32) -> Result<()> {
        let (need_snapshot, entries) = {
            let st = self.inner.lock();
            let last_synced = *st.peer_sync_index.get(&peer_id).unwrap_or(&0);
            let start = last_synced + 1;
            if start < st.log.min_retained_index && st.log.next_search_index > 1 {
                (true, Vec::new())
            } else {
                let batch: Vec<IoTLogEntry> = st
                    .log
                    .entries
                    .range(start..)
                    .map(|(&idx, data)| IoTLogEntry {
                        search_index: idx,
                        payload: data.clone(),
                    })
                    .collect();
                (false, batch)
            }
        };

        if need_snapshot {
            return self.sync_snapshot_to_peer(peer_id);
        }
        if entries.is_empty() {
            return Ok(());
        }

        let resp = self.transport.send(
            self.node_id,
            peer_id,
            IoTRpcRequest::SyncLogEntries {
                from_node: self.node_id,
                entries,
            },
        )?;
        if resp.ok {
            let mut st = self.inner.lock();
            if let Some(slot) = st.peer_sync_index.get_mut(&peer_id) {
                *slot = (*slot).max(resp.ack_index);
            }
        }
        Ok(())
    }

    fn sync_snapshot_to_peer(&self, peer_id: i32) -> Result<()> {
        let (snap_index, files) = {
            let st = self.inner.lock();
            let snap_dir = self.storage_dir.join("iot_snapshot");
            if snap_dir.exists() {
                let _ = fs::remove_dir_all(&snap_dir);
            }
            fs::create_dir_all(&snap_dir)?;
            self.state_machine.take_snapshot(&snap_dir)?;
            let mut files = BTreeMap::new();
            for entry in fs::read_dir(&snap_dir)? {
                let entry = entry?;
                if entry.path().is_file() {
                    files.insert(
                        entry.file_name().to_string_lossy().to_string(),
                        fs::read(entry.path())?,
                    );
                }
            }
            (st.log.next_search_index.saturating_sub(1), files)
        };

        let resp = self.transport.send(
            self.node_id,
            peer_id,
            IoTRpcRequest::SendSnapshot {
                from_node: self.node_id,
                snapshot_index: snap_index,
                files,
            },
        )?;
        if resp.ok {
            let mut st = self.inner.lock();
            st.peer_sync_index.insert(peer_id, resp.ack_index);
        }
        Ok(())
    }

    /// Handle an incoming `IoTConsensus` replication RPC.
    pub fn handle_rpc(&self, req: IoTRpcRequest) -> Result<IoTRpcResponse> {
        let mut st = self.inner.lock();
        match req {
            IoTRpcRequest::SyncLogEntries { from_node, entries } => {
                let mut ack = *st.remote_applied_index.get(&from_node).unwrap_or(&0);
                for entry in entries {
                    if entry.search_index <= ack {
                        continue; // Idempotent deduplication
                    }
                    let _ = self.state_machine.write(&ConsensusRequest(entry.payload))?;
                    ack = entry.search_index;
                }
                st.remote_applied_index.insert(from_node, ack);
                Ok(IoTRpcResponse {
                    ok: true,
                    ack_index: ack,
                })
            }
            IoTRpcRequest::SendSnapshot {
                from_node,
                snapshot_index,
                files,
            } => {
                let snap_dir = self.storage_dir.join("iot_recv_snapshot");
                if snap_dir.exists() {
                    let _ = fs::remove_dir_all(&snap_dir);
                }
                fs::create_dir_all(&snap_dir)?;
                for (name, data) in files {
                    fs::write(snap_dir.join(name), data)?;
                }
                self.state_machine.load_snapshot(&snap_dir)?;
                st.remote_applied_index.insert(from_node, snapshot_index);
                Ok(IoTRpcResponse {
                    ok: true,
                    ack_index: snapshot_index,
                })
            }
        }
    }
}

/// In-memory router for `IoTConsensus` with partition fault injection.
#[derive(Default)]
pub struct InMemoryIoTRouter {
    nodes: RwLock<HashMap<i32, Arc<IoTConsensusNode>>>,
    isolated: RwLock<BTreeSet<i32>>,
}

impl InMemoryIoTRouter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(&self, node: Arc<IoTConsensusNode>) {
        self.nodes.write().insert(node.node_id, node);
    }

    pub fn isolate(&self, node_id: i32) {
        self.isolated.write().insert(node_id);
    }

    pub fn heal(&self, node_id: i32) {
        self.isolated.write().remove(&node_id);
    }
}

impl IoTTransport for InMemoryIoTRouter {
    fn send(&self, from: i32, to: i32, req: IoTRpcRequest) -> Result<IoTRpcResponse> {
        let iso = self.isolated.read();
        if iso.contains(&from) || iso.contains(&to) {
            return Err(IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("IoTConsensus partition between {from} and {to}"),
            ));
        }
        drop(iso);
        let target = self.nodes.read().get(&to).cloned().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("IoTConsensus peer {to} unreachable"),
            )
        })?;
        target.handle_rpc(req)
    }
}

const MAX_IOT_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Real TCP length-prefixed JSON server for multi-process `IoTConsensus` WAL & snapshot replication.
pub struct TcpIoTServer;

impl TcpIoTServer {
    pub async fn serve(
        listener: TcpListener,
        node: Arc<IoTConsensusNode>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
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
                    let n = Arc::clone(&node);
                    tokio::spawn(async move {
                        let io_timeout = std::time::Duration::from_secs(10);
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
                        if len == 0 || len > MAX_IOT_FRAME_BYTES {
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
                        if let Ok(req) = serde_json::from_slice::<IoTRpcRequest>(&buf) {
                            if let Ok(resp) = n.handle_rpc(req) {
                                if let Ok(out) = serde_json::to_vec(&resp) {
                                    let _ = stream.write_all(&(out.len() as u32).to_be_bytes()).await;
                                    let _ = stream.write_all(&out).await;
                                    let _ = stream.flush().await;
                                }
                            }
                        }
                    });
                }
            }
        }
        Ok(())
    }
}

/// Real TCP [`IoTTransport`] connecting peer IDs to `SocketAddr` endpoints with bounded timeouts.
pub struct TcpIoTTransport {
    peers: RwLock<HashMap<i32, std::net::SocketAddr>>,
    timeout: std::time::Duration,
}

impl Default for TcpIoTTransport {
    fn default() -> Self {
        Self::new(std::time::Duration::from_secs(2))
    }
}

impl TcpIoTTransport {
    pub fn new(timeout: std::time::Duration) -> Self {
        Self {
            peers: RwLock::new(HashMap::new()),
            timeout,
        }
    }

    pub fn register_peer(&self, node_id: i32, addr: std::net::SocketAddr) {
        self.peers.write().insert(node_id, addr);
    }

    pub fn unregister_peer(&self, node_id: i32) {
        self.peers.write().remove(&node_id);
    }
}

impl IoTTransport for TcpIoTTransport {
    fn send(&self, _from: i32, to: i32, req: IoTRpcRequest) -> Result<IoTRpcResponse> {
        use std::io::{Read, Write};

        let addr = *self.peers.read().get(&to).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("no TCP endpoint registered for IoTConsensus peer {to}"),
            )
        })?;
        let mut stream =
            std::net::TcpStream::connect_timeout(&addr, self.timeout).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("connect IoTConsensus peer {to} ({addr}): {e}"),
                )
            })?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));

        let payload = serde_json::to_vec(&req).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode iot: {e}"),
            )
        })?;
        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("write len to IoTConsensus peer {to}: {e}"),
                )
            })?;
        stream.write_all(&payload).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("write payload to IoTConsensus peer {to}: {e}"),
            )
        })?;
        stream.flush().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("flush to IoTConsensus peer {to}: {e}"),
            )
        })?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("read reply len from IoTConsensus peer {to}: {e}"),
            )
        })?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > MAX_IOT_FRAME_BYTES {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("invalid IoTConsensus reply frame length {len} from peer {to}"),
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("read reply body from IoTConsensus peer {to}: {e}"),
            )
        })?;
        serde_json::from_slice(&buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("decode iot: {e}"),
            )
        })
    }
}

fn redb_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("iot redb error: {e}"),
    )
}
