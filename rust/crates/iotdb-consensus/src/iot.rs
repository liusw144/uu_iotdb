// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/IoTConsensus.java
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/IoTConsensusServerImpl.java
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/iot/logdispatcher/LogDispatcher.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Write as _;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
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
const IOT_PEER_SYNC_TABLE: TableDefinition<i32, u64> = TableDefinition::new("iot_peer_sync");
const IOT_REMOTE_APPLIED_TABLE: TableDefinition<i32, u64> =
    TableDefinition::new("iot_remote_applied");

const IOT_SYNC_BATCH_SIZE: usize = 256;
/// Default bounded WAL retention window per consensus group before slow/offline peers fall back
/// to chunked streaming snapshot catch-up (prevents unbounded disk/WAL accumulation).
pub const DEFAULT_IOT_MAX_WAL_RETAINED: usize = 100_000;
/// Chunk size for streaming large `IoTConsensus` snapshots (2 MiB).
pub const IOT_SNAPSHOT_CHUNK_BYTES: usize = 2 * 1024 * 1024;
const IOT_INLINE_SNAPSHOT_LIMIT: usize = 4 * 1024 * 1024;

static IOT_SNAP_SEQ: AtomicU64 = AtomicU64::new(1);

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
    /// Chunked streaming snapshot transfer removing the 64 MiB single-frame JSON limit.
    SendSnapshotChunk {
        from_node: i32,
        snapshot_id: u64,
        snapshot_index: u64,
        rel_path: String,
        offset: u64,
        data: Vec<u8>,
        done: bool,
    },
}

/// Multi-group routed envelope multiplexing multiple `IoTConsensus` groups over a single TCP port.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IoTGroupRpcRequest {
    pub group_id: ConsensusGroupId,
    pub request: IoTRpcRequest,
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

/// Disk-backed `IoTConsensus` WAL store. Keeps ONLY lightweight entry indices in RAM (zero
/// full-payload heap mirror!) and reads replication batches on demand from `iot_wal.redb`.
struct IoTLogStore {
    db: Database,
    next_search_index: u64,
    min_retained_index: u64,
    retained_indices: BTreeSet<u64>,
}

struct LoadedIoTState {
    store: IoTLogStore,
    peer_sync_index: BTreeMap<i32, u64>,
    remote_applied_index: HashMap<i32, u64>,
}

impl IoTLogStore {
    fn open(path: &Path) -> Result<LoadedIoTState> {
        if let Some(p) = path.parent() {
            fs::create_dir_all(p)?;
        }
        let db = Database::builder()
            .set_cache_size(4 * 1024 * 1024)
            .create(path)
            .map_err(redb_err)?;
        {
            let txn = db.begin_write().map_err(redb_err)?;
            let _ = txn.open_table(IOT_META_TABLE).map_err(redb_err)?;
            let _ = txn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            let _ = txn.open_table(IOT_PEER_SYNC_TABLE).map_err(redb_err)?;
            let _ = txn.open_table(IOT_REMOTE_APPLIED_TABLE).map_err(redb_err)?;
            txn.commit().map_err(redb_err)?;
        }

        let mut retained_indices = BTreeSet::new();
        let mut peer_sync_index = BTreeMap::new();
        let mut remote_applied_index = HashMap::new();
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
                let (k, _v) = item.map_err(redb_err)?;
                retained_indices.insert(k.value());
            }
            let pst = rtxn.open_table(IOT_PEER_SYNC_TABLE).map_err(redb_err)?;
            for item in pst.iter().map_err(redb_err)? {
                let (k, v) = item.map_err(redb_err)?;
                peer_sync_index.insert(k.value(), v.value());
            }
            let rat = rtxn
                .open_table(IOT_REMOTE_APPLIED_TABLE)
                .map_err(redb_err)?;
            for item in rat.iter().map_err(redb_err)? {
                let (k, v) = item.map_err(redb_err)?;
                remote_applied_index.insert(k.value(), v.value());
            }
        }

        Ok(LoadedIoTState {
            store: Self {
                db,
                next_search_index,
                min_retained_index,
                retained_indices,
            },
            peer_sync_index,
            remote_applied_index,
        })
    }

    fn append(&mut self, payload: &[u8]) -> Result<u64> {
        let idx = self.next_search_index;
        self.next_search_index += 1;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            lt.insert(idx, payload).map_err(redb_err)?;
            let mut mt = txn.open_table(IOT_META_TABLE).map_err(redb_err)?;
            mt.insert("next_search_index", self.next_search_index)
                .map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        self.retained_indices.insert(idx);
        Ok(idx)
    }

    /// Removes a single uncommitted WAL entry (used if local state machine rejects a WAL-first write).
    fn remove_entry(&mut self, idx: u64) -> Result<()> {
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
            let _ = lt.remove(idx).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        self.retained_indices.remove(&idx);
        Ok(())
    }

    /// Reads up to `max_entries` WAL entries starting at `start_index` directly from `iot_wal.redb`.
    fn read_batch(&self, start_index: u64, max_entries: usize) -> Result<Vec<IoTLogEntry>> {
        let rtxn = self.db.begin_read().map_err(redb_err)?;
        let lt = rtxn.open_table(IOT_LOG_TABLE).map_err(redb_err)?;
        let mut out = Vec::new();
        for item in lt.range(start_index..).map_err(redb_err)?.take(max_entries) {
            let (k, v) = item.map_err(redb_err)?;
            out.push(IoTLogEntry {
                search_index: k.value(),
                payload: v.value().to_vec(),
            });
        }
        Ok(out)
    }

    fn save_peer_sync(&self, peer_id: i32, ack_index: u64) -> Result<()> {
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut pst = txn.open_table(IOT_PEER_SYNC_TABLE).map_err(redb_err)?;
            pst.insert(peer_id, ack_index).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        Ok(())
    }

    fn save_peer_sync_batch(&self, updates: &[(i32, u64)]) -> Result<()> {
        if updates.is_empty() {
            return Ok(());
        }
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut pst = txn.open_table(IOT_PEER_SYNC_TABLE).map_err(redb_err)?;
            for &(peer_id, ack_index) in updates {
                pst.insert(peer_id, ack_index).map_err(redb_err)?;
            }
        }
        txn.commit().map_err(redb_err)?;
        Ok(())
    }

    fn remove_peer_sync(&self, peer_id: i32) -> Result<()> {
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut pst = txn.open_table(IOT_PEER_SYNC_TABLE).map_err(redb_err)?;
            let _ = pst.remove(peer_id).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        Ok(())
    }

    fn save_remote_applied(&self, from_node: i32, ack_index: u64) -> Result<()> {
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut rat = txn.open_table(IOT_REMOTE_APPLIED_TABLE).map_err(redb_err)?;
            rat.insert(from_node, ack_index).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        Ok(())
    }

    fn purge_through(&mut self, safe_index: u64) -> Result<usize> {
        let keys: Vec<u64> = self
            .retained_indices
            .range(..=safe_index)
            .copied()
            .collect();
        if keys.is_empty() {
            return Ok(0);
        }
        let new_min = self.min_retained_index.max(safe_index + 1);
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
            self.retained_indices.remove(k);
        }
        self.min_retained_index = new_min;
        Ok(keys.len())
    }
}

struct IoTInner {
    log: IoTLogStore,
    /// Remote peer_id -> highest `search_index` acknowledged by that peer (persisted in `iot_wal.redb`).
    peer_sync_index: BTreeMap<i32, u64>,
    /// Deduplication watermark per remote sender: `from_node -> highest applied search_index` (persisted).
    remote_applied_index: HashMap<i32, u64>,
}

/// Multi-replica `IoTConsensus` participant for `DataRegion` (`IoTConsensusServerImpl.java`).
pub struct IoTConsensusNode {
    pub node_id: i32,
    pub group_id: ConsensusGroupId,
    storage_dir: PathBuf,
    state_machine: Arc<dyn StateMachine>,
    transport: Arc<dyn IoTTransport>,
    max_wal_retained_entries: AtomicUsize,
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
        let LoadedIoTState {
            store: log,
            mut peer_sync_index,
            remote_applied_index,
        } = IoTLogStore::open(&dir.join("iot_wal.redb"))?;

        peer_sync_index.remove(&node_id);
        let mut new_peers = Vec::new();
        for p in remote_peers {
            if p != node_id && !peer_sync_index.contains_key(&p) {
                peer_sync_index.insert(p, 0);
                new_peers.push((p, 0));
            }
        }
        if !new_peers.is_empty() {
            log.save_peer_sync_batch(&new_peers)?;
        }

        Ok(Self {
            node_id,
            group_id,
            storage_dir: dir,
            state_machine,
            transport,
            max_wal_retained_entries: AtomicUsize::new(DEFAULT_IOT_MAX_WAL_RETAINED),
            inner: Mutex::new(IoTInner {
                log,
                peer_sync_index,
                remote_applied_index,
            }),
        })
    }

    /// Configures the maximum retained WAL entries before evicting old entries and switching
    /// severely lagging peers to chunked snapshot catch-up.
    pub fn set_max_wal_retained_entries(&self, max_entries: usize) {
        self.max_wal_retained_entries
            .store(max_entries.max(1), Ordering::Relaxed);
    }

    /// Registers any newly discovered remote peers without resetting existing peer watermarks.
    pub fn ensure_remote_peers(&self, peers: &BTreeSet<i32>) -> Result<()> {
        let mut st = self.inner.lock();
        let mut additions = Vec::new();
        for &p in peers {
            if p != self.node_id && !st.peer_sync_index.contains_key(&p) {
                st.peer_sync_index.insert(p, 0);
                additions.push((p, 0));
            }
        }
        if !additions.is_empty() {
            st.log.save_peer_sync_batch(&additions)?;
        }
        Ok(())
    }

    /// WAL-first durable local write: persists `req` into `iot_wal.redb` BEFORE applying to
    /// `state_machine` so a crash mid-write can never commit local state without a WAL record.
    /// If `state_machine.write` deterministically rejects `req`, rolls back the WAL entry.
    pub fn write_local_only(&self, req: ConsensusRequest) -> Result<(u64, ConsensusResponse)> {
        let mut st = self.inner.lock();
        let idx = st.log.append(&req.0)?;
        match self.state_machine.write(&req) {
            Ok(resp) => {
                let cap = self.max_wal_retained_entries.load(Ordering::Relaxed);
                if st.log.retained_indices.len() > cap {
                    let cutoff = st
                        .log
                        .next_search_index
                        .saturating_sub(1)
                        .saturating_sub(cap as u64);
                    if cutoff > 0 {
                        let _ = st.log.purge_through(cutoff);
                    }
                }
                Ok((idx, resp))
            }
            Err(e) => {
                let _ = st.log.remove_entry(idx);
                Err(e)
            }
        }
    }

    /// Write locally (WAL-first + `StateMachine`), then synchronously replicate and wait for a
    /// majority quorum (`1 + acked_peers >= total_replicas / 2 + 1`) to achieve RPO=0 durability.
    pub fn write_quorum(&self, req: ConsensusRequest) -> Result<ConsensusResponse> {
        let (idx, resp) = self.write_local_only(req)?;
        let peers: Vec<i32> = self.inner.lock().peer_sync_index.keys().copied().collect();
        let total = 1 + peers.len();
        let quorum = total / 2 + 1;
        if quorum <= 1 {
            return Ok(resp);
        }

        std::thread::scope(|scope| {
            let handles: Vec<_> = peers
                .iter()
                .map(|&p| scope.spawn(move || self.sync_peer(p)))
                .collect();
            for h in handles {
                let _ = h.join();
            }
        });

        let acked_peers = {
            let st = self.inner.lock();
            peers
                .iter()
                .filter(|p| st.peer_sync_index.get(p).copied().unwrap_or(0) >= idx)
                .count()
        };
        if 1 + acked_peers >= quorum {
            Ok(resp)
        } else {
            Err(IoTDBError::status(
                TSStatusCode::WriteProcessError,
                format!(
                    "IoTConsensus quorum write failed for group {}: achieved {}/{} acks (need {quorum}) at search_index {idx}",
                    self.group_id,
                    1 + acked_peers,
                    total
                ),
            ))
        }
    }

    /// Write locally (WAL-first + local `StateMachine`), then trigger best-effort async-style
    /// replication to remote peers.
    pub fn write(&self, req: ConsensusRequest) -> Result<ConsensusResponse> {
        let (_, resp) = self.write_local_only(req)?;
        let _ = self.sync_all_peers();
        Ok(resp)
    }

    pub fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        self.state_machine.read(req)
    }

    /// Next monotonic `search_index` to be assigned on the next local write.
    pub fn next_search_index(&self) -> u64 {
        self.inner.lock().log.next_search_index
    }

    /// Highest `search_index` currently assigned in the local WAL (`0` if empty).
    pub fn last_search_index(&self) -> u64 {
        self.inner.lock().log.next_search_index.saturating_sub(1)
    }

    /// Registers `peer_id` at an explicit starting `search_index` watermark (e.g., captured right
    /// before taking a TsFile snapshot for online Region migration) so subsequent `sync_peer`
    /// streams only the delta entries written concurrently with or after the snapshot.
    pub fn register_peer_at_index(&self, peer_id: i32, start_index: u64) -> Result<()> {
        if peer_id == self.node_id {
            return Ok(());
        }
        let mut st = self.inner.lock();
        st.peer_sync_index.insert(peer_id, start_index);
        st.log.save_peer_sync(peer_id, start_index)?;
        Ok(())
    }

    /// Snapshot of currently tracked `peer_id -> acknowledged search_index`.
    pub fn peer_sync_snapshot(&self) -> BTreeMap<i32, u64> {
        self.inner.lock().peer_sync_index.clone()
    }

    /// Number of log entries currently retained in `iot_wal.redb`.
    pub fn retained_log_count(&self) -> usize {
        self.inner.lock().log.retained_indices.len()
    }

    /// Add a new remote peer and transfer a full snapshot + trailing log entries so it catches up.
    pub fn add_remote_peer(&self, peer_id: i32) -> Result<()> {
        if peer_id == self.node_id {
            return Ok(());
        }
        {
            let mut st = self.inner.lock();
            st.peer_sync_index.insert(peer_id, 0);
            st.log.save_peer_sync(peer_id, 0)?;
        }
        self.sync_snapshot_to_peer(peer_id)?;
        self.sync_peer(peer_id)
    }

    pub fn remove_remote_peer(&self, peer_id: i32) {
        let mut st = self.inner.lock();
        st.peer_sync_index.remove(&peer_id);
        let _ = st.log.remove_peer_sync(peer_id);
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

    /// Synchronize pending log entries to a single remote peer in bounded batches
    /// (falling back to snapshot if logs were purged).
    pub fn sync_peer(&self, peer_id: i32) -> Result<()> {
        loop {
            let (need_snapshot, entries, last_synced) = {
                let st = self.inner.lock();
                let last_synced = *st.peer_sync_index.get(&peer_id).unwrap_or(&0);
                let start = last_synced + 1;
                if start < st.log.min_retained_index && st.log.next_search_index > 1 {
                    (true, Vec::new(), last_synced)
                } else {
                    let batch = st.log.read_batch(start, IOT_SYNC_BATCH_SIZE)?;
                    (false, batch, last_synced)
                }
            };

            if need_snapshot {
                self.sync_snapshot_to_peer(peer_id)?;
                continue;
            }
            if entries.is_empty() {
                return Ok(());
            }

            let batch_len = entries.len();
            let resp = self.transport.send(
                self.node_id,
                peer_id,
                IoTRpcRequest::SyncLogEntries {
                    from_node: self.node_id,
                    entries,
                },
            )?;
            if !resp.ok {
                return Ok(());
            }
            let updated_ack = {
                let mut st = self.inner.lock();
                if let Some(slot) = st.peer_sync_index.get_mut(&peer_id) {
                    let next = (*slot).max(resp.ack_index);
                    if next > *slot {
                        *slot = next;
                        st.log.save_peer_sync(peer_id, next)?;
                    }
                    next
                } else {
                    resp.ack_index
                }
            };
            if updated_ack <= last_synced || batch_len < IOT_SYNC_BATCH_SIZE {
                return Ok(());
            }
        }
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
            collect_dir_files_recursive(&snap_dir, &snap_dir, &mut files)?;
            (st.log.next_search_index.saturating_sub(1), files)
        };

        let total_bytes: usize = files.values().map(Vec::len).sum();
        let final_ack = if total_bytes <= IOT_INLINE_SNAPSHOT_LIMIT {
            let resp = self.transport.send(
                self.node_id,
                peer_id,
                IoTRpcRequest::SendSnapshot {
                    from_node: self.node_id,
                    snapshot_index: snap_index,
                    files,
                },
            )?;
            if !resp.ok {
                return Ok(());
            }
            resp.ack_index
        } else {
            let snapshot_id = IOT_SNAP_SEQ.fetch_add(1, Ordering::Relaxed);
            let file_vec: Vec<(String, Vec<u8>)> = files.into_iter().collect();
            let mut last_ack = snap_index;
            if file_vec.is_empty() {
                let resp = self.transport.send(
                    self.node_id,
                    peer_id,
                    IoTRpcRequest::SendSnapshotChunk {
                        from_node: self.node_id,
                        snapshot_id,
                        snapshot_index: snap_index,
                        rel_path: String::new(),
                        offset: 0,
                        data: Vec::new(),
                        done: true,
                    },
                )?;
                if !resp.ok {
                    return Ok(());
                }
                last_ack = resp.ack_index;
            } else {
                let nfiles = file_vec.len();
                for (fi, (rel_path, bytes)) in file_vec.into_iter().enumerate() {
                    let is_last_file = fi + 1 == nfiles;
                    if bytes.is_empty() {
                        let resp = self.transport.send(
                            self.node_id,
                            peer_id,
                            IoTRpcRequest::SendSnapshotChunk {
                                from_node: self.node_id,
                                snapshot_id,
                                snapshot_index: snap_index,
                                rel_path,
                                offset: 0,
                                data: Vec::new(),
                                done: is_last_file,
                            },
                        )?;
                        if !resp.ok {
                            return Ok(());
                        }
                        last_ack = resp.ack_index;
                        continue;
                    }
                    let mut off = 0usize;
                    while off < bytes.len() {
                        let end = (off + IOT_SNAPSHOT_CHUNK_BYTES).min(bytes.len());
                        let is_final = is_last_file && end == bytes.len();
                        let resp = self.transport.send(
                            self.node_id,
                            peer_id,
                            IoTRpcRequest::SendSnapshotChunk {
                                from_node: self.node_id,
                                snapshot_id,
                                snapshot_index: snap_index,
                                rel_path: rel_path.clone(),
                                offset: off as u64,
                                data: bytes[off..end].to_vec(),
                                done: is_final,
                            },
                        )?;
                        if !resp.ok {
                            return Ok(());
                        }
                        last_ack = resp.ack_index;
                        off = end;
                    }
                }
            }
            last_ack
        };

        let mut st = self.inner.lock();
        let next = st
            .peer_sync_index
            .get(&peer_id)
            .copied()
            .unwrap_or(0)
            .max(final_ack);
        st.peer_sync_index.insert(peer_id, next);
        st.log.save_peer_sync(peer_id, next)?;
        Ok(())
    }

    /// Handle an incoming `IoTConsensus` replication RPC.
    pub fn handle_rpc(&self, req: IoTRpcRequest) -> Result<IoTRpcResponse> {
        let mut st = self.inner.lock();
        match req {
            IoTRpcRequest::SyncLogEntries { from_node, entries } => {
                let initial_ack = *st.remote_applied_index.get(&from_node).unwrap_or(&0);
                let mut ack = initial_ack;
                for entry in entries {
                    if entry.search_index <= ack {
                        continue; // Idempotent deduplication across restarts
                    }
                    if let Err(e) = self.state_machine.write(&ConsensusRequest(entry.payload)) {
                        if ack > initial_ack {
                            st.remote_applied_index.insert(from_node, ack);
                            let _ = st.log.save_remote_applied(from_node, ack);
                        }
                        return Err(e);
                    }
                    ack = entry.search_index;
                }
                if ack > initial_ack {
                    st.remote_applied_index.insert(from_node, ack);
                    st.log.save_remote_applied(from_node, ack)?;
                }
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
                let staging_dir = self
                    .storage_dir
                    .join(format!("iot_recv_snapshot.staging.{}", std::process::id()));
                if staging_dir.exists() {
                    let _ = fs::remove_dir_all(&staging_dir);
                }
                fs::create_dir_all(&staging_dir)?;
                for (rel_name, data) in files {
                    let safe_rel = sanitize_relative_path(&rel_name)?;
                    let dst = staging_dir.join(safe_rel);
                    if let Some(parent) = dst.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    fs::write(dst, data)?;
                }
                self.install_staged_iot_snapshot_locked(
                    &mut st,
                    &staging_dir,
                    from_node,
                    snapshot_index,
                )?;
                Ok(IoTRpcResponse {
                    ok: true,
                    ack_index: snapshot_index,
                })
            }
            IoTRpcRequest::SendSnapshotChunk {
                from_node,
                snapshot_id,
                snapshot_index,
                rel_path,
                offset,
                data,
                done,
            } => {
                let staging_dir = self
                    .storage_dir
                    .join(format!("iot_recv_snapshot.chunk.{snapshot_id}"));
                fs::create_dir_all(&staging_dir)?;
                if !rel_path.is_empty() {
                    let safe_rel = sanitize_relative_path(&rel_path)?;
                    let dst = staging_dir.join(safe_rel);
                    if let Some(parent) = dst.parent() {
                        fs::create_dir_all(parent)?;
                    }
                    let mut f = if offset == 0 {
                        fs::File::create(&dst)?
                    } else {
                        fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&dst)?
                    };
                    f.write_all(&data)?;
                    f.sync_data()?;
                }
                if done {
                    self.install_staged_iot_snapshot_locked(
                        &mut st,
                        &staging_dir,
                        from_node,
                        snapshot_index,
                    )?;
                }
                Ok(IoTRpcResponse {
                    ok: true,
                    ack_index: snapshot_index,
                })
            }
        }
    }

    fn install_staged_iot_snapshot_locked(
        &self,
        st: &mut IoTInner,
        staging_dir: &Path,
        from_node: i32,
        snapshot_index: u64,
    ) -> Result<()> {
        let snap_dir = self.storage_dir.join("iot_recv_snapshot");
        let backup_dir = self
            .storage_dir
            .join(format!("iot_recv_snapshot.old.{}", std::process::id()));
        if backup_dir.exists() {
            let _ = fs::remove_dir_all(&backup_dir);
        }
        if snap_dir.exists() {
            fs::rename(&snap_dir, &backup_dir)?;
        }
        if let Err(e) = fs::rename(staging_dir, &snap_dir) {
            if backup_dir.exists() {
                let _ = fs::rename(&backup_dir, &snap_dir);
            }
            return Err(e.into());
        }
        if let Err(e) = self.state_machine.load_snapshot(&snap_dir) {
            let _ = fs::remove_dir_all(&snap_dir);
            if backup_dir.exists() {
                let _ = fs::rename(&backup_dir, &snap_dir);
            }
            return Err(e);
        }
        if backup_dir.exists() {
            let _ = fs::remove_dir_all(&backup_dir);
        }
        st.remote_applied_index.insert(from_node, snapshot_index);
        st.log.save_remote_applied(from_node, snapshot_index)?;
        Ok(())
    }
}

fn collect_dir_files_recursive(
    root: &Path,
    current: &Path,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> Result<()> {
    if !current.exists() {
        return Ok(());
    }
    for entry in fs::read_dir(current)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_dir_files_recursive(root, &path, out)?;
        } else if path.is_file() {
            let rel = path
                .strip_prefix(root)
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        format!("snapshot relative path error: {e}"),
                    )
                })?
                .to_string_lossy()
                .replace('\\', "/");
            out.insert(rel, fs::read(&path)?);
        }
    }
    Ok(())
}

fn sanitize_relative_path(rel: &str) -> Result<PathBuf> {
    let mut clean = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            _ => {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("unsafe snapshot relative path '{rel}'"),
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "empty snapshot file path",
        ));
    }
    Ok(clean)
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

/// Real TCP length-prefixed JSON server for single-group `IoTConsensus` WAL & snapshot replication.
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
                            let res = tokio::task::spawn_blocking(move || n.handle_rpc(req)).await;
                            if let Ok(Ok(resp)) = res {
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

/// Optional lazy group opener invoked by [`MultiGroupTcpIoTServer`] when a remote peer replicates
/// to a `ConsensusGroupId` not yet opened locally on the receiving DataNode.
pub type IoTGroupResolver =
    Arc<dyn Fn(ConsensusGroupId) -> Result<Arc<IoTConsensusNode>> + Send + Sync>;

/// Multi-group TCP server multiplexing all `DataRegion` / `SchemaRegion` `IoTConsensus` groups
/// hosted by a single DataNode over one `--data-consensus-port` listener.
#[derive(Default)]
pub struct MultiGroupTcpIoTServer {
    groups: RwLock<HashMap<ConsensusGroupId, Arc<IoTConsensusNode>>>,
    resolver: RwLock<Option<IoTGroupResolver>>,
}

impl MultiGroupTcpIoTServer {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn set_resolver(&self, resolver: IoTGroupResolver) {
        *self.resolver.write() = Some(resolver);
    }

    pub fn register_group(&self, node: Arc<IoTConsensusNode>) {
        self.groups.write().insert(node.group_id, node);
    }

    pub fn unregister_group(&self, group_id: ConsensusGroupId) {
        self.groups.write().remove(&group_id);
    }

    pub fn get_group(&self, group_id: ConsensusGroupId) -> Option<Arc<IoTConsensusNode>> {
        self.groups.read().get(&group_id).cloned()
    }

    pub fn all_groups(&self) -> Vec<Arc<IoTConsensusNode>> {
        self.groups.read().values().cloned().collect()
    }

    fn resolve_group(&self, group_id: ConsensusGroupId) -> Option<Arc<IoTConsensusNode>> {
        if let Some(existing) = self.groups.read().get(&group_id).cloned() {
            return Some(existing);
        }
        let resolver = self.resolver.read().clone()?;
        match resolver(group_id) {
            Ok(node) => {
                self.groups.write().insert(group_id, Arc::clone(&node));
                Some(node)
            }
            Err(_) => None,
        }
    }

    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        self.serve_with_security(
            listener,
            Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            ),
            shutdown,
        )
        .await
    }

    /// Serves multi-group IoTConsensus RPCs over TCP or TLS/mTLS with optional shared cluster token
    /// and bounded concurrent connections.
    pub async fn serve_with_security(
        self: Arc<Self>,
        listener: TcpListener,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        use iotdb_common::security::cluster_transport::{
            accept_cluster_stream, read_authed_frame_len_async,
        };
        let conn_sem = Arc::new(tokio::sync::Semaphore::new(
            security.effective_max_connections(),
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
                    let sec = Arc::clone(&security);
                    tokio::spawn(async move {
                        let _permit = permit;
                        let io_timeout = std::time::Duration::from_secs(15);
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
                        if let Ok(env) = serde_json::from_slice::<IoTGroupRpcRequest>(&buf) {
                            let resp = tokio::task::spawn_blocking(move || {
                                let node = this.resolve_group(env.group_id)?;
                                node.handle_rpc(env.request).ok()
                            })
                            .await
                            .ok()
                            .flatten();
                            if let Some(resp) = resp {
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

/// Real TCP [`IoTTransport`] connecting peer IDs to `SocketAddr` or dynamic DNS `host:port`
/// endpoints with bounded timeouts.
pub struct TcpIoTTransport {
    peers: RwLock<HashMap<i32, SocketAddr>>,
    endpoints: RwLock<HashMap<i32, String>>,
    timeout: std::time::Duration,
    security: RwLock<Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>>,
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
            endpoints: RwLock::new(HashMap::new()),
            timeout,
            security: RwLock::new(Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            )),
        }
    }

    pub fn with_security(
        self,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
    ) -> Self {
        *self.security.write() = security;
        self
    }

    pub fn set_security(
        &self,
        security: Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>,
    ) {
        *self.security.write() = security;
    }

    pub fn register_peer(&self, node_id: i32, addr: SocketAddr) {
        self.peers.write().insert(node_id, addr);
    }

    /// Registers a `host:port` endpoint string resolved dynamically via DNS (matching
    /// `TcpRaftTransport::register_peer_endpoint` for Docker hostnames and dynamic port restarts).
    pub fn register_peer_endpoint(&self, node_id: i32, endpoint: impl Into<String>) {
        let ep = endpoint.into();
        // Clear any stale cached SocketAddr so `connect_peer` probes all fresh DNS addresses.
        self.peers.write().remove(&node_id);
        self.endpoints.write().insert(node_id, ep);
    }

    pub fn unregister_peer(&self, node_id: i32) {
        self.peers.write().remove(&node_id);
        self.endpoints.write().remove(&node_id);
    }

    fn connect_peer(&self, to: i32) -> Result<std::net::TcpStream> {
        let cached = self.peers.read().get(&to).copied();
        if let Some(addr) = cached {
            if let Ok(s) = std::net::TcpStream::connect_timeout(&addr, self.timeout) {
                return Ok(s);
            }
        }
        if let Some(ep) = self.endpoints.read().get(&to).cloned() {
            if let Ok(addrs) = ep.to_socket_addrs() {
                let mut last_err: Option<(SocketAddr, std::io::Error)> = None;
                for fresh in addrs {
                    match std::net::TcpStream::connect_timeout(&fresh, self.timeout) {
                        Ok(s) => {
                            self.peers.write().insert(to, fresh);
                            return Ok(s);
                        }
                        Err(e) => last_err = Some((fresh, e)),
                    }
                }
                if let Some((fresh, e)) = last_err {
                    return Err(IoTDBError::status(
                        TSStatusCode::InternalRequestTimeOut,
                        format!("connect IoTConsensus peer {to} ({fresh}): {e}"),
                    ));
                }
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::InternalRequestTimeOut,
            format!("no reachable TCP endpoint for IoTConsensus peer {to}"),
        ))
    }

    fn send_encoded_frame(&self, to: i32, payload: &[u8]) -> Result<IoTRpcResponse> {
        use iotdb_common::security::cluster_transport::wrap_sync_cluster_client;
        use std::io::{Read, Write};

        let raw_stream = self.connect_peer(to)?;
        let _ = raw_stream.set_nodelay(true);
        let _ = raw_stream.set_read_timeout(Some(self.timeout));
        let _ = raw_stream.set_write_timeout(Some(self.timeout));
        let ep_label = self
            .endpoints
            .read()
            .get(&to)
            .cloned()
            .or_else(|| raw_stream.peer_addr().ok().map(|a| a.to_string()))
            .unwrap_or_else(|| "localhost".to_string());
        let sec = self.security.read().clone();
        let mut stream = wrap_sync_cluster_client(raw_stream, &ep_label, &sec)?;

        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("write len to IoTConsensus peer {to}: {e}"),
                )
            })?;
        stream.write_all(payload).map_err(|e| {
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

    /// Creates a [`GroupScopedIoTTransport`] wrapping outgoing requests with `group_id` for
    /// multiplexing over [`MultiGroupTcpIoTServer`].
    pub fn scoped(self: &Arc<Self>, group_id: ConsensusGroupId) -> Arc<GroupScopedIoTTransport> {
        Arc::new(GroupScopedIoTTransport {
            group_id,
            inner: Arc::clone(self),
        })
    }
}

impl IoTTransport for TcpIoTTransport {
    fn send(&self, _from: i32, to: i32, req: IoTRpcRequest) -> Result<IoTRpcResponse> {
        let payload = serde_json::to_vec(&req).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode iot: {e}"),
            )
        })?;
        self.send_encoded_frame(to, &payload)
    }
}

/// Group-scoped [`IoTTransport`] that tags each outgoing [`IoTRpcRequest`] with its
/// [`ConsensusGroupId`] inside an [`IoTGroupRpcRequest`] envelope.
pub struct GroupScopedIoTTransport {
    group_id: ConsensusGroupId,
    inner: Arc<TcpIoTTransport>,
}

impl IoTTransport for GroupScopedIoTTransport {
    fn send(&self, _from: i32, to: i32, req: IoTRpcRequest) -> Result<IoTRpcResponse> {
        let env = IoTGroupRpcRequest {
            group_id: self.group_id,
            request: req,
        };
        let payload = serde_json::to_vec(&env).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("encode multi-group iot: {e}"),
            )
        })?;
        self.inner.send_encoded_frame(to, &payload)
    }
}

fn redb_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("iot redb error: {e}"),
    )
}
