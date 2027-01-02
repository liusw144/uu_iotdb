// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/ratis/RatisConsensus.java
//   (Raft state-machine semantics, leader election, log replication, InstallSnapshot, membership change)

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io::Write as _;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::{Mutex, RwLock};
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::traits::StateMachine;
use crate::types::{ConsensusGroupId, ConsensusRequest, ConsensusResponse};

const RAFT_META_TABLE: TableDefinition<&str, &str> = TableDefinition::new("raft_meta");
const RAFT_LOG_TABLE: TableDefinition<u64, &str> = TableDefinition::new("raft_log");

/// Chunk size for streaming large Raft snapshots (avoids 64 MiB single-frame JSON cap).
pub const RAFT_SNAPSHOT_CHUNK_BYTES: usize = 2 * 1024 * 1024;
/// Snapshots exceeding this threshold automatically switch to chunked streaming transfer.
const RAFT_INLINE_SNAPSHOT_LIMIT: usize = 4 * 1024 * 1024;

static RAFT_SNAP_SEQ: AtomicU64 = AtomicU64::new(1);

/// Raft node role.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    Follower,
    Candidate,
    Leader,
}

/// Payload stored in a Raft log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftLogPayload {
    Command(Vec<u8>),
    AddPeer(i32),
    RemovePeer(i32),
}

/// One replicated Raft log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftLogEntry {
    pub index: u64,
    pub term: u64,
    pub payload: RaftLogPayload,
}

/// Persistent Raft metadata stored in `redb`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct RaftPersistentMeta {
    current_term: u64,
    voted_for: Option<i32>,
    snapshot_index: u64,
    snapshot_term: u64,
    #[serde(default)]
    commit_index: u64,
    members: BTreeSet<i32>,
}

/// Raft RPC wire messages (used by both in-memory router and TCP transport).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftRpcRequest {
    RequestVote {
        term: u64,
        candidate_id: i32,
        last_log_index: u64,
        last_log_term: u64,
        /// When `true`, performs Raft Pre-Vote without advancing `current_term` or mutating `voted_for`.
        #[serde(default)]
        pre_vote: bool,
        /// Optional minimum leader-contact silence (ms) required before granting a Pre-Vote.
        #[serde(default)]
        leader_lease_ms: u64,
    },
    AppendEntries {
        term: u64,
        leader_id: i32,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<RaftLogEntry>,
        leader_commit: u64,
    },
    InstallSnapshot {
        term: u64,
        leader_id: i32,
        last_included_index: u64,
        last_included_term: u64,
        members: BTreeSet<i32>,
        /// Relative filename -> bytes inside snapshot directory.
        files: BTreeMap<String, Vec<u8>>,
    },
    /// Chunked streaming snapshot RPC removing the 64 MiB single-JSON-frame ceiling.
    InstallSnapshotChunk {
        term: u64,
        leader_id: i32,
        snapshot_id: u64,
        last_included_index: u64,
        last_included_term: u64,
        members: BTreeSet<i32>,
        rel_path: String,
        offset: u64,
        data: Vec<u8>,
        done: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum RaftRpcResponse {
    VoteReply {
        term: u64,
        vote_granted: bool,
    },
    AppendReply {
        term: u64,
        success: bool,
        match_index: u64,
        /// Fast-backtracking hint: conflicting entry term at `prev_log_index` (if present).
        #[serde(default)]
        conflict_term: Option<u64>,
        /// Fast-backtracking hint: first index of `conflict_term` (or `last_log_index + 1`).
        #[serde(default)]
        conflict_index: Option<u64>,
    },
    SnapshotReply {
        term: u64,
        success: bool,
    },
}

/// Transport abstraction for Raft RPCs.
pub trait RaftTransport: Send + Sync {
    fn send(&self, from: i32, to: i32, req: RaftRpcRequest) -> Result<RaftRpcResponse>;
}

/// `redb`-backed persistent Raft log and vote store.
struct RaftLogStore {
    db: Database,
    meta: RaftPersistentMeta,
    entries: BTreeMap<u64, RaftLogEntry>,
}

impl RaftLogStore {
    fn open(path: &Path, initial_members: BTreeSet<i32>) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let db = Database::builder()
            .set_cache_size(8 * 1024 * 1024)
            .create(path)
            .map_err(redb_err)?;
        {
            let txn = db.begin_write().map_err(redb_err)?;
            let _ = txn.open_table(RAFT_META_TABLE).map_err(redb_err)?;
            let _ = txn.open_table(RAFT_LOG_TABLE).map_err(redb_err)?;
            txn.commit().map_err(redb_err)?;
        }

        let mut meta = RaftPersistentMeta {
            members: initial_members,
            ..Default::default()
        };
        let mut entries = BTreeMap::new();
        {
            let rtxn = db.begin_read().map_err(redb_err)?;
            let mt = rtxn.open_table(RAFT_META_TABLE).map_err(redb_err)?;
            if let Some(raw) = mt.get("meta").map_err(redb_err)? {
                meta = serde_json::from_str(raw.value()).map_err(json_err)?;
            }
            let lt = rtxn.open_table(RAFT_LOG_TABLE).map_err(redb_err)?;
            for item in lt.iter().map_err(redb_err)? {
                let (k, v) = item.map_err(redb_err)?;
                let entry: RaftLogEntry = serde_json::from_str(v.value()).map_err(json_err)?;
                entries.insert(k.value(), entry);
            }
        }
        Ok(Self { db, meta, entries })
    }

    fn save_meta(&self) -> Result<()> {
        let json = serde_json::to_string(&self.meta).map_err(json_err)?;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut mt = txn.open_table(RAFT_META_TABLE).map_err(redb_err)?;
            mt.insert("meta", json.as_str()).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        Ok(())
    }

    fn append_entries(&mut self, new_entries: &[RaftLogEntry]) -> Result<()> {
        if new_entries.is_empty() {
            return Ok(());
        }
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(RAFT_LOG_TABLE).map_err(redb_err)?;
            for e in new_entries {
                let json = serde_json::to_string(e).map_err(json_err)?;
                lt.insert(e.index, json.as_str()).map_err(redb_err)?;
            }
        }
        txn.commit().map_err(redb_err)?;
        for e in new_entries {
            self.entries.insert(e.index, e.clone());
        }
        Ok(())
    }

    fn truncate_from(&mut self, from_index: u64) -> Result<()> {
        let keys: Vec<u64> = self.entries.range(from_index..).map(|(&k, _)| k).collect();
        if keys.is_empty() {
            return Ok(());
        }
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(RAFT_LOG_TABLE).map_err(redb_err)?;
            for k in &keys {
                lt.remove(*k).map_err(redb_err)?;
            }
        }
        txn.commit().map_err(redb_err)?;
        for k in keys {
            self.entries.remove(&k);
        }
        Ok(())
    }

    fn compact_through(&mut self, snap_index: u64, snap_term: u64) -> Result<()> {
        let keys: Vec<u64> = self.entries.range(..=snap_index).map(|(&k, _)| k).collect();
        self.meta.snapshot_index = snap_index;
        self.meta.snapshot_term = snap_term;
        let meta_json = serde_json::to_string(&self.meta).map_err(json_err)?;
        let txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut lt = txn.open_table(RAFT_LOG_TABLE).map_err(redb_err)?;
            for k in &keys {
                lt.remove(*k).map_err(redb_err)?;
            }
            let mut mt = txn.open_table(RAFT_META_TABLE).map_err(redb_err)?;
            mt.insert("meta", meta_json.as_str()).map_err(redb_err)?;
        }
        txn.commit().map_err(redb_err)?;
        for k in keys {
            self.entries.remove(&k);
        }
        Ok(())
    }

    fn last_log_index(&self) -> u64 {
        self.entries
            .keys()
            .next_back()
            .copied()
            .unwrap_or(self.meta.snapshot_index)
    }

    fn last_log_term(&self) -> u64 {
        self.entries
            .values()
            .next_back()
            .map(|e| e.term)
            .unwrap_or(self.meta.snapshot_term)
    }

    fn term_at(&self, index: u64) -> Option<u64> {
        if index == 0 {
            return Some(0);
        }
        if index == self.meta.snapshot_index {
            return Some(self.meta.snapshot_term);
        }
        self.entries.get(&index).map(|e| e.term)
    }
}

struct RaftInner {
    store: RaftLogStore,
    role: RaftRole,
    leader_id: Option<i32>,
    commit_index: u64,
    last_applied: u64,
    next_index: HashMap<i32, u64>,
    match_index: HashMap<i32, u64>,
    last_leader_contact: Instant,
    last_quorum_ack: Instant,
}

/// Multi-node Raft consensus group participant backed by `redb` log storage and [`StateMachine`].
pub struct RaftNode {
    pub node_id: i32,
    pub group_id: ConsensusGroupId,
    storage_dir: PathBuf,
    state_machine: Arc<dyn StateMachine>,
    transport: Arc<dyn RaftTransport>,
    inner: Mutex<RaftInner>,
}

impl RaftNode {
    pub fn open(
        node_id: i32,
        group_id: ConsensusGroupId,
        storage_dir: impl AsRef<Path>,
        initial_members: BTreeSet<i32>,
        state_machine: Arc<dyn StateMachine>,
        transport: Arc<dyn RaftTransport>,
    ) -> Result<Self> {
        let dir = storage_dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        let store = RaftLogStore::open(&dir.join("raft.redb"), initial_members)?;
        let snap_dir = dir.join("snapshot");
        let mut last_applied = 0u64;
        if snap_dir.exists() && store.meta.snapshot_index > 0 {
            state_machine.load_snapshot(&snap_dir)?;
            last_applied = store.meta.snapshot_index;
        }
        let max_committed = store.meta.commit_index.min(store.last_log_index());
        let commit_index = last_applied.max(max_committed);
        let now = Instant::now();
        let inner = RaftInner {
            store,
            role: RaftRole::Follower,
            leader_id: None,
            commit_index,
            last_applied,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            last_leader_contact: now,
            last_quorum_ack: now,
        };
        let node = Self {
            node_id,
            group_id,
            storage_dir: dir,
            state_machine,
            transport,
            inner: Mutex::new(inner),
        };
        {
            let mut st = node.inner.lock();
            node.apply_committed_locked(&mut st)?;
        }
        Ok(node)
    }

    pub fn role(&self) -> RaftRole {
        self.inner.lock().role
    }

    pub fn leader_id(&self) -> Option<i32> {
        self.inner.lock().leader_id
    }

    pub fn leader_heartbeat_elapsed(&self) -> Duration {
        self.inner.lock().last_leader_contact.elapsed()
    }

    /// Step down to `Follower` if this Leader has not received a majority heartbeat/replication
    /// acknowledgement within `timeout` (prevents stale dual-leader views during network isolation).
    pub fn step_down_if_no_quorum(&self, timeout: Duration) -> bool {
        let mut st = self.inner.lock();
        if st.role == RaftRole::Leader
            && st.store.meta.members.len() > 1
            && st.last_quorum_ack.elapsed() > timeout
        {
            st.role = RaftRole::Follower;
            st.leader_id = None;
            st.last_leader_contact = Instant::now();
            return true;
        }
        false
    }

    pub fn current_term(&self) -> u64 {
        self.inner.lock().store.meta.current_term
    }

    pub fn commit_index(&self) -> u64 {
        self.inner.lock().commit_index
    }

    pub fn last_applied(&self) -> u64 {
        self.inner.lock().last_applied
    }

    /// Number of uncompacted log entries currently stored in `raft.redb`.
    pub fn log_len(&self) -> usize {
        self.inner.lock().store.entries.len()
    }

    pub fn members(&self) -> BTreeSet<i32> {
        self.inner.lock().store.meta.members.clone()
    }

    /// Executes a linearizable ReadIndex quorum confirmation round on the Leader.
    ///
    /// Sends a lightweight heartbeat `AppendEntries` to all peers in parallel and returns
    /// `Ok(commit_index)` as soon as a majority of members confirm the current term (preventing
    /// stale reads from a network-partitioned Leader without blocking on minority dead peers).
    pub fn confirm_leadership(&self) -> Result<u64> {
        let (is_leader, term, commit_idx, peer_reqs, quorum) = {
            let st = self.inner.lock();
            if st.role != RaftRole::Leader {
                return Err(IoTDBError::status(
                    TSStatusCode::RedirectionRecommend,
                    format!("node {} is not Raft leader", self.node_id),
                ));
            }
            let member_count = st.store.meta.members.len();
            if member_count <= 1 {
                return Ok(st.commit_index);
            }
            let term = st.store.meta.current_term;
            let commit_idx = st.commit_index;
            let quorum = member_count / 2 + 1;
            let mut peer_reqs = Vec::new();
            for &peer in &st.store.meta.members {
                if peer == self.node_id {
                    continue;
                }
                let next_idx = st
                    .next_index
                    .get(&peer)
                    .copied()
                    .unwrap_or_else(|| st.store.last_log_index() + 1);
                let prev_log_index = next_idx.saturating_sub(1);
                let prev_log_term = if prev_log_index == 0 {
                    0
                } else {
                    st.store.term_at(prev_log_index).unwrap_or(0)
                };
                peer_reqs.push((
                    peer,
                    RaftRpcRequest::AppendEntries {
                        term,
                        leader_id: self.node_id,
                        prev_log_index,
                        prev_log_term,
                        entries: Vec::new(),
                        leader_commit: commit_idx,
                    },
                ));
            }
            (true, term, commit_idx, peer_reqs, quorum)
        };
        if !is_leader {
            return Err(IoTDBError::status(
                TSStatusCode::RedirectionRecommend,
                format!("node {} is not Raft leader", self.node_id),
            ));
        }

        let (tx, rx) = std::sync::mpsc::channel();
        let total_peers = peer_reqs.len();
        for (peer, req) in peer_reqs {
            let transport = Arc::clone(&self.transport);
            let from = self.node_id;
            let tx = tx.clone();
            let _ = std::thread::spawn(move || {
                let res = transport.send(from, peer, req);
                let _ = tx.send(res);
            });
        }
        drop(tx);

        let mut acks = 1usize; // self
        for _ in 0..total_peers {
            let Ok(res) = rx.recv() else {
                break;
            };
            if let Ok(RaftRpcResponse::AppendReply {
                term: reply_term, ..
            }) = res
            {
                if reply_term > term {
                    let mut st = self.inner.lock();
                    if reply_term > st.store.meta.current_term {
                        st.store.meta.current_term = reply_term;
                        st.store.meta.voted_for = None;
                        st.role = RaftRole::Follower;
                        st.leader_id = None;
                        let _ = st.store.save_meta();
                    }
                    return Err(IoTDBError::status(
                        TSStatusCode::RedirectionRecommend,
                        format!(
                            "node {} stepped down to higher term {reply_term}",
                            self.node_id
                        ),
                    ));
                }
                if reply_term == term {
                    acks += 1;
                    if acks >= quorum {
                        let mut st = self.inner.lock();
                        if st.role == RaftRole::Leader && st.store.meta.current_term == term {
                            st.last_quorum_ack = Instant::now();
                            return Ok(st.commit_index.max(commit_idx));
                        }
                        return Err(IoTDBError::status(
                            TSStatusCode::RedirectionRecommend,
                            format!("node {} is no longer Raft leader", self.node_id),
                        ));
                    }
                }
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::RedirectionRecommend,
            format!(
                "node {} could not confirm Raft leader quorum for linearizable read ({acks}/{quorum})",
                self.node_id
            ),
        ))
    }

    /// Runs a Raft Pre-Vote probe without incrementing local `current_term` or mutating `voted_for`.
    /// Prevents a partitioned node from disrupting a healthy cluster by inflating term numbers.
    pub fn pre_vote(&self, leader_lease: Duration) -> Result<bool> {
        let (next_term, last_idx, last_term, peers, quorum) = {
            let st = self.inner.lock();
            if !st.store.meta.members.contains(&self.node_id) {
                return Ok(false);
            }
            let next_term = st.store.meta.current_term + 1;
            let last_idx = st.store.last_log_index();
            let last_term = st.store.last_log_term();
            let peers: Vec<i32> = st
                .store
                .meta
                .members
                .iter()
                .copied()
                .filter(|&p| p != self.node_id)
                .collect();
            let quorum = st.store.meta.members.len() / 2 + 1;
            (next_term, last_idx, last_term, peers, quorum)
        };
        if quorum <= 1 {
            return Ok(true);
        }
        let lease_ms = leader_lease.as_millis() as u64;
        let (tx, rx) = std::sync::mpsc::channel();
        let total_peers = peers.len();
        for peer in peers {
            let transport = Arc::clone(&self.transport);
            let from = self.node_id;
            let tx = tx.clone();
            let req = RaftRpcRequest::RequestVote {
                term: next_term,
                candidate_id: from,
                last_log_index: last_idx,
                last_log_term: last_term,
                pre_vote: true,
                leader_lease_ms: lease_ms,
            };
            let _ = std::thread::spawn(move || {
                let res = transport.send(from, peer, req);
                let _ = tx.send(res);
            });
        }
        drop(tx);

        let mut votes = 1usize;
        for _ in 0..total_peers {
            let Ok(res) = rx.recv() else {
                break;
            };
            if let Ok(RaftRpcResponse::VoteReply {
                term: reply_term,
                vote_granted,
            }) = res
            {
                if reply_term > next_term {
                    return Ok(false);
                }
                if vote_granted {
                    votes += 1;
                    if votes >= quorum {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(votes >= quorum)
    }

    /// Runs Pre-Vote first and only increments `current_term` / starts a real election if a
    /// majority of peers would grant their vote.
    pub fn campaign_with_pre_vote(&self, leader_lease: Duration) -> Result<bool> {
        if !self.pre_vote(leader_lease)? {
            return Ok(false);
        }
        self.campaign()
    }

    /// Initiate a Raft election from this node. Returns `true` if elected Leader.
    pub fn campaign(&self) -> Result<bool> {
        let (term, last_idx, last_term, peers, quorum) = {
            let mut st = self.inner.lock();
            if !st.store.meta.members.contains(&self.node_id) {
                return Ok(false);
            }
            st.store.meta.current_term += 1;
            st.store.meta.voted_for = Some(self.node_id);
            st.store.save_meta()?;
            st.role = RaftRole::Candidate;
            st.leader_id = None;
            st.last_leader_contact = Instant::now();
            let term = st.store.meta.current_term;
            let last_idx = st.store.last_log_index();
            let last_term = st.store.last_log_term();
            let peers: Vec<i32> = st
                .store
                .meta
                .members
                .iter()
                .copied()
                .filter(|&p| p != self.node_id)
                .collect();
            let quorum = st.store.meta.members.len() / 2 + 1;
            (term, last_idx, last_term, peers, quorum)
        };

        let mut votes = 1usize; // self-vote
        if votes < quorum {
            let (tx, rx) = std::sync::mpsc::channel();
            let total_peers = peers.len();
            for peer in peers {
                let transport = Arc::clone(&self.transport);
                let from = self.node_id;
                let tx = tx.clone();
                let req = RaftRpcRequest::RequestVote {
                    term,
                    candidate_id: from,
                    last_log_index: last_idx,
                    last_log_term: last_term,
                    pre_vote: false,
                    leader_lease_ms: 0,
                };
                let _ = std::thread::spawn(move || {
                    let res = transport.send(from, peer, req);
                    let _ = tx.send(res);
                });
            }
            drop(tx);

            for _ in 0..total_peers {
                let Ok(res) = rx.recv() else {
                    break;
                };
                if let Ok(RaftRpcResponse::VoteReply {
                    term: reply_term,
                    vote_granted,
                }) = res
                {
                    if reply_term > term {
                        let mut st = self.inner.lock();
                        if reply_term > st.store.meta.current_term {
                            st.store.meta.current_term = reply_term;
                            st.store.meta.voted_for = None;
                            let _ = st.store.save_meta();
                            st.role = RaftRole::Follower;
                        }
                        return Ok(false);
                    }
                    if vote_granted {
                        votes += 1;
                        if votes >= quorum {
                            break;
                        }
                    }
                }
            }
        }

        if votes >= quorum {
            let mut st = self.inner.lock();
            if st.role == RaftRole::Candidate && st.store.meta.current_term == term {
                st.role = RaftRole::Leader;
                st.leader_id = Some(self.node_id);
                let next_idx = st.store.last_log_index() + 1;
                let members: Vec<i32> = st.store.meta.members.iter().copied().collect();
                st.next_index.clear();
                st.match_index.clear();
                for m in members {
                    st.next_index.insert(m, next_idx);
                    st.match_index.insert(m, 0);
                }
                let self_last = st.store.last_log_index();
                st.match_index.insert(self.node_id, self_last);
                let now = Instant::now();
                st.last_leader_contact = now;
                st.last_quorum_ack = now;
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Propose a state-machine command on the Leader, replicate to a majority, and apply.
    pub fn propose(&self, req: ConsensusRequest) -> Result<ConsensusResponse> {
        self.propose_payload(RaftLogPayload::Command(req.0))
    }

    pub fn add_peer(&self, new_peer_id: i32) -> Result<()> {
        let resp = self.propose_payload(RaftLogPayload::AddPeer(new_peer_id))?;
        if resp.is_ok() {
            Ok(())
        } else {
            Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                resp.message.unwrap_or_default(),
            ))
        }
    }

    pub fn remove_peer(&self, peer_id: i32) -> Result<()> {
        let resp = self.propose_payload(RaftLogPayload::RemovePeer(peer_id))?;
        if resp.is_ok() {
            Ok(())
        } else {
            Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                resp.message.unwrap_or_default(),
            ))
        }
    }

    /// Step down this leader so `target_node` can campaign and take leadership.
    pub fn step_down(&self) {
        let mut st = self.inner.lock();
        if st.role == RaftRole::Leader {
            st.role = RaftRole::Follower;
            st.leader_id = None;
        }
    }

    /// Take a snapshot of the state machine at `last_applied` and compact the Raft log prefix.
    pub fn trigger_snapshot(&self) -> Result<u64> {
        let mut st = self.inner.lock();
        let snap_idx = st.last_applied;
        if snap_idx <= st.store.meta.snapshot_index {
            return Ok(st.store.meta.snapshot_index);
        }
        let snap_term = st
            .store
            .term_at(snap_idx)
            .unwrap_or(st.store.meta.current_term);
        let snap_dir = self.storage_dir.join("snapshot");
        fs::create_dir_all(&snap_dir)?;
        self.state_machine.take_snapshot(&snap_dir)?;
        st.store.compact_through(snap_idx, snap_term)?;
        Ok(snap_idx)
    }

    /// Replicate pending logs (or `InstallSnapshot` if compacted) to all followers and advance commit index.
    pub fn replicate_all(&self) -> Result<()> {
        let (is_leader, peers) = {
            let st = self.inner.lock();
            (
                st.role == RaftRole::Leader,
                st.store
                    .meta
                    .members
                    .iter()
                    .copied()
                    .filter(|&p| p != self.node_id)
                    .collect::<Vec<_>>(),
            )
        };
        if !is_leader {
            return Ok(());
        }

        let peer_acks: usize = std::thread::scope(|scope| {
            let handles: Vec<_> = peers
                .iter()
                .map(|&peer| scope.spawn(move || self.replicate_to_peer(peer)))
                .collect();
            let mut count = 0usize;
            for h in handles {
                if let Ok(Ok(true)) = h.join() {
                    count += 1;
                }
            }
            count
        });

        // Advance commit_index to the highest index replicated on a majority of members.
        let mut st = self.inner.lock();
        if st.role != RaftRole::Leader {
            return Ok(());
        }
        let quorum = st.store.meta.members.len() / 2 + 1;
        if 1 + peer_acks >= quorum {
            st.last_quorum_ack = Instant::now();
        }
        let mut matched: Vec<u64> = st
            .store
            .meta
            .members
            .iter()
            .map(|m| *st.match_index.get(m).unwrap_or(&0))
            .collect();
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let candidate_commit = matched.get(quorum - 1).copied().unwrap_or(0);
        if candidate_commit > st.commit_index
            && st.store.term_at(candidate_commit) == Some(st.store.meta.current_term)
        {
            st.commit_index = candidate_commit;
        }
        self.apply_committed_locked(&mut st)?;
        Ok(())
    }

    /// Execute a local read through the state machine.
    pub fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        self.state_machine.read(req)
    }

    /// Handle an incoming Raft RPC (`RequestVote`, `AppendEntries`, `InstallSnapshot`,
    /// or chunked `InstallSnapshotChunk`).
    pub fn handle_rpc(&self, req: RaftRpcRequest) -> Result<RaftRpcResponse> {
        let mut st = self.inner.lock();
        match req {
            RaftRpcRequest::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
                pre_vote,
                leader_lease_ms,
            } => {
                if pre_vote {
                    // Pre-Vote MUST NOT mutate `current_term`, `voted_for`, or `role`.
                    if term < st.store.meta.current_term {
                        return Ok(RaftRpcResponse::VoteReply {
                            term: st.store.meta.current_term,
                            vote_granted: false,
                        });
                    }
                    if leader_lease_ms > 0
                        && (st.role == RaftRole::Leader || st.leader_id.is_some())
                        && (st.last_leader_contact.elapsed().as_millis() as u64) < leader_lease_ms
                    {
                        return Ok(RaftRpcResponse::VoteReply {
                            term: st.store.meta.current_term,
                            vote_granted: false,
                        });
                    }
                    let my_last_term = st.store.last_log_term();
                    let my_last_idx = st.store.last_log_index();
                    let up_to_date = last_log_term > my_last_term
                        || (last_log_term == my_last_term && last_log_index >= my_last_idx);
                    return Ok(RaftRpcResponse::VoteReply {
                        term: st.store.meta.current_term,
                        vote_granted: up_to_date,
                    });
                }

                if term < st.store.meta.current_term {
                    return Ok(RaftRpcResponse::VoteReply {
                        term: st.store.meta.current_term,
                        vote_granted: false,
                    });
                }
                if term > st.store.meta.current_term {
                    st.store.meta.current_term = term;
                    st.store.meta.voted_for = None;
                    st.role = RaftRole::Follower;
                    st.leader_id = None;
                }
                let my_last_term = st.store.last_log_term();
                let my_last_idx = st.store.last_log_index();
                let up_to_date = last_log_term > my_last_term
                    || (last_log_term == my_last_term && last_log_index >= my_last_idx);
                let can_vote = st.store.meta.voted_for.is_none()
                    || st.store.meta.voted_for == Some(candidate_id);
                let granted = up_to_date && can_vote;
                if granted {
                    st.store.meta.voted_for = Some(candidate_id);
                    st.last_leader_contact = Instant::now();
                }
                st.store.save_meta()?;
                Ok(RaftRpcResponse::VoteReply {
                    term: st.store.meta.current_term,
                    vote_granted: granted,
                })
            }
            RaftRpcRequest::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => {
                if term < st.store.meta.current_term {
                    return Ok(RaftRpcResponse::AppendReply {
                        term: st.store.meta.current_term,
                        success: false,
                        match_index: 0,
                        conflict_term: None,
                        conflict_index: None,
                    });
                }
                // Raft Election Safety invariant: ONLY clear `voted_for` when advancing to a
                // strictly higher term (`term > current_term`); NEVER clear `voted_for` on a
                // same-term AppendEntries, otherwise this node could vote twice in the same term!
                if term > st.store.meta.current_term {
                    st.store.meta.current_term = term;
                    st.store.meta.voted_for = None;
                    st.role = RaftRole::Follower;
                    st.store.save_meta()?;
                } else if st.role != RaftRole::Follower {
                    st.role = RaftRole::Follower;
                }
                st.leader_id = Some(leader_id);
                st.last_leader_contact = Instant::now();

                let last_new_index = prev_log_index.saturating_add(entries.len() as u64);

                // Check prev_log consistency (properly handling compacted snapshot prefixes).
                if prev_log_index > 0 && prev_log_index >= st.store.meta.snapshot_index {
                    if st.store.term_at(prev_log_index) != Some(prev_log_term) {
                        let last_idx = st.store.last_log_index();
                        let (conflict_term, conflict_index) = if prev_log_index > last_idx {
                            (None, Some(last_idx + 1))
                        } else if let Some(ct) = st.store.term_at(prev_log_index) {
                            let mut first_idx = prev_log_index;
                            while first_idx > st.store.meta.snapshot_index + 1
                                && st.store.term_at(first_idx - 1) == Some(ct)
                            {
                                first_idx -= 1;
                            }
                            (Some(ct), Some(first_idx))
                        } else {
                            (None, Some(st.store.meta.snapshot_index + 1))
                        };
                        return Ok(RaftRpcResponse::AppendReply {
                            term: st.store.meta.current_term,
                            success: false,
                            match_index: st.store.meta.snapshot_index,
                            conflict_term,
                            conflict_index,
                        });
                    }
                } else if prev_log_index < st.store.meta.snapshot_index {
                    // Skip prefix already covered by our snapshot; validate boundary entry if present.
                    if let Some(boundary) = entries
                        .iter()
                        .find(|e| e.index == st.store.meta.snapshot_index)
                    {
                        if boundary.term != st.store.meta.snapshot_term {
                            return Ok(RaftRpcResponse::AppendReply {
                                term: st.store.meta.current_term,
                                success: false,
                                match_index: st.store.meta.snapshot_index,
                                conflict_term: None,
                                conflict_index: Some(st.store.meta.snapshot_index + 1),
                            });
                        }
                    }
                }

                // Append / overwrite conflicting entries strictly past `snapshot_index`.
                let mut to_append = Vec::new();
                for entry in entries {
                    if entry.index <= st.store.meta.snapshot_index {
                        continue;
                    }
                    if let Some(existing_term) = st.store.term_at(entry.index) {
                        if existing_term != entry.term {
                            st.store.truncate_from(entry.index)?;
                            to_append.push(entry);
                        }
                    } else {
                        to_append.push(entry);
                    }
                }
                st.store.append_entries(&to_append)?;

                // Raft §5.3 Rule 5: commit_index = min(leader_commit, index of last new entry).
                // Never use `last_log_index()` blindly because unverified trailing entries from
                // prior terms might exist past `last_new_index`.
                let verified_match = last_new_index.max(st.store.meta.snapshot_index);
                if leader_commit > st.commit_index {
                    st.commit_index = leader_commit.min(verified_match);
                    self.apply_committed_locked(&mut st)?;
                }
                Ok(RaftRpcResponse::AppendReply {
                    term: st.store.meta.current_term,
                    success: true,
                    match_index: verified_match,
                    conflict_term: None,
                    conflict_index: None,
                })
            }
            RaftRpcRequest::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                members,
                files,
            } => {
                // Validate every snapshot path BEFORE mutating term/role so malformed/malicious
                // RPCs cannot bump local term or disrupt leadership.
                let mut validated_files = Vec::with_capacity(files.len());
                for (rel, data) in files {
                    let safe_rel = sanitize_snapshot_rel_path(&rel)?;
                    validated_files.push((safe_rel, data));
                }
                if term < st.store.meta.current_term {
                    return Ok(RaftRpcResponse::SnapshotReply {
                        term: st.store.meta.current_term,
                        success: false,
                    });
                }
                let term_advanced = term > st.store.meta.current_term;
                if term_advanced {
                    st.store.meta.current_term = term;
                    st.store.meta.voted_for = None;
                }
                st.role = RaftRole::Follower;
                st.leader_id = Some(leader_id);
                st.last_leader_contact = Instant::now();
                if term_advanced {
                    st.store.save_meta()?;
                }

                if last_included_index > st.last_applied {
                    let staging_dir = self
                        .storage_dir
                        .join(format!("snapshot.staging.{}", std::process::id()));
                    if staging_dir.exists() {
                        let _ = fs::remove_dir_all(&staging_dir);
                    }
                    fs::create_dir_all(&staging_dir)?;
                    for (safe_rel, data) in validated_files {
                        let target = staging_dir.join(safe_rel);
                        if let Some(p) = target.parent() {
                            fs::create_dir_all(p)?;
                        }
                        fs::write(&target, data)?;
                    }
                    self.commit_staged_snapshot_locked(
                        &mut st,
                        &staging_dir,
                        last_included_index,
                        last_included_term,
                        members,
                    )?;
                }
                Ok(RaftRpcResponse::SnapshotReply {
                    term: st.store.meta.current_term,
                    success: true,
                })
            }
            RaftRpcRequest::InstallSnapshotChunk {
                term,
                leader_id,
                snapshot_id,
                last_included_index,
                last_included_term,
                members,
                rel_path,
                offset,
                data,
                done,
            } => {
                let safe_rel_opt = if rel_path.is_empty() {
                    None
                } else {
                    Some(sanitize_snapshot_rel_path(&rel_path)?)
                };
                if term < st.store.meta.current_term {
                    return Ok(RaftRpcResponse::SnapshotReply {
                        term: st.store.meta.current_term,
                        success: false,
                    });
                }
                let term_advanced = term > st.store.meta.current_term;
                if term_advanced {
                    st.store.meta.current_term = term;
                    st.store.meta.voted_for = None;
                }
                st.role = RaftRole::Follower;
                st.leader_id = Some(leader_id);
                st.last_leader_contact = Instant::now();
                if term_advanced {
                    st.store.save_meta()?;
                }

                if last_included_index <= st.last_applied {
                    return Ok(RaftRpcResponse::SnapshotReply {
                        term: st.store.meta.current_term,
                        success: true,
                    });
                }

                let staging_dir = self
                    .storage_dir
                    .join(format!("snapshot.chunk.{snapshot_id}"));
                fs::create_dir_all(&staging_dir)?;
                if let Some(safe_rel) = safe_rel_opt {
                    let target = staging_dir.join(safe_rel);
                    if let Some(p) = target.parent() {
                        fs::create_dir_all(p)?;
                    }
                    let mut f = if offset == 0 {
                        fs::File::create(&target)?
                    } else {
                        fs::OpenOptions::new()
                            .create(true)
                            .append(true)
                            .open(&target)?
                    };
                    f.write_all(&data)?;
                    f.sync_data()?;
                }

                if done {
                    self.commit_staged_snapshot_locked(
                        &mut st,
                        &staging_dir,
                        last_included_index,
                        last_included_term,
                        members,
                    )?;
                }

                Ok(RaftRpcResponse::SnapshotReply {
                    term: st.store.meta.current_term,
                    success: true,
                })
            }
        }
    }

    fn commit_staged_snapshot_locked(
        &self,
        st: &mut RaftInner,
        staging_dir: &Path,
        last_included_index: u64,
        last_included_term: u64,
        members: BTreeSet<i32>,
    ) -> Result<()> {
        let snap_dir = self.storage_dir.join("snapshot");
        let backup_dir = self
            .storage_dir
            .join(format!("snapshot.old.{}", std::process::id()));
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

        // Raft §7 Rule 6: if existing log entry at `last_included_index` does NOT have matching
        // `last_included_term`, discard the entire conflicting suffix past `last_included_index`!
        let retains_suffix = st.store.term_at(last_included_index) == Some(last_included_term);
        if !retains_suffix {
            st.store.truncate_from(last_included_index + 1)?;
        }
        st.store.meta.members = members;
        st.store
            .compact_through(last_included_index, last_included_term)?;
        st.commit_index = st.commit_index.max(last_included_index);
        st.last_applied = last_included_index;
        st.store.meta.commit_index = st.commit_index;
        st.store.save_meta()?;
        Ok(())
    }

    fn propose_payload(&self, payload: RaftLogPayload) -> Result<ConsensusResponse> {
        let entry_index = {
            let mut st = self.inner.lock();
            if st.role != RaftRole::Leader {
                return Err(IoTDBError::status(
                    TSStatusCode::RedirectionRecommend,
                    format!("node {} is not leader (role={:?})", self.node_id, st.role),
                ));
            }
            let idx = st.store.last_log_index() + 1;
            let term = st.store.meta.current_term;
            let entry = RaftLogEntry {
                index: idx,
                term,
                payload,
            };
            st.store.append_entries(&[entry])?;
            st.match_index.insert(self.node_id, idx);
            idx
        };

        self.replicate_all()?;

        let st = self.inner.lock();
        if st.commit_index >= entry_index {
            Ok(ConsensusResponse::ok(None))
        } else {
            Err(IoTDBError::status(
                TSStatusCode::WriteProcessError,
                format!(
                    "failed to commit Raft log index {entry_index} (commit_index={})",
                    st.commit_index
                ),
            ))
        }
    }

    fn replicate_to_peer(&self, peer: i32) -> Result<bool> {
        for _ in 0..16 {
            enum PeerStep {
                Append(RaftRpcRequest),
                Snapshot {
                    term: u64,
                    snap_idx: u64,
                    snap_term: u64,
                    members: BTreeSet<i32>,
                    files: BTreeMap<String, Vec<u8>>,
                },
            }

            let step = {
                let st = self.inner.lock();
                if st.role != RaftRole::Leader {
                    return Ok(false);
                }
                let next_idx = *st.next_index.get(&peer).unwrap_or(&1);
                if next_idx <= st.store.meta.snapshot_index {
                    let snap_dir = self.storage_dir.join("snapshot");
                    let files = collect_dir_files(&snap_dir)?;
                    PeerStep::Snapshot {
                        term: st.store.meta.current_term,
                        snap_idx: st.store.meta.snapshot_index,
                        snap_term: st.store.meta.snapshot_term,
                        members: st.store.meta.members.clone(),
                        files,
                    }
                } else {
                    let prev_idx = next_idx - 1;
                    let prev_term = st.store.term_at(prev_idx).unwrap_or(0);
                    let entries: Vec<RaftLogEntry> = st
                        .store
                        .entries
                        .range(next_idx..)
                        .map(|(_, e)| e.clone())
                        .collect();
                    PeerStep::Append(RaftRpcRequest::AppendEntries {
                        term: st.store.meta.current_term,
                        leader_id: self.node_id,
                        prev_log_index: prev_idx,
                        prev_log_term: prev_term,
                        entries,
                        leader_commit: st.commit_index,
                    })
                }
            };

            match step {
                PeerStep::Snapshot {
                    term,
                    snap_idx,
                    snap_term,
                    members,
                    files,
                } => {
                    let total_bytes: usize = files.values().map(Vec::len).sum();
                    if total_bytes <= RAFT_INLINE_SNAPSHOT_LIMIT {
                        let Ok(resp) = self.transport.send(
                            self.node_id,
                            peer,
                            RaftRpcRequest::InstallSnapshot {
                                term,
                                leader_id: self.node_id,
                                last_included_index: snap_idx,
                                last_included_term: snap_term,
                                members,
                                files,
                            },
                        ) else {
                            return Ok(false);
                        };
                        let mut st = self.inner.lock();
                        if let RaftRpcResponse::SnapshotReply {
                            term: rterm,
                            success,
                        } = resp
                        {
                            if rterm > st.store.meta.current_term {
                                st.store.meta.current_term = rterm;
                                st.store.meta.voted_for = None;
                                st.role = RaftRole::Follower;
                                st.leader_id = None;
                                st.store.save_meta()?;
                                return Ok(false);
                            }
                            if success {
                                st.match_index.insert(peer, snap_idx);
                                st.next_index.insert(peer, snap_idx + 1);
                                return Ok(true);
                            }
                        }
                        return Ok(false);
                    } else {
                        // Chunked streaming snapshot transfer (no 64 MiB single-frame limit).
                        let snapshot_id = RAFT_SNAP_SEQ.fetch_add(1, Ordering::Relaxed);
                        let file_vec: Vec<(String, Vec<u8>)> = files.into_iter().collect();
                        if file_vec.is_empty() {
                            let Ok(resp) = self.transport.send(
                                self.node_id,
                                peer,
                                RaftRpcRequest::InstallSnapshotChunk {
                                    term,
                                    leader_id: self.node_id,
                                    snapshot_id,
                                    last_included_index: snap_idx,
                                    last_included_term: snap_term,
                                    members,
                                    rel_path: String::new(),
                                    offset: 0,
                                    data: Vec::new(),
                                    done: true,
                                },
                            ) else {
                                return Ok(false);
                            };
                            if !matches!(resp, RaftRpcResponse::SnapshotReply { success: true, .. })
                            {
                                return Ok(false);
                            }
                        } else {
                            let file_count = file_vec.len();
                            for (fi, (rel_path, bytes)) in file_vec.into_iter().enumerate() {
                                let is_last_file = fi + 1 == file_count;
                                if bytes.is_empty() {
                                    let Ok(resp) = self.transport.send(
                                        self.node_id,
                                        peer,
                                        RaftRpcRequest::InstallSnapshotChunk {
                                            term,
                                            leader_id: self.node_id,
                                            snapshot_id,
                                            last_included_index: snap_idx,
                                            last_included_term: snap_term,
                                            members: members.clone(),
                                            rel_path,
                                            offset: 0,
                                            data: Vec::new(),
                                            done: is_last_file,
                                        },
                                    ) else {
                                        return Ok(false);
                                    };
                                    if !self.handle_snapshot_chunk_reply(resp)? {
                                        return Ok(false);
                                    }
                                    continue;
                                }
                                let mut off = 0usize;
                                while off < bytes.len() {
                                    let end = (off + RAFT_SNAPSHOT_CHUNK_BYTES).min(bytes.len());
                                    let is_final = is_last_file && end == bytes.len();
                                    let Ok(resp) = self.transport.send(
                                        self.node_id,
                                        peer,
                                        RaftRpcRequest::InstallSnapshotChunk {
                                            term,
                                            leader_id: self.node_id,
                                            snapshot_id,
                                            last_included_index: snap_idx,
                                            last_included_term: snap_term,
                                            members: if is_final {
                                                members.clone()
                                            } else {
                                                BTreeSet::new()
                                            },
                                            rel_path: rel_path.clone(),
                                            offset: off as u64,
                                            data: bytes[off..end].to_vec(),
                                            done: is_final,
                                        },
                                    ) else {
                                        return Ok(false);
                                    };
                                    if !self.handle_snapshot_chunk_reply(resp)? {
                                        return Ok(false);
                                    }
                                    off = end;
                                }
                            }
                        }
                        let mut st = self.inner.lock();
                        if st.role == RaftRole::Leader {
                            st.match_index.insert(peer, snap_idx);
                            st.next_index.insert(peer, snap_idx + 1);
                            return Ok(true);
                        }
                        return Ok(false);
                    }
                }
                PeerStep::Append(rpc) => {
                    let Ok(resp) = self.transport.send(self.node_id, peer, rpc) else {
                        return Ok(false);
                    };
                    let mut st = self.inner.lock();
                    match resp {
                        RaftRpcResponse::AppendReply {
                            term,
                            success,
                            match_index,
                            conflict_term,
                            conflict_index,
                        } => {
                            if term > st.store.meta.current_term {
                                st.store.meta.current_term = term;
                                st.store.meta.voted_for = None;
                                st.role = RaftRole::Follower;
                                st.leader_id = None;
                                st.store.save_meta()?;
                                return Ok(false);
                            }
                            if success {
                                let prev_m = *st.match_index.get(&peer).unwrap_or(&0);
                                let new_m = prev_m.max(match_index);
                                st.match_index.insert(peer, new_m);
                                st.next_index.insert(peer, new_m + 1);
                                return Ok(true);
                            } else {
                                // Fast backtracking using (conflict_term, conflict_index).
                                let cur = *st.next_index.get(&peer).unwrap_or(&1);
                                let new_next = if let Some(ct) = conflict_term {
                                    if let Some((&last_with_ct, _)) =
                                        st.store.entries.iter().rev().find(|(_, e)| e.term == ct)
                                    {
                                        last_with_ct + 1
                                    } else {
                                        conflict_index.unwrap_or_else(|| cur.saturating_sub(1))
                                    }
                                } else if let Some(ci) = conflict_index {
                                    ci
                                } else {
                                    cur.saturating_sub(1).max(match_index)
                                };
                                let bounded = new_next.min(cur.saturating_sub(1));
                                st.next_index.insert(peer, bounded);
                            }
                        }
                        RaftRpcResponse::SnapshotReply { .. }
                        | RaftRpcResponse::VoteReply { .. } => return Ok(false),
                    }
                }
            }
        }
        // Retry budget exhausted without follower confirmation -> MUST return Ok(false)!
        Ok(false)
    }

    fn handle_snapshot_chunk_reply(&self, resp: RaftRpcResponse) -> Result<bool> {
        let mut st = self.inner.lock();
        if let RaftRpcResponse::SnapshotReply { term, success } = resp {
            if term > st.store.meta.current_term {
                st.store.meta.current_term = term;
                st.store.meta.voted_for = None;
                st.role = RaftRole::Follower;
                st.leader_id = None;
                st.store.save_meta()?;
                return Ok(false);
            }
            return Ok(success);
        }
        Ok(false)
    }

    fn apply_committed_locked(&self, st: &mut RaftInner) -> Result<()> {
        let mut applied_any = false;
        while st.last_applied < st.commit_index {
            let next = st.last_applied + 1;
            if let Some(entry) = st.store.entries.get(&next).cloned() {
                match entry.payload {
                    RaftLogPayload::Command(bytes) => {
                        let _ = self.state_machine.write(&ConsensusRequest(bytes))?;
                    }
                    RaftLogPayload::AddPeer(pid) => {
                        st.store.meta.members.insert(pid);
                        st.store.save_meta()?;
                    }
                    RaftLogPayload::RemovePeer(pid) => {
                        st.store.meta.members.remove(&pid);
                        st.store.save_meta()?;
                    }
                }
            }
            st.last_applied = next;
            applied_any = true;
        }
        if applied_any && st.commit_index > st.store.meta.commit_index {
            st.store.meta.commit_index = st.commit_index;
            st.store.save_meta()?;
        }
        Ok(())
    }
}

/// In-memory Raft router supporting deterministic fault injection (node crash & network partition).
#[derive(Default)]
pub struct InMemoryRaftRouter {
    nodes: RwLock<HashMap<i32, Arc<RaftNode>>>,
    isolated: RwLock<BTreeSet<i32>>,
}

impl InMemoryRaftRouter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn register(&self, node: Arc<RaftNode>) {
        self.nodes.write().insert(node.node_id, node);
    }

    pub fn unregister(&self, node_id: i32) {
        self.nodes.write().remove(&node_id);
    }

    pub fn isolate(&self, node_id: i32) {
        self.isolated.write().insert(node_id);
    }

    pub fn heal(&self, node_id: i32) {
        self.isolated.write().remove(&node_id);
    }
}

impl RaftTransport for InMemoryRaftRouter {
    fn send(&self, from: i32, to: i32, req: RaftRpcRequest) -> Result<RaftRpcResponse> {
        let iso = self.isolated.read();
        if iso.contains(&from) || iso.contains(&to) {
            return Err(IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("network partition between {from} and {to}"),
            ));
        }
        drop(iso);
        let target = self.nodes.read().get(&to).cloned().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("peer {to} unreachable"),
            )
        })?;
        target.handle_rpc(req)
    }
}

const MAX_RAFT_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Real TCP length-prefixed JSON transport for multi-process Raft clusters.
pub struct TcpRaftServer;

impl TcpRaftServer {
    pub async fn serve(
        listener: TcpListener,
        node: Arc<RaftNode>,
        shutdown: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        Self::serve_with_security(
            listener,
            node,
            Arc::new(
                iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(
                ),
            ),
            shutdown,
        )
        .await
    }

    /// Serves Raft RPCs over TCP or TLS/mTLS with optional shared cluster token and connection limit.
    pub async fn serve_with_security(
        listener: TcpListener,
        node: Arc<RaftNode>,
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
                    let n = Arc::clone(&node);
                    let sec = Arc::clone(&security);
                    tokio::spawn(async move {
                        let _permit = permit;
                        let io_timeout = std::time::Duration::from_secs(10);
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
                        if len == 0 || len > MAX_RAFT_FRAME_BYTES {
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
                        if let Ok(req) = serde_json::from_slice::<RaftRpcRequest>(&buf) {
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

    pub async fn send_once(addr: &str, req: &RaftRpcRequest) -> Result<RaftRpcResponse> {
        Self::send_once_with_security(
            addr,
            req,
            &iotdb_common::security::cluster_transport::ClusterSecurityConfig::insecure_default(),
        )
        .await
    }

    pub async fn send_once_with_security(
        addr: &str,
        req: &RaftRpcRequest,
        security: &iotdb_common::security::cluster_transport::ClusterSecurityConfig,
    ) -> Result<RaftRpcResponse> {
        use iotdb_common::security::cluster_transport::{
            connect_cluster_stream, write_cluster_token_async,
        };
        let raw_stream = TcpStream::connect(addr).await?;
        let _ = raw_stream.set_nodelay(true);
        let mut stream = connect_cluster_stream(raw_stream, addr, security).await?;
        write_cluster_token_async(&mut stream, security).await?;
        let payload = serde_json::to_vec(req).map_err(json_err)?;
        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .await?;
        stream.write_all(&payload).await?;
        stream.flush().await?;
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > MAX_RAFT_FRAME_BYTES {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("invalid raft response frame size {len}"),
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).await?;
        serde_json::from_slice(&buf).map_err(json_err)
    }
}

/// Real TCP [`RaftTransport`] implementation connecting peer IDs to `SocketAddr` endpoints
/// with bounded connect/read/write timeouts (safe to call from sync or async contexts).
pub struct TcpRaftTransport {
    peers: RwLock<HashMap<i32, SocketAddr>>,
    endpoints: RwLock<HashMap<i32, String>>,
    timeout: std::time::Duration,
    security: RwLock<Arc<iotdb_common::security::cluster_transport::ClusterSecurityConfig>>,
}

impl Default for TcpRaftTransport {
    fn default() -> Self {
        Self::new(std::time::Duration::from_secs(2))
    }
}

impl TcpRaftTransport {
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

    /// Register a `host:port` or `[ipv6]:port` endpoint string that is lazily / dynamically
    /// resolved via DNS (supports staggered container startup, dual-stack IPv6/IPv4, and IP
    /// changes after Docker network reconnects).
    pub fn register_peer_endpoint(&self, node_id: i32, endpoint: impl Into<String>) {
        let ep = endpoint.into();
        // Drop any stale cached SocketAddr so `connect_peer` probes all fresh resolved addresses.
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
                        format!("connect Raft peer {to} ({fresh}): {e}"),
                    ));
                }
            }
        }
        Err(IoTDBError::status(
            TSStatusCode::InternalRequestTimeOut,
            format!("no reachable TCP endpoint for Raft peer {to}"),
        ))
    }
}

impl RaftTransport for TcpRaftTransport {
    fn send(&self, _from: i32, to: i32, req: RaftRpcRequest) -> Result<RaftRpcResponse> {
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

        let payload = serde_json::to_vec(&req).map_err(json_err)?;
        stream
            .write_all(&(payload.len() as u32).to_be_bytes())
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalRequestTimeOut,
                    format!("write len to Raft peer {to}: {e}"),
                )
            })?;
        stream.write_all(&payload).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("write payload to Raft peer {to}: {e}"),
            )
        })?;
        stream.flush().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("flush to Raft peer {to}: {e}"),
            )
        })?;

        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("read reply len from Raft peer {to}: {e}"),
            )
        })?;
        let len = u32::from_be_bytes(len_buf) as usize;
        if len == 0 || len > MAX_RAFT_FRAME_BYTES {
            return Err(IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("invalid Raft reply frame length {len} from peer {to}"),
            ));
        }
        let mut buf = vec![0u8; len];
        stream.read_exact(&mut buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalRequestTimeOut,
                format!("read reply body from Raft peer {to}: {e}"),
            )
        })?;
        serde_json::from_slice(&buf).map_err(json_err)
    }
}

fn collect_dir_files(root: &Path) -> Result<BTreeMap<String, Vec<u8>>> {
    let mut out = BTreeMap::new();
    collect_dir_files_recursive(root, root, &mut out)?;
    Ok(out)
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
                        format!("raft snapshot relative path error: {e}"),
                    )
                })?
                .to_string_lossy()
                .replace('\\', "/");
            out.insert(rel, fs::read(&path)?);
        }
    }
    Ok(())
}

fn sanitize_snapshot_rel_path(rel: &str) -> Result<PathBuf> {
    let mut clean = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            _ => {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("unsafe Raft snapshot relative path '{rel}'"),
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "empty Raft snapshot file path",
        ));
    }
    Ok(clean)
}

fn redb_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("raft redb error: {e}"),
    )
}

fn json_err<E: std::fmt::Display>(e: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("raft json error: {e}"),
    )
}
