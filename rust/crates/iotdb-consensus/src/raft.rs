// Ported from:
// - iotdb-core/consensus/src/main/java/org/apache/iotdb/consensus/ratis/RatisConsensus.java
//   (Raft state-machine semantics, leader election, log replication, InstallSnapshot, membership change)

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::{Path, PathBuf};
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
        let db = Database::create(path).map_err(redb_err)?;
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

    pub fn members(&self) -> BTreeSet<i32> {
        self.inner.lock().store.meta.members.clone()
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
        for peer in peers {
            let req = RaftRpcRequest::RequestVote {
                term,
                candidate_id: self.node_id,
                last_log_index: last_idx,
                last_log_term: last_term,
            };
            if let Ok(RaftRpcResponse::VoteReply {
                term: reply_term,
                vote_granted,
            }) = self.transport.send(self.node_id, peer, req)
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

    /// Handle an incoming Raft RPC (`RequestVote`, `AppendEntries`, or `InstallSnapshot`).
    pub fn handle_rpc(&self, req: RaftRpcRequest) -> Result<RaftRpcResponse> {
        let mut st = self.inner.lock();
        match req {
            RaftRpcRequest::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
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
                    });
                }
                if term > st.store.meta.current_term || st.role != RaftRole::Follower {
                    st.store.meta.current_term = term;
                    st.store.meta.voted_for = None;
                    st.role = RaftRole::Follower;
                    st.store.save_meta()?;
                }
                st.leader_id = Some(leader_id);
                st.last_leader_contact = Instant::now();

                // Check prev_log consistency.
                if prev_log_index > 0 {
                    if prev_log_index < st.store.meta.snapshot_index {
                        return Ok(RaftRpcResponse::AppendReply {
                            term: st.store.meta.current_term,
                            success: true,
                            match_index: st.store.last_log_index(),
                        });
                    }
                    if st.store.term_at(prev_log_index) != Some(prev_log_term) {
                        return Ok(RaftRpcResponse::AppendReply {
                            term: st.store.meta.current_term,
                            success: false,
                            match_index: st.store.meta.snapshot_index,
                        });
                    }
                }

                // Append / overwrite conflicting entries.
                let mut to_append = Vec::new();
                for entry in entries {
                    if let Some(existing_term) = st.store.term_at(entry.index) {
                        if existing_term != entry.term {
                            st.store.truncate_from(entry.index)?;
                            to_append.push(entry);
                        }
                    } else if entry.index > st.store.meta.snapshot_index {
                        to_append.push(entry);
                    }
                }
                st.store.append_entries(&to_append)?;

                let last_idx = st.store.last_log_index();
                if leader_commit > st.commit_index {
                    st.commit_index = leader_commit.min(last_idx);
                    self.apply_committed_locked(&mut st)?;
                }
                Ok(RaftRpcResponse::AppendReply {
                    term: st.store.meta.current_term,
                    success: true,
                    match_index: last_idx,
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
                if term < st.store.meta.current_term {
                    return Ok(RaftRpcResponse::SnapshotReply {
                        term: st.store.meta.current_term,
                        success: false,
                    });
                }
                if term > st.store.meta.current_term {
                    st.store.meta.current_term = term;
                    st.store.meta.voted_for = None;
                }
                st.role = RaftRole::Follower;
                st.leader_id = Some(leader_id);
                st.last_leader_contact = Instant::now();

                if last_included_index > st.last_applied {
                    let snap_dir = self.storage_dir.join("snapshot");
                    if snap_dir.exists() {
                        let _ = fs::remove_dir_all(&snap_dir);
                    }
                    fs::create_dir_all(&snap_dir)?;
                    for (rel, data) in files {
                        let target = snap_dir.join(rel);
                        if let Some(p) = target.parent() {
                            fs::create_dir_all(p)?;
                        }
                        fs::write(target, data)?;
                    }
                    self.state_machine.load_snapshot(&snap_dir)?;
                    st.store.meta.members = members;
                    st.store
                        .compact_through(last_included_index, last_included_term)?;
                    st.commit_index = st.commit_index.max(last_included_index);
                    st.last_applied = last_included_index;
                }
                Ok(RaftRpcResponse::SnapshotReply {
                    term: st.store.meta.current_term,
                    success: true,
                })
            }
        }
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
        for _ in 0..8 {
            let rpc = {
                let st = self.inner.lock();
                if st.role != RaftRole::Leader {
                    return Ok(false);
                }
                let next_idx = *st.next_index.get(&peer).unwrap_or(&1);
                if next_idx <= st.store.meta.snapshot_index {
                    // Follower is behind our compacted snapshot -> send InstallSnapshot
                    let snap_dir = self.storage_dir.join("snapshot");
                    let files = collect_dir_files(&snap_dir)?;
                    RaftRpcRequest::InstallSnapshot {
                        term: st.store.meta.current_term,
                        leader_id: self.node_id,
                        last_included_index: st.store.meta.snapshot_index,
                        last_included_term: st.store.meta.snapshot_term,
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
                    RaftRpcRequest::AppendEntries {
                        term: st.store.meta.current_term,
                        leader_id: self.node_id,
                        prev_log_index: prev_idx,
                        prev_log_term: prev_term,
                        entries,
                        leader_commit: st.commit_index,
                    }
                }
            };

            let Ok(resp) = self.transport.send(self.node_id, peer, rpc) else {
                return Ok(false);
            };
            let mut st = self.inner.lock();
            match resp {
                RaftRpcResponse::AppendReply {
                    term,
                    success,
                    match_index,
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
                        st.match_index.insert(peer, match_index);
                        st.next_index.insert(peer, match_index + 1);
                        return Ok(true);
                    } else {
                        let cur = *st.next_index.get(&peer).unwrap_or(&1);
                        let new_next = cur.saturating_sub(1).max(match_index);
                        st.next_index.insert(peer, new_next);
                    }
                }
                RaftRpcResponse::SnapshotReply { term, success } => {
                    if term > st.store.meta.current_term {
                        st.store.meta.current_term = term;
                        st.store.meta.voted_for = None;
                        st.role = RaftRole::Follower;
                        st.leader_id = None;
                        st.store.save_meta()?;
                        return Ok(false);
                    }
                    if success {
                        let snap_idx = st.store.meta.snapshot_index;
                        st.match_index.insert(peer, snap_idx);
                        st.next_index.insert(peer, snap_idx + 1);
                        return Ok(true);
                    } else {
                        return Ok(true);
                    }
                }
                RaftRpcResponse::VoteReply { .. } => return Ok(false),
            }
        }
        Ok(true)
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

    pub async fn send_once(addr: &str, req: &RaftRpcRequest) -> Result<RaftRpcResponse> {
        let mut stream = TcpStream::connect(addr).await?;
        let _ = stream.set_nodelay(true);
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
        }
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
        use std::io::{Read, Write};

        let mut stream = self.connect_peer(to)?;
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(self.timeout));
        let _ = stream.set_write_timeout(Some(self.timeout));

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
    if !root.exists() {
        return Ok(out);
    }
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_file() {
            let name = entry.file_name().to_string_lossy().to_string();
            out.insert(name, fs::read(&path)?);
        }
    }
    Ok(out)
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
