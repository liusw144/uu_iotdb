// P0 Raft & IoTConsensus safety, Pre-Vote, chunked snapshot, WAL-first, and quorum tests (Prompt 4).

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_consensus::{
    ConsensusGroupId, ConsensusRequest, ConsensusResponse, InMemoryIoTRouter, InMemoryRaftRouter,
    IoTConsensusNode, RaftLogEntry, RaftLogPayload, RaftNode, RaftRole, RaftRpcRequest,
    RaftRpcResponse, StateMachine,
};
use parking_lot::RwLock;
use tempfile::tempdir;

#[derive(Default)]
struct KvSm {
    map: RwLock<BTreeMap<String, String>>,
    fail_writes: AtomicBool,
    large_blob: RwLock<Option<Vec<u8>>>,
    write_calls: AtomicUsize,
}

impl KvSm {
    fn snapshot_map(&self) -> BTreeMap<String, String> {
        self.map.read().clone()
    }
}

impl StateMachine for KvSm {
    fn write(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        self.write_calls.fetch_add(1, Ordering::Relaxed);
        if self.fail_writes.load(Ordering::Relaxed) {
            return Err(IoTDBError::status(
                TSStatusCode::WriteProcessError,
                "injected state machine failure",
            ));
        }
        let s = String::from_utf8_lossy(req.as_bytes());
        if let Some((k, v)) = s.split_once('=') {
            self.map.write().insert(k.to_string(), v.to_string());
        }
        Ok(ConsensusResponse::ok(None))
    }

    fn read(&self, req: &ConsensusRequest) -> Result<ConsensusResponse> {
        let k = String::from_utf8_lossy(req.as_bytes());
        Ok(ConsensusResponse::ok(
            self.map
                .read()
                .get(k.as_ref())
                .map(|v| v.as_bytes().to_vec()),
        ))
    }

    fn take_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let json = serde_json::to_string(&*self.map.read())
            .map_err(|e| IoTDBError::status(TSStatusCode::InternalServerError, e.to_string()))?;
        fs::write(snapshot_dir.join("kv.json"), json)?;
        if let Some(ref blob) = *self.large_blob.read() {
            let sub = snapshot_dir.join("nested");
            fs::create_dir_all(&sub)?;
            fs::write(sub.join("big.bin"), blob)?;
        }
        Ok(())
    }

    fn load_snapshot(&self, snapshot_dir: &Path) -> Result<()> {
        let p = snapshot_dir.join("kv.json");
        if p.exists() {
            let raw = fs::read_to_string(&p)?;
            let loaded: BTreeMap<String, String> = serde_json::from_str(&raw).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, e.to_string())
            })?;
            *self.map.write() = loaded;
        }
        let big = snapshot_dir.join("nested").join("big.bin");
        if big.exists() {
            *self.large_blob.write() = Some(fs::read(big)?);
        }
        Ok(())
    }
}

#[test]
fn raft_prevents_same_term_double_vote_after_append_entries() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(KvSm::default());
    let n1 = Arc::new(
        RaftNode::open(
            1,
            gid,
            dir.path().join("n1"),
            members,
            sm,
            Arc::clone(&router) as _,
        )
        .unwrap(),
    );

    // Node 1 votes for candidate 2 in term 5.
    let v1 = n1
        .handle_rpc(RaftRpcRequest::RequestVote {
            term: 5,
            candidate_id: 2,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
            leader_lease_ms: 0,
        })
        .unwrap();
    assert!(matches!(
        v1,
        RaftRpcResponse::VoteReply {
            term: 5,
            vote_granted: true
        }
    ));

    // Node 1 receives an AppendEntries in the SAME term 5 (must NOT clear voted_for!).
    let ae = n1
        .handle_rpc(RaftRpcRequest::AppendEntries {
            term: 5,
            leader_id: 2,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: vec![],
            leader_commit: 0,
        })
        .unwrap();
    assert!(matches!(
        ae,
        RaftRpcResponse::AppendReply { success: true, .. }
    ));

    // Candidate 3 requests vote in SAME term 5 -> MUST be rejected (no double vote in term 5!).
    let v2 = n1
        .handle_rpc(RaftRpcRequest::RequestVote {
            term: 5,
            candidate_id: 3,
            last_log_index: 0,
            last_log_term: 0,
            pre_vote: false,
            leader_lease_ms: 0,
        })
        .unwrap();
    assert!(matches!(
        v2,
        RaftRpcResponse::VoteReply {
            term: 5,
            vote_granted: false
        }
    ));
}

#[test]
fn raft_follower_commit_and_match_index_bounded_by_last_new_entry_and_fast_backtrack() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let sm = Arc::new(KvSm::default());
    let follower = Arc::new(
        RaftNode::open(
            2,
            gid,
            dir.path().join("n2"),
            members,
            Arc::clone(&sm) as _,
            Arc::clone(&router) as _,
        )
        .unwrap(),
    );

    // Seed follower with 1 valid entry (idx=1, term=1) and 3 uncommitted stale entries (idx=2..=4, term=1).
    let r = follower
        .handle_rpc(RaftRpcRequest::AppendEntries {
            term: 1,
            leader_id: 1,
            prev_log_index: 0,
            prev_log_term: 0,
            entries: (1..=4)
                .map(|i| RaftLogEntry {
                    index: i,
                    term: 1,
                    payload: RaftLogPayload::Command(format!("stale_{i}=bad").into_bytes()),
                })
                .collect(),
            leader_commit: 0,
        })
        .unwrap();
    assert!(matches!(
        r,
        RaftRpcResponse::AppendReply {
            success: true,
            match_index: 4,
            ..
        }
    ));

    // New leader in term 2 sends empty heartbeat with prev_log_index=1, leader_commit=4.
    // Follower MUST bound commit_index and match_index to `prev_log_index + entries.len() == 1`
    // and NOT apply unverified entries 2..=4!
    let hb = follower
        .handle_rpc(RaftRpcRequest::AppendEntries {
            term: 2,
            leader_id: 3,
            prev_log_index: 1,
            prev_log_term: 1,
            entries: vec![],
            leader_commit: 4,
        })
        .unwrap();
    assert!(matches!(
        hb,
        RaftRpcResponse::AppendReply {
            success: true,
            match_index: 1,
            ..
        }
    ));
    assert_eq!(follower.commit_index(), 1);
    assert!(sm.snapshot_map().contains_key("stale_1"));
    assert!(!sm.snapshot_map().contains_key("stale_2"));

    // Fast backtracking: leader probes prev_log_index=4 with term=2 -> follower replies with
    // conflict_term=Some(1), conflict_index=Some(1).
    let mismatch = follower
        .handle_rpc(RaftRpcRequest::AppendEntries {
            term: 2,
            leader_id: 3,
            prev_log_index: 4,
            prev_log_term: 2,
            entries: vec![],
            leader_commit: 1,
        })
        .unwrap();
    match mismatch {
        RaftRpcResponse::AppendReply {
            success: false,
            conflict_term,
            conflict_index,
            ..
        } => {
            assert_eq!(conflict_term, Some(1));
            assert_eq!(conflict_index, Some(1));
        }
        other => panic!("expected fast-backtrack AppendReply, got {other:?}"),
    }
}

#[test]
fn raft_pre_vote_prevents_partitioned_term_disruption_and_confirms_readindex() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let mut nodes = BTreeMap::new();
    for &id in &members {
        let sm = Arc::new(KvSm::default());
        let n = Arc::new(
            RaftNode::open(
                id,
                gid,
                dir.path().join(format!("n{id}")),
                members.clone(),
                sm,
                Arc::clone(&router) as _,
            )
            .unwrap(),
        );
        router.register(Arc::clone(&n));
        nodes.insert(id, n);
    }

    assert!(nodes[&1].campaign().unwrap());
    let term_before = nodes[&1].current_term();
    nodes[&1].replicate_all().unwrap();
    // Leader ReadIndex confirmation succeeds while quorum is healthy.
    assert!(nodes[&1].confirm_leadership().is_ok());

    // Isolate follower 3: Pre-Vote fails and does NOT bump follower 3's term!
    router.isolate(3);
    assert!(!nodes[&3]
        .campaign_with_pre_vote(Duration::from_secs(5))
        .unwrap());
    assert_eq!(nodes[&3].current_term(), term_before);

    // Even when healed immediately while leader 1 is sending heartbeats, Pre-Vote respects
    // leader lease and does NOT disrupt leader 1!
    router.heal(3);
    assert!(!nodes[&3]
        .campaign_with_pre_vote(Duration::from_secs(5))
        .unwrap());
    assert_eq!(nodes[&1].role(), RaftRole::Leader);
    assert_eq!(nodes[&1].current_term(), term_before);

    // Partition old leader 1: ReadIndex confirmation MUST fail (never serve stale leader reads!).
    router.isolate(1);
    assert!(nodes[&1].confirm_leadership().is_err());
}

#[test]
fn raft_install_snapshot_rejects_path_traversal_and_streams_large_chunks() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::config_region(0);
    let members: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryRaftRouter::new();
    let mut sms = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    for &id in &members {
        let sm = Arc::new(KvSm::default());
        let n = Arc::new(
            RaftNode::open(
                id,
                gid,
                dir.path().join(format!("n{id}")),
                members.clone(),
                Arc::clone(&sm) as _,
                Arc::clone(&router) as _,
            )
            .unwrap(),
        );
        router.register(Arc::clone(&n));
        sms.insert(id, sm);
        nodes.insert(id, n);
    }

    // 1. Path traversal inside InstallSnapshot must be rejected.
    let mut evil = BTreeMap::new();
    evil.insert("../escape.txt".to_string(), b"pwned".to_vec());
    let res = nodes[&2].handle_rpc(RaftRpcRequest::InstallSnapshot {
        term: 10,
        leader_id: 1,
        last_included_index: 5,
        last_included_term: 10,
        members: members.clone(),
        files: evil,
    });
    assert!(res.is_err(), "path traversal in InstallSnapshot must error");
    assert!(!dir.path().join("escape.txt").exists());

    // 2. Large (>4 MiB) nested snapshot triggers chunked InstallSnapshotChunk streaming!
    assert!(nodes[&1].campaign().unwrap());
    router.isolate(3);
    let big_payload = vec![0xABu8; 5 * 1024 * 1024]; // 5 MiB -> 3 chunks of 2 MiB + 2 MiB + 1 MiB
    *sms[&1].large_blob.write() = Some(big_payload.clone());
    for i in 0..5 {
        nodes[&1]
            .propose(ConsensusRequest::new(format!("k{i}=v{i}").into_bytes()))
            .unwrap();
    }
    let snap_idx = nodes[&1].trigger_snapshot().unwrap();
    assert!(snap_idx >= 5);
    router.heal(3);
    nodes[&1].replicate_all().unwrap();
    assert_eq!(sms[&3].snapshot_map(), sms[&1].snapshot_map());
    assert_eq!(sms[&3].large_blob.read().as_ref(), Some(&big_payload));
}

#[test]
fn iot_consensus_wal_first_bounded_wal_quorum_and_chunked_snapshot() {
    let dir = tempdir().unwrap();
    let gid = ConsensusGroupId::data_region(42);
    let peers: BTreeSet<i32> = [1, 2, 3].into_iter().collect();
    let router = InMemoryIoTRouter::new();

    let mut sms = BTreeMap::new();
    let mut nodes = BTreeMap::new();
    for &id in &peers {
        let sm = Arc::new(KvSm::default());
        let n = Arc::new(
            IoTConsensusNode::open(
                id,
                gid,
                dir.path().join(format!("r{id}")),
                peers.clone(),
                Arc::clone(&sm) as _,
                Arc::clone(&router) as _,
            )
            .unwrap(),
        );
        router.register(Arc::clone(&n));
        sms.insert(id, sm);
        nodes.insert(id, n);
    }

    // 1. WAL-first rollback on deterministic StateMachine failure: WAL retains 0 failed entries.
    sms[&1].fail_writes.store(true, Ordering::Relaxed);
    assert!(nodes[&1]
        .write_local_only(ConsensusRequest::new(b"bad=1".to_vec()))
        .is_err());
    assert_eq!(nodes[&1].retained_log_count(), 0);
    sms[&1].fail_writes.store(false, Ordering::Relaxed);

    // 2. Quorum write succeeds when 2/3 replicas are reachable (peer 3 isolated).
    router.isolate(3);
    nodes[&1]
        .write_quorum(ConsensusRequest::new(b"q1=ok".to_vec()))
        .unwrap();
    assert_eq!(
        sms[&2].snapshot_map().get("q1").map(String::as_str),
        Some("ok")
    );

    // 3. Quorum write FAILS when 2/3 replicas are unreachable (peers 2 & 3 isolated, RPO=0 guard).
    router.isolate(2);
    assert!(nodes[&1]
        .write_quorum(ConsensusRequest::new(b"q2=no_quorum".to_vec()))
        .is_err());
    router.heal(2);

    // 4. Bounded WAL cap: set max retained = 5, write 20 entries while peer 3 is offline,
    //    attach a >4 MiB snapshot blob, then heal peer 3 -> chunked snapshot catch-up restores all!
    nodes[&1].set_max_wal_retained_entries(5);
    let big_blob = vec![0xCDu8; 5 * 1024 * 1024];
    *sms[&1].large_blob.write() = Some(big_blob.clone());
    for i in 0..20 {
        nodes[&1]
            .write(ConsensusRequest::new(format!("b{i}={i}").into_bytes()))
            .unwrap();
    }
    assert!(
        nodes[&1].retained_log_count() <= 5,
        "WAL retention must stay bounded at <= 5, got {}",
        nodes[&1].retained_log_count()
    );

    router.heal(3);
    nodes[&1].sync_peer(3).unwrap();
    assert_eq!(sms[&3].snapshot_map(), sms[&1].snapshot_map());
    assert_eq!(sms[&3].large_blob.read().as_ref(), Some(&big_blob));
}
