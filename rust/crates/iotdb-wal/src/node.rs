// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/node/WALNode.java#WALNode
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/buffer/WALBuffer.java#WALBuffer
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/WALManager.java#WALManager

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_plan_serde::{serialize_to_wal, WritePlanNode};
use tsfile::compress::compress;
use tsfile::enums::CompressionType;
use tsfile::utils::io::{write_i32, write_i64, write_u8};

use crate::checkpoint::{recover_checkpoints, CheckpointManager, MemTableInfo};
use crate::format::{
    format_wal_filename, parse_wal_filename, read_wal_file, WALEntry, WALEntryType, WALFileStatus,
    WALFileVersion, WALMetaData,
};

/// WAL persistence mode (`WALMode.java`, config key `wal_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WALMode {
    Disable,
    Sync,
    Async,
}

impl WALMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "DISABLE" => Ok(Self::Disable),
            "SYNC" => Ok(Self::Sync),
            "ASYNC" => Ok(Self::Async),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown wal_mode: {other}"),
            )),
        }
    }
}

/// Configuration for a [`WALNode`].
#[derive(Debug, Clone)]
pub struct WALNodeConfig {
    pub wal_dir: PathBuf,
    pub wal_mode: WALMode,
    pub wal_buffer_size_in_byte: usize,
    pub wal_file_size_threshold_in_byte: u64,
    pub compression: CompressionType,
    /// Optional leader coalescing window in microseconds before issuing a group-commit `fsync`.
    /// `0` means the leader flushes immediately while still coalescing all writers that arrive
    /// during the in-flight `fsync`.
    pub group_commit_wait_us: u64,
    /// Maximum number of queued entries coalesced before ending the wait window early.
    pub group_commit_max_batch: usize,
}

impl WALNodeConfig {
    pub fn new(wal_dir: impl Into<PathBuf>) -> Self {
        Self {
            wal_dir: wal_dir.into(),
            wal_mode: WALMode::Async,
            wal_buffer_size_in_byte: 32 * 1024 * 1024,
            wal_file_size_threshold_in_byte: 30 * 1024 * 1024,
            compression: CompressionType::Uncompressed,
            group_commit_wait_us: 0,
            group_commit_max_batch: 64,
        }
    }
}

struct PendingEntry {
    memtable_id: i64,
    entry_type: WALEntryType,
    search_index: i64,
    encoded_bytes: Vec<u8>,
}

struct ActiveWalFile {
    version_id: u64,
    path: PathBuf,
    file: File,
    bytes_written: u64,
    metadata: WALMetaData,
    has_entries: bool,
}

/// Write-Ahead Log node with 2-phase leader/follower group-commit buffering, file rolling,
/// fsync policy, checkpointing, and expired file cleanup (`WALNode.java` + `WALBuffer.java`).
pub struct WALNode {
    config: WALNodeConfig,
    /// Short-lived lock protecting only the in-memory pending queue & group-commit sequence.
    /// Released while disk I/O (`write_all` + `sync_data`) runs so concurrent writers can
    /// enqueue into the next group-commit batch without blocking on disk I/O.
    queue: Mutex<PendingQueue>,
    commit_cv: Condvar,
    /// Serializes physical WAL file & checkpoint disk I/O.
    io: Mutex<WalIoState>,
    fsync_count: AtomicU64,
    group_commit_batches: AtomicU64,
    group_committed_entries: AtomicU64,
}

struct PendingQueue {
    pending: Vec<PendingEntry>,
    pending_bytes: usize,
    commit_seq: u64,
    synced_seq: u64,
    /// Highest commit sequence whose group-commit batch failed with an I/O error; waiters with
    /// `my_seq <= failed_upto` must observe the failure instead of a silent `Ok`.
    failed_upto: u64,
    failed_msg: String,
    flushing: bool,
    last_active_version: u64,
    closed: bool,
}

struct WalIoState {
    checkpoint_mgr: CheckpointManager,
    active_file: Option<ActiveWalFile>,
    next_version_id: u64,
}

impl WALNode {
    /// Opens or creates a `WALNode` in `config.wal_dir`.
    pub fn open(config: WALNodeConfig) -> Result<Self> {
        fs::create_dir_all(&config.wal_dir)?;
        let next_version_id = find_max_wal_version_id(&config.wal_dir)?.map_or(0, |v| v + 1);
        let checkpoint_mgr = CheckpointManager::open(
            &config.wal_dir,
            config.wal_file_size_threshold_in_byte.min(1024 * 1024),
            config.wal_mode == WALMode::Sync,
        )?;
        Ok(Self {
            config,
            queue: Mutex::new(PendingQueue {
                pending: Vec::new(),
                pending_bytes: 0,
                commit_seq: 0,
                synced_seq: 0,
                failed_upto: 0,
                failed_msg: String::new(),
                flushing: false,
                last_active_version: next_version_id,
                closed: false,
            }),
            commit_cv: Condvar::new(),
            io: Mutex::new(WalIoState {
                checkpoint_mgr,
                active_file: None,
                next_version_id,
            }),
            fsync_count: AtomicU64::new(0),
            group_commit_batches: AtomicU64::new(0),
            group_committed_entries: AtomicU64::new(0),
        })
    }

    /// Total `sync_data()` (`fsync`) syscalls issued by this `WALNode`.
    pub fn fsync_count(&self) -> u64 {
        self.fsync_count.load(Ordering::Relaxed)
    }

    /// Total group-commit flush batches written to disk.
    pub fn group_commit_batches(&self) -> u64 {
        self.group_commit_batches.load(Ordering::Relaxed)
    }

    /// Total WAL entries durably committed across all group-commit batches.
    pub fn group_committed_entries(&self) -> u64 {
        self.group_committed_entries.load(Ordering::Relaxed)
    }

    /// Logs a single write `PlanNode`.
    /// - `WALMode::Disable`: no-op.
    /// - `WALMode::Sync`: participates in 2-phase leader/follower group commit (coalescing concurrent
    ///   writers into a single `fsync`).
    /// - `WALMode::Async`: appends to group-commit buffer; flushes when buffer threshold is reached.
    pub fn log(&self, memtable_id: i64, node: &WritePlanNode) -> Result<u64> {
        self.log_batch(&[(memtable_id, node)])
    }

    /// Group-commits a batch of `(memtable_id, WritePlanNode)` entries.
    pub fn log_batch(&self, batch: &[(i64, &WritePlanNode)]) -> Result<u64> {
        if self.config.wal_mode == WALMode::Disable || batch.is_empty() {
            return Ok(0);
        }
        // Serialize completely outside any mutex.
        let mut encoded_batch = Vec::with_capacity(batch.len());
        let mut added_bytes = 0usize;
        for &(memtable_id, node) in batch {
            let entry_type = WALEntryType::from_plan_node(node);
            let mut raw = Vec::new();
            write_u8(entry_type.code() as u8, &mut raw)?;
            write_i64(memtable_id, &mut raw)?;
            serialize_to_wal(node, &mut raw)?;
            added_bytes += raw.len();
            encoded_batch.push(PendingEntry {
                memtable_id,
                entry_type,
                search_index: extract_search_index(node),
                encoded_bytes: raw,
            });
        }

        let mut q = self
            .queue
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALNode queue poisoned"))?;
        if q.closed {
            return Err(IoTDBError::status(
                TSStatusCode::WalError,
                "WALNode is already closed",
            ));
        }

        q.pending.extend(encoded_batch);
        q.pending_bytes += added_bytes;
        q.commit_seq += 1;
        let my_seq = q.commit_seq;

        if self.config.wal_mode == WALMode::Async {
            if q.pending_bytes < self.config.wal_buffer_size_in_byte {
                return Ok(q.last_active_version);
            }
            let pending = std::mem::take(&mut q.pending);
            let pending_bytes = q.pending_bytes;
            q.pending_bytes = 0;
            drop(q);
            let ver = self.write_batch_to_io(pending, pending_bytes, false)?;
            if let Ok(mut q2) = self.queue.lock() {
                q2.last_active_version = ver;
            }
            return Ok(ver);
        }

        // WALMode::Sync — 2-phase leader/follower group commit.
        loop {
            if q.synced_seq >= my_seq {
                return Ok(q.last_active_version);
            }
            if q.failed_upto >= my_seq {
                return Err(IoTDBError::status(
                    TSStatusCode::WalError,
                    format!("WAL group commit failed for this write: {}", q.failed_msg),
                ));
            }
            if q.flushing {
                q = self.commit_cv.wait(q).map_err(|_| {
                    IoTDBError::status(TSStatusCode::WalError, "WALNode condvar poisoned")
                })?;
                continue;
            }

            // Elected as group-commit leader.
            q.flushing = true;
            if self.config.group_commit_wait_us > 0
                && q.pending.len() < self.config.group_commit_max_batch
            {
                let (guard, _) = self
                    .commit_cv
                    .wait_timeout(q, Duration::from_micros(self.config.group_commit_wait_us))
                    .map_err(|_| {
                        IoTDBError::status(TSStatusCode::WalError, "WALNode condvar poisoned")
                    })?;
                q = guard;
            }

            let pending = std::mem::take(&mut q.pending);
            let pending_bytes = q.pending_bytes;
            q.pending_bytes = 0;
            let target_seq = q.commit_seq;
            // Release queue lock before disk I/O so concurrent writers enqueue into the next batch.
            drop(q);

            let io_res = self.write_batch_to_io(pending, pending_bytes, true);

            let mut q2 = self.queue.lock().map_err(|_| {
                IoTDBError::status(TSStatusCode::WalError, "WALNode queue poisoned")
            })?;
            q2.flushing = false;
            match io_res {
                Ok(ver) => {
                    q2.synced_seq = q2.synced_seq.max(target_seq);
                    q2.last_active_version = ver;
                    self.commit_cv.notify_all();
                    return Ok(ver);
                }
                Err(e) => {
                    q2.failed_upto = q2.failed_upto.max(target_seq);
                    q2.failed_msg = e.to_string();
                    self.commit_cv.notify_all();
                    return Err(e);
                }
            }
        }
    }

    /// Flushes all buffered entries to disk; if `fsync` is true, calls `sync_data()`.
    pub fn flush(&self, fsync: bool) -> Result<()> {
        if self.config.wal_mode == WALMode::Disable {
            return Ok(());
        }
        let (pending, pending_bytes, target_seq) = {
            let mut q = self.queue.lock().map_err(|_| {
                IoTDBError::status(TSStatusCode::WalError, "WALNode queue poisoned")
            })?;
            while q.flushing {
                q = self.commit_cv.wait(q).map_err(|_| {
                    IoTDBError::status(TSStatusCode::WalError, "WALNode condvar poisoned")
                })?;
            }
            let p = std::mem::take(&mut q.pending);
            let pb = q.pending_bytes;
            q.pending_bytes = 0;
            (p, pb, q.commit_seq)
        };
        let ver = self.write_batch_to_io(pending, pending_bytes, fsync)?;
        if let Ok(mut q) = self.queue.lock() {
            if fsync {
                q.synced_seq = q.synced_seq.max(target_seq);
            }
            q.last_active_version = ver;
            self.commit_cv.notify_all();
        }
        Ok(())
    }

    /// Registers a newly created MemTable in the checkpoint log.
    pub fn on_memtable_created(&self, memtable_id: i64, tsfile_path: String) -> Result<()> {
        if self.config.wal_mode == WALMode::Disable {
            return Ok(());
        }
        let mut st = self
            .io
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALNode io mutex poisoned"))?;
        let first_ver = st
            .active_file
            .as_ref()
            .map_or(st.next_version_id, |f| f.version_id);
        st.checkpoint_mgr.make_create_memtable_cp(MemTableInfo {
            memtable_id,
            tsfile_path,
            first_file_version_id: first_ver,
        })
    }

    /// Marks a MemTable as flushed in the checkpoint log.
    pub fn on_memtable_flushed(&self, memtable_id: i64) -> Result<()> {
        if self.config.wal_mode == WALMode::Disable {
            return Ok(());
        }
        let mut st = self
            .io
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALNode io mutex poisoned"))?;
        st.checkpoint_mgr.make_flush_memtable_cp(memtable_id)
    }

    /// Deletes sealed `.wal` files whose `version_id` is strictly less than the earliest
    /// unflushed MemTable's `first_file_version_id` (or all sealed files if no MemTable is active).
    pub fn delete_outdated_files(&self) -> Result<usize> {
        let st = self
            .io
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALNode io mutex poisoned"))?;
        let active_ver = st.active_file.as_ref().map(|f| f.version_id);
        let min_needed = st.checkpoint_mgr.first_valid_wal_version_id();

        let mut deleted = 0;
        for entry in fs::read_dir(&self.config.wal_dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            let Some((ver, _, _)) = parse_wal_filename(name) else {
                continue;
            };
            // Never delete the currently open active WAL file.
            if active_ver == Some(ver) {
                continue;
            }
            let can_delete = match min_needed {
                Some(min_ver) => ver < min_ver,
                None => true,
            };
            if can_delete {
                fs::remove_file(entry.path())?;
                deleted += 1;
            }
        }
        let _ = st.checkpoint_mgr.delete_outdated_checkpoints();
        Ok(deleted)
    }

    /// Returns the WAL directory path.
    pub fn wal_dir(&self) -> &Path {
        &self.config.wal_dir
    }

    /// Spawns a lightweight background flusher thread for `WALMode::Async` so buffered entries
    /// are periodically written to disk instead of accumulating up to `wal_buffer_size_in_byte`.
    /// Stops cleanly as soon as [`Self::close`] is called.
    pub fn spawn_async_flusher(
        self: &Arc<Self>,
        interval: Duration,
    ) -> Option<std::thread::JoinHandle<()>> {
        if self.config.wal_mode != WALMode::Async || interval.is_zero() {
            return None;
        }
        let me = Arc::clone(self);
        std::thread::Builder::new()
            .name("iotdb-wal-async-flush".to_string())
            .spawn(move || loop {
                let should_flush = {
                    let Ok(q) = me.queue.lock() else {
                        break;
                    };
                    if q.closed {
                        break;
                    }
                    let Ok((q2, _)) = me.commit_cv.wait_timeout(q, interval) else {
                        break;
                    };
                    if q2.closed {
                        break;
                    }
                    !q2.pending.is_empty()
                };
                if should_flush {
                    let _ = me.flush(false);
                }
            })
            .ok()
    }

    /// Gracefully flushes pending entries and seals the active `.wal` file.
    pub fn close(&self) -> Result<()> {
        let (pending, pending_bytes) = {
            let mut q = self.queue.lock().map_err(|_| {
                IoTDBError::status(TSStatusCode::WalError, "WALNode queue poisoned")
            })?;
            if q.closed {
                return Ok(());
            }
            while q.flushing {
                q = self.commit_cv.wait(q).map_err(|_| {
                    IoTDBError::status(TSStatusCode::WalError, "WALNode condvar poisoned")
                })?;
            }
            q.closed = true;
            self.commit_cv.notify_all();
            let p = std::mem::take(&mut q.pending);
            let pb = q.pending_bytes;
            q.pending_bytes = 0;
            (p, pb)
        };
        if self.config.wal_mode != WALMode::Disable {
            let _ = self.write_batch_to_io(pending, pending_bytes, true)?;
            let mut st = self.io.lock().map_err(|_| {
                IoTDBError::status(TSStatusCode::WalError, "WALNode io mutex poisoned")
            })?;
            if let Some(active) = st.active_file.take() {
                seal_wal_file(active, true)?;
            }
        }
        Ok(())
    }

    fn write_batch_to_io(
        &self,
        pending: Vec<PendingEntry>,
        pending_bytes: usize,
        fsync: bool,
    ) -> Result<u64> {
        let mut st = self
            .io
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALNode io mutex poisoned"))?;
        if pending.is_empty() {
            if fsync {
                if let Some(active) = st.active_file.as_mut() {
                    active.file.sync_data()?;
                    self.fsync_count.fetch_add(1, Ordering::Relaxed);
                }
            }
            return Ok(st
                .active_file
                .as_ref()
                .map_or(st.next_version_id, |f| f.version_id));
        }

        if st.active_file.is_none() {
            let first_search_idx = pending.first().map_or(0, |e| e.search_index);
            let ver = st.next_version_id;
            st.next_version_id += 1;
            st.active_file = Some(open_new_wal_file(
                &self.config.wal_dir,
                ver,
                first_search_idx,
            )?);
        }

        let entry_count = pending.len() as u64;
        let mut segment_raw = Vec::with_capacity(pending_bytes);
        let active = st.active_file.as_mut().expect("active file initialized");
        for entry in &pending {
            let _ = entry.entry_type;
            active.metadata.add_entry(
                entry.encoded_bytes.len() as i32,
                entry.search_index,
                entry.memtable_id,
            );
            segment_raw.extend_from_slice(&entry.encoded_bytes);
        }

        let framed = encode_segment(&segment_raw, self.config.compression)?;
        active.file.write_all(&framed)?;
        active.bytes_written += framed.len() as u64;
        active.has_entries = true;

        if fsync {
            active.file.sync_data()?;
            self.fsync_count.fetch_add(1, Ordering::Relaxed);
        }
        self.group_commit_batches.fetch_add(1, Ordering::Relaxed);
        self.group_committed_entries
            .fetch_add(entry_count, Ordering::Relaxed);

        let ver = active.version_id;
        // Roll file if size threshold is reached.
        if active.bytes_written >= self.config.wal_file_size_threshold_in_byte {
            let finished = st.active_file.take().expect("active file present");
            seal_wal_file(finished, fsync)?;
        }
        Ok(ver)
    }
}

fn open_new_wal_file(wal_dir: &Path, version_id: u64, search_index: i64) -> Result<ActiveWalFile> {
    let status = if search_index > 0 {
        WALFileStatus::ContainsSearchIndex
    } else {
        WALFileStatus::ContainsNoneSearchIndex
    };
    let filename = format_wal_filename(version_id, search_index.max(0), status);
    let path = wal_dir.join(filename);
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&path)?;
    let magic = WALFileVersion::V3.magic_bytes();
    file.write_all(magic)?;
    file.sync_data()?;
    // Persist the new directory entry so a crash right after creation cannot lose the file.
    let _ = iotdb_common::sync_parent_dir(&path);
    Ok(ActiveWalFile {
        version_id,
        path,
        file,
        bytes_written: magic.len() as u64,
        metadata: WALMetaData::default(),
        has_entries: false,
    })
}

fn encode_segment(raw: &[u8], compression: CompressionType) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if compression == CompressionType::Uncompressed {
        write_u8(CompressionType::Uncompressed.serialize(), &mut out)?;
        write_i32(raw.len() as i32, &mut out)?;
        out.extend_from_slice(raw);
    } else {
        let compressed = compress(compression, raw)?;
        write_u8(compression.serialize(), &mut out)?;
        write_i32(compressed.len() as i32, &mut out)?;
        write_i32(raw.len() as i32, &mut out)?;
        out.extend_from_slice(&compressed);
    }
    Ok(out)
}

fn seal_wal_file(mut active: ActiveWalFile, fsync: bool) -> Result<()> {
    if !active.has_entries {
        if fsync {
            active.file.sync_data()?;
        }
        return Ok(());
    }
    let end_marker = [WALEntryType::WalFileInfoEndMarker.code() as u8];
    let end_frame = encode_segment(&end_marker, CompressionType::Uncompressed)?;
    active.file.write_all(&end_frame)?;

    let mut meta_bytes = Vec::new();
    active
        .metadata
        .serialize(WALFileVersion::V3, &mut meta_bytes)?;
    let mut tail = Vec::with_capacity(meta_bytes.len() + 4 + 6);
    tail.extend_from_slice(&meta_bytes);
    write_i32(meta_bytes.len() as i32, &mut tail)?;
    tail.extend_from_slice(WALFileVersion::V3.magic_bytes());
    active.file.write_all(&tail)?;
    if fsync {
        active.file.sync_data()?;
    }
    let _ = &active.path;
    Ok(())
}

fn find_max_wal_version_id(wal_dir: &Path) -> Result<Option<u64>> {
    let mut max_ver: Option<u64> = None;
    for entry in fs::read_dir(wal_dir)? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str() {
            if let Some((ver, _, _)) = parse_wal_filename(name) {
                max_ver = Some(max_ver.map_or(ver, |cur| cur.max(ver)));
            }
        }
    }
    Ok(max_ver)
}

fn extract_search_index(node: &WritePlanNode) -> i64 {
    match node {
        WritePlanNode::InsertRow(n) => n.search_index,
        WritePlanNode::InsertTablet(n) => n.search_index,
        WritePlanNode::InsertRows(n) => n.search_index,
        WritePlanNode::RelationalInsertRow(n) => n.inner.search_index,
        WritePlanNode::RelationalInsertTablet(n) => n.inner.search_index,
        WritePlanNode::RelationalInsertRows(n) => n.search_index,
        WritePlanNode::DeleteData(n) => n.search_index,
    }
}

/// Result of recovering a WAL directory after a crash or restart.
#[derive(Debug)]
pub struct WALRecoveryResult {
    /// Unflushed MemTables reconstructed from `.checkpoint` files (empty if no checkpoint existed).
    pub active_memtables: BTreeMap<i64, MemTableInfo>,
    /// Highest MemTable id ever recorded in the checkpoint log (prevents id reuse after restart).
    pub max_memtable_id: i64,
    /// `true` when replay was filtered by the authoritative checkpoint log (new format); `false`
    /// for legacy WAL directories without MemTable-create checkpoint records.
    pub checkpoint_aware: bool,
    /// All replayed `(memtable_id, WritePlanNode)` entries in WAL file version order.
    /// If `active_memtables` is non-empty, only entries belonging to unflushed MemTables are included.
    pub entries: Vec<(i64, WritePlanNode)>,
    /// Number of `.wal` files scanned.
    pub wal_files_scanned: usize,
}

/// Recovers unflushed WAL entries from `wal_dir` (handles both sealed and unsealed/truncated crash files).
pub fn recover_wal_dir(wal_dir: &Path) -> Result<WALRecoveryResult> {
    if !wal_dir.exists() {
        return Ok(WALRecoveryResult {
            active_memtables: BTreeMap::new(),
            max_memtable_id: 0,
            checkpoint_aware: false,
            entries: Vec::new(),
            wal_files_scanned: 0,
        });
    }
    let (max_cp_ver, max_cp_mid, active_memtables) = recover_checkpoints(wal_dir)?;
    // Checkpoint-aware mode: once any MemTable-create checkpoint was ever recorded (`max_cp_mid > 0`),
    // the checkpoint log is authoritative, so entries of already-flushed MemTables are never replayed
    // (idempotent restart). Legacy WAL directories with no create records replay everything.
    let filter_by_checkpoint =
        !active_memtables.is_empty() || (max_cp_ver.is_some() && max_cp_mid > 0);
    let min_ver = active_memtables
        .values()
        .map(|m| m.first_file_version_id)
        .min()
        .unwrap_or(0);

    let mut wal_files: Vec<(u64, PathBuf)> = Vec::new();
    for entry in fs::read_dir(wal_dir)? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str() {
            if let Some((ver, _, _)) = parse_wal_filename(name) {
                if !filter_by_checkpoint || ver >= min_ver {
                    wal_files.push((ver, entry.path()));
                }
            }
        }
    }
    wal_files.sort_by_key(|(v, _)| *v);

    let mut entries = Vec::new();
    for (_, path) in &wal_files {
        let content = match read_wal_file(path) {
            Ok(c) => c,
            Err(_) => {
                // Quarantine irreparably corrupted WAL file so the node can still boot and
                // recover all remaining valid WAL segments and TsFiles.
                let bad = PathBuf::from(format!("{}.corrupted", path.to_string_lossy()));
                let _ = fs::rename(path, &bad);
                continue;
            }
        };
        for entry in content.entries {
            if let WALEntry::Info {
                memtable_id, node, ..
            } = entry
            {
                if !filter_by_checkpoint || active_memtables.contains_key(&memtable_id) {
                    entries.push((memtable_id, node));
                }
            }
        }
    }

    Ok(WALRecoveryResult {
        active_memtables,
        max_memtable_id: max_cp_mid,
        checkpoint_aware: filter_by_checkpoint,
        entries,
        wal_files_scanned: wal_files.len(),
    })
}

/// Manages multiple [`WALNode`]s keyed by region/node identifier (`WALManager.java`).
pub struct WALManager {
    base_dir: PathBuf,
    default_mode: WALMode,
    buffer_size: usize,
    file_size_threshold: u64,
    compression: CompressionType,
    nodes: Mutex<HashMap<String, Arc<WALNode>>>,
}

impl WALManager {
    pub fn new(
        base_dir: impl Into<PathBuf>,
        default_mode: WALMode,
        buffer_size: usize,
        file_size_threshold: u64,
        compression: CompressionType,
    ) -> Self {
        Self {
            base_dir: base_dir.into(),
            default_mode,
            buffer_size,
            file_size_threshold,
            compression,
            nodes: Mutex::new(HashMap::new()),
        }
    }

    /// Returns or opens the `WALNode` for `identifier` (e.g. `"root.sg-1"`).
    pub fn apply_for_wal_node(&self, identifier: &str) -> Result<Arc<WALNode>> {
        let mut map = self
            .nodes
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALManager mutex poisoned"))?;
        if let Some(node) = map.get(identifier) {
            return Ok(Arc::clone(node));
        }
        let cfg = WALNodeConfig {
            wal_dir: self.base_dir.join(identifier),
            wal_mode: self.default_mode,
            wal_buffer_size_in_byte: self.buffer_size,
            wal_file_size_threshold_in_byte: self.file_size_threshold,
            compression: self.compression,
            group_commit_wait_us: 0,
            group_commit_max_batch: 64,
        };
        let node = Arc::new(WALNode::open(cfg)?);
        map.insert(identifier.to_string(), Arc::clone(&node));
        Ok(node)
    }

    /// Closes all managed `WALNode`s cleanly.
    pub fn close_all(&self) -> Result<()> {
        let map = self
            .nodes
            .lock()
            .map_err(|_| IoTDBError::status(TSStatusCode::WalError, "WALManager mutex poisoned"))?;
        for node in map.values() {
            node.close()?;
        }
        Ok(())
    }
}
