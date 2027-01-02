// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/DataRegion.java#DataRegion
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/StorageEngine.java#StorageEngine

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, Result, TSStatusCode, TimePartitionCalculator};
use iotdb_plan_serde::{DeleteDataNode, WritePlanNode};
use iotdb_wal::{recover_wal_dir, WALMode, WALNode, WALNodeConfig};
use serde_json::{json, Value};
use tsfile::device_id::DeviceID;
use tsfile::filter::Filter;
use tsfile::reader::{TsFileSequenceReader, TsValue};
use tsfile::recovery::RestorableTsFileIOWriter;

use crate::flush::{CompressionRatio, MemTableFlushTask};
use crate::memtable::{parse_tree_device_id, MemChunkGroup, PrimitiveMemTable, TimeRange};
use crate::modification::{ModEntry, ModificationFile};
use crate::read::{MergeReaderPriority, PriorityMergeReader, QueryDataSource, SeriesScan};
use crate::tsfile_resource::{TsFileManager, TsFileName, TsFileResource, TsFileResourceStatus};
use tsfile::writer::TsFileIOWriter;

/// Configuration for opening a [`DataRegion`].
#[derive(Debug, Clone)]
pub struct DataRegionConfig {
    /// Root datanode directory containing `data/`, `wal/`, and `system/` subdirectories.
    pub datanode_dir: PathBuf,
    pub database: String,
    pub region_id: String,
    pub wal_mode: WALMode,
    pub memtable_size_threshold: usize,
    pub time_partition_interval: i64,
    pub time_partition_origin: i64,
    pub read_only: bool,
}

impl DataRegionConfig {
    pub fn new(
        datanode_dir: impl Into<PathBuf>,
        database: impl Into<String>,
        region_id: impl Into<String>,
    ) -> Self {
        Self {
            datanode_dir: datanode_dir.into(),
            database: database.into(),
            region_id: region_id.into(),
            wal_mode: WALMode::Sync,
            memtable_size_threshold: 16 * 1024 * 1024,
            time_partition_interval: 604_800_000,
            time_partition_origin: 0,
            read_only: false,
        }
    }
}

/// Core storage region managing sequence/unsequence TsFiles, active & immutable MemTables, WAL,
/// `.mods2` deletions, decoupled flush, and crash recovery (`DataRegion.java`).
pub struct DataRegion {
    config: DataRegionConfig,
    partition_calc: TimePartitionCalculator,
    tsfile_manager: TsFileManager,
    /// Per-partition active sequence MemTable.
    active_seq_memtables: BTreeMap<i64, PrimitiveMemTable>,
    /// Per-partition active unsequence MemTable.
    active_unseq_memtables: BTreeMap<i64, PrimitiveMemTable>,
    /// Immutable MemTables currently flushing to TsFiles outside the region write lock.
    /// Readers still scan these so foreground reads observe zero visibility gaps during flush.
    immutable_memtables: Vec<Arc<PrimitiveMemTable>>,
    /// Last flushed timestamp per `(time_partition, DeviceID)` for seq vs unseq classification.
    last_flush_time: HashMap<(i64, DeviceID), i64>,
    wal_node: Option<Arc<WALNode>>,
    /// Shared/exclusive barrier allowing multiple concurrent writers to coalesce inside
    /// `WALNode::log` off-lock (`read()`), while `prepare_flush_tasks` acquires `write()` to
    /// ensure no in-flight WAL-logged write can race a MemTable rotation.
    flush_gate: Arc<parking_lot::RwLock<()>>,
    compression_ratio: Option<CompressionRatio>,
    next_file_version: i64,
    next_memtable_id: i64,
    ttl_lower_bound: Option<i64>,
    /// Highest MemTable id already registered in the WAL checkpoint log (`on_memtable_created`).
    registered_wal_memtable_id: i64,
    /// `DELETE`s that arrived while immutable MemTables were flushing off-lock, paired with the
    /// in-flight MemTables they must be re-applied to (as `.mods2`) once their TsFile is committed.
    inflight_flush_deletes: Vec<(DeleteDataNode, Vec<Arc<PrimitiveMemTable>>)>,
    /// Source-file sets of compactions currently running off-lock.
    inflight_compactions: Vec<Vec<PathBuf>>,
    /// `DELETE`s that arrived while a compaction over the paired source set was running off-lock.
    inflight_compaction_deletes: Vec<(DeleteDataNode, Vec<PathBuf>)>,
}

/// Detached MemTable flush task that executes heavy TsFile encoding, compression, and disk I/O
/// completely outside the [`DataRegion`] write lock.
pub struct PendingFlushTask {
    pub partition_id: i64,
    pub is_seq: bool,
    pub memtable: Arc<PrimitiveMemTable>,
    pub tsfile_dir: PathBuf,
    pub tsfile_path: PathBuf,
}

/// Off-lock MVCC read snapshot of a single `(device, measurement)` series captured in microseconds
/// while holding the [`DataRegion`] mutex.
///
/// All referenced TsFiles remain pinned via an internal RAII [`crate::tsfile_resource::PinnedFilesGuard`]
/// until the snapshot is dropped, allowing all TsFile random-access disk I/O, decompression, and
/// priority merging/aggregation to execute **completely outside** the `DataRegion` mutex while
/// foreground writes, flushes, and compactions proceed concurrently.
pub struct RegionSeriesSnapshot {
    device: DeviceID,
    measurement: String,
    seq_resources: Vec<TsFileResource>,
    unseq_resources: Vec<TsFileResource>,
    mem_streams: Vec<(usize, Vec<(i64, TsValue)>)>,
    ttl_lower_bound: Option<i64>,
    reader_cache: Arc<crate::tsfile_resource::TsFileReaderCache>,
    _pin_guard: crate::tsfile_resource::PinnedFilesGuard,
}

impl RegionSeriesSnapshot {
    /// Executes an ascending scan over this snapshot off-lock, with optional early-stop `limit`.
    pub fn scan_asc(
        self,
        time_filter: Option<&Filter>,
        limit: Option<usize>,
    ) -> Result<Vec<(i64, TsValue)>> {
        let seq_refs: Vec<&TsFileResource> = self.seq_resources.iter().collect();
        let unseq_refs: Vec<&TsFileResource> = self.unseq_resources.iter().collect();
        SeriesScan::scan_series_from_parts(
            &seq_refs,
            &unseq_refs,
            self.mem_streams,
            &self.device,
            &self.measurement,
            time_filter,
            self.ttl_lower_bound,
            limit,
            Some(&self.reader_cache),
        )
    }

    /// Executes a descending (`ORDER BY TIME DESC`) scan over this snapshot off-lock,
    /// reversing in-memory MemTable streams and scanning TsFiles from newest to oldest.
    pub fn scan_desc(
        self,
        time_filter: Option<&Filter>,
        limit: Option<usize>,
    ) -> Result<Vec<(i64, TsValue)>> {
        let seq_refs: Vec<&TsFileResource> = self.seq_resources.iter().collect();
        let unseq_refs: Vec<&TsFileResource> = self.unseq_resources.iter().collect();
        let rev_mem: Vec<(usize, Vec<(i64, TsValue)>)> = self
            .mem_streams
            .into_iter()
            .map(|(idx, mut pts)| {
                pts.reverse();
                if let Some(lim) = limit {
                    pts.truncate(lim);
                }
                (idx, pts)
            })
            .collect();
        SeriesScan::scan_series_rev_from_parts(
            &seq_refs,
            &unseq_refs,
            rev_mem,
            &self.device,
            &self.measurement,
            time_filter,
            self.ttl_lower_bound,
            limit,
            Some(&self.reader_cache),
        )
    }

    /// Executes a storage-level aggregation with `ChunkMetadata::Statistics` pushdown off-lock.
    pub fn aggregate(
        self,
        data_type: tsfile::enums::TSDataType,
        op: crate::read::SeriesAggOp,
        time_filter: Option<&Filter>,
    ) -> Result<crate::read::SeriesAggResult> {
        let seq_refs: Vec<&TsFileResource> = self.seq_resources.iter().collect();
        let unseq_refs: Vec<&TsFileResource> = self.unseq_resources.iter().collect();
        SeriesScan::aggregate_series_from_parts(
            &seq_refs,
            &unseq_refs,
            self.mem_streams,
            &self.device,
            &self.measurement,
            data_type,
            op,
            time_filter,
            self.ttl_lower_bound,
            Some(&self.reader_cache),
        )
    }
}

/// Detached compaction task holding pinned source TsFiles so heavy TsFile reading, merging,
/// compression, and disk I/O execute completely outside the [`DataRegion`] write lock.
pub struct PendingCompaction {
    pub partition_id: i64,
    pub src_paths: Vec<PathBuf>,
    pub task: crate::compaction_scheduler::CompactionTask,
}

/// Result of executing a [`PendingCompaction`] off-lock, ready to be committed atomically back
/// into the owning [`DataRegion`].
pub struct CompletedCompaction {
    pub partition_id: i64,
    pub src_paths: Vec<PathBuf>,
    pub new_resource: TsFileResource,
    pub output_bytes: u64,
    pub task: crate::compaction_scheduler::CompactionTask,
}

impl PendingCompaction {
    /// Executes the compaction merge and optional IO rate-limiting completely outside any
    /// [`DataRegion`] mutex. Source TsFiles are kept intact until [`DataRegion::commit_compaction_result`]
    /// atomically swaps `TsFileManager`, eliminating concurrent reader `CannotReadTsFile` races.
    pub fn execute(
        self,
        rate_limiter: Option<&crate::compaction_scheduler::CompactionRateLimiter>,
    ) -> Result<CompletedCompaction> {
        let new_resource = self.task.execute_keep_sources()?;
        let output_bytes = fs::metadata(&new_resource.tsfile_path)
            .map(|m| m.len())
            .unwrap_or(0);
        if let Some(lim) = rate_limiter {
            lim.consume(output_bytes);
        }
        Ok(CompletedCompaction {
            partition_id: self.partition_id,
            src_paths: self.src_paths,
            new_resource,
            output_bytes,
            task: self.task,
        })
    }
}

/// Result of executing a [`PendingFlushTask`] off-lock, ready to be committed atomically back into
/// the owning [`DataRegion`].
pub struct CompletedFlush {
    pub partition_id: i64,
    pub is_seq: bool,
    pub memtable_id: i64,
    pub mem_size: u64,
    pub tsfile_size: u64,
    pub resource: TsFileResource,
    /// The exact immutable MemTable that was flushed (identity-compared on commit so sibling
    /// partitions sharing the same `memtable_id` are never evicted prematurely).
    pub memtable: Arc<PrimitiveMemTable>,
}

impl PendingFlushTask {
    /// Flushes the immutable MemTable into a sealed `.tsfile` + `.resource` on disk without
    /// holding any [`DataRegion`] lock.
    pub fn execute(self) -> Result<CompletedFlush> {
        fs::create_dir_all(&self.tsfile_dir)?;
        let mut writer = TsFileIOWriter::new(&self.tsfile_path)?;
        let mut resource = TsFileResource::new(&self.tsfile_path, self.is_seq);
        let stats = MemTableFlushTask::flush(&self.memtable, &mut writer, &mut resource)?;
        let tsfile_size = writer.end_file_to_disk()?;
        resource.status = TsFileResourceStatus::Normal;
        resource.serialize_to_file()?;
        Ok(CompletedFlush {
            partition_id: self.partition_id,
            is_seq: self.is_seq,
            memtable_id: self.memtable.memtable_id(),
            mem_size: stats.mem_size as u64,
            tsfile_size,
            resource,
            memtable: self.memtable,
        })
    }
}

impl DataRegion {
    /// Opens (and recovers) a `DataRegion` from disk:
    /// 1. Scans `data/{sequence,unsequence}/<db>/<region_id>/<partition>/` for `.tsfile`s.
    /// 2. Recovers any unsealed `.tsfile` via `RestorableTsFileIOWriter` and rebuilds missing `.resource`.
    /// 3. Replays surviving WAL entries from `wal/<db>-<region_id>/`.
    pub fn open(config: DataRegionConfig) -> Result<Self> {
        let partition_calc = TimePartitionCalculator::new(
            config.time_partition_origin,
            config.time_partition_interval,
        );
        if !config.read_only {
            let _ = crate::compaction_scheduler::recover_compaction_logs(
                &config.datanode_dir,
                &config.database,
                &config.region_id,
            )?;
        }
        let mut tsfile_manager = TsFileManager::new();
        let mut last_flush_time: HashMap<(i64, DeviceID), i64> = HashMap::new();
        let mut max_file_version = 0i64;

        for is_seq in [true, false] {
            let space_dir = region_space_dir(
                &config.datanode_dir,
                is_seq,
                &config.database,
                &config.region_id,
            );
            if !space_dir.exists() {
                continue;
            }
            for part_entry in fs::read_dir(&space_dir)? {
                let part_entry = part_entry?;
                if !part_entry.file_type()?.is_dir() {
                    continue;
                }
                let part_name = part_entry.file_name();
                let Some(part_str) = part_name.to_str() else {
                    continue;
                };
                let Ok(partition_id) = part_str.parse::<i64>() else {
                    continue;
                };
                for file_entry in fs::read_dir(part_entry.path())? {
                    let file_entry = file_entry?;
                    if !file_entry.file_type()?.is_file() {
                        continue;
                    }
                    let fname = file_entry.file_name();
                    let Some(fname_str) = fname.to_str() else {
                        continue;
                    };
                    if !fname_str.ends_with(".tsfile") {
                        continue;
                    }
                    if let Some(parsed) = TsFileName::parse(fname_str) {
                        max_file_version = max_file_version.max(parsed.version);
                    }
                    let tsfile_path = file_entry.path();
                    let Some(res) =
                        recover_or_load_resource(&tsfile_path, is_seq, config.read_only)?
                    else {
                        continue;
                    };
                    if is_seq {
                        for (dev, &(_, end_t)) in &res.time_index.devices {
                            let entry = last_flush_time
                                .entry((partition_id, dev.clone()))
                                .or_insert(i64::MIN);
                            if end_t > *entry {
                                *entry = end_t;
                            }
                        }
                    }
                    tsfile_manager.add(partition_id, res);
                }
            }
        }

        // Replay WAL entries (from wal/<db>-<region_id>/).
        let wal_dir = config
            .datanode_dir
            .join("wal")
            .join(format!("{}-{}", config.database, config.region_id));
        let mut active_seq_memtables: BTreeMap<i64, PrimitiveMemTable> = BTreeMap::new();
        let mut active_unseq_memtables: BTreeMap<i64, PrimitiveMemTable> = BTreeMap::new();
        let mut max_mid = 0i64;
        let mut legacy_replayed = false;
        let mut recovered_active_mids: Vec<i64> = Vec::new();

        if wal_dir.exists() {
            let recovered = recover_wal_dir(&wal_dir)?;
            max_mid = max_mid.max(recovered.max_memtable_id);
            for &mid in recovered.active_memtables.keys() {
                max_mid = max_mid.max(mid);
                recovered_active_mids.push(mid);
            }
            legacy_replayed = !recovered.checkpoint_aware && !recovered.entries.is_empty();
            for (mid, node) in recovered.entries {
                max_mid = max_mid.max(mid);
                apply_node_to_memtables(
                    &node,
                    &partition_calc,
                    &last_flush_time,
                    &config.database,
                    &config.region_id,
                    mid,
                    &mut active_seq_memtables,
                    &mut active_unseq_memtables,
                )?;
            }
        }

        let wal_node = if config.read_only || config.wal_mode == WALMode::Disable {
            None
        } else {
            let mut wal_cfg = WALNodeConfig::new(&wal_dir);
            wal_cfg.wal_mode = config.wal_mode;
            let node = Arc::new(WALNode::open(wal_cfg)?);
            // Retire any orphan checkpoint memtable_ids that produced no live MemTable entries
            // (e.g. crash right after CreateMemoryTable before any write, or delete-only entries).
            let mut retired_any = false;
            for mid in recovered_active_mids {
                let referenced = active_seq_memtables
                    .values()
                    .chain(active_unseq_memtables.values())
                    .any(|m| m.wal_memtable_ids().contains(&mid));
                if !referenced {
                    node.on_memtable_flushed(mid)?;
                    retired_any = true;
                }
            }
            if retired_any {
                let _ = node.delete_outdated_files();
            }
            if config.wal_mode == WALMode::Async {
                let _ = node.spawn_async_flusher(std::time::Duration::from_millis(500));
            }
            Some(node)
        };

        let compression_ratio = if config.read_only {
            None
        } else {
            let cr_dir = config.datanode_dir.join("system").join("compression_ratio");
            Some(CompressionRatio::open(cr_dir)?)
        };

        let mut region = Self {
            config,
            partition_calc,
            tsfile_manager,
            active_seq_memtables,
            active_unseq_memtables,
            immutable_memtables: Vec::new(),
            last_flush_time,
            wal_node,
            flush_gate: Arc::new(parking_lot::RwLock::new(())),
            compression_ratio,
            next_file_version: max_file_version + 1,
            next_memtable_id: max_mid + 1,
            ttl_lower_bound: None,
            registered_wal_memtable_id: max_mid,
            inflight_flush_deletes: Vec::new(),
            inflight_compactions: Vec::new(),
            inflight_compaction_deletes: Vec::new(),
        };
        if legacy_replayed && !region.config.read_only {
            // Legacy WAL (no MemTable-create checkpoint records): persist replayed data into TsFiles
            // immediately so the new checkpoint-based WAL GC can never drop the only copy.
            region.sync_flush()?;
        }
        Ok(region)
    }

    pub fn database(&self) -> &str {
        &self.config.database
    }

    pub fn region_id(&self) -> &str {
        &self.config.region_id
    }

    pub fn set_ttl_lower_bound(&mut self, ttl_lower_bound: Option<i64>) {
        self.ttl_lower_bound = ttl_lower_bound;
    }

    pub fn tsfile_manager(&self) -> &TsFileManager {
        &self.tsfile_manager
    }

    pub fn tsfile_manager_mut(&mut self) -> &mut TsFileManager {
        &mut self.tsfile_manager
    }

    /// Returns total estimated bytes currently buffered in active + immutable MemTables.
    pub fn memtable_bytes(&self) -> u64 {
        self.active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
            .map(|mt| mt.mem_size() as u64)
            .sum()
    }

    /// Number of immutable MemTables currently in-flight for background/off-lock flushing.
    pub fn immutable_memtable_count(&self) -> usize {
        self.immutable_memtables.len()
    }

    /// Exposes the underlying [`WALNode`] for group-commit observability/testing.
    pub fn wal_node(&self) -> Option<&WALNode> {
        self.wal_node.as_deref()
    }

    /// Returns the shared flush barrier coordinating off-lock WAL group commits with MemTable rotation.
    pub fn flush_gate(&self) -> Arc<parking_lot::RwLock<()>> {
        Arc::clone(&self.flush_gate)
    }

    /// Executes a write through **off-lock WAL group commit** (`DataRegion` mutex is NOT held
    /// across `wal.log()` `fdatasync`), allowing concurrent writers on the same `DataRegion` to
    /// coalesce into shared WAL sync batches while remaining strictly serialized against flushes
    /// via `flush_gate`.
    pub fn write_with_group_commit(
        region: &parking_lot::Mutex<Self>,
        node: &WritePlanNode,
    ) -> Result<()> {
        if matches!(node, WritePlanNode::DeleteData(_)) {
            return region.lock().write(node);
        }
        let (flush_gate, wal_opt) = {
            let guard = region.lock();
            if guard.config.read_only {
                return Err(IoTDBError::status(
                    TSStatusCode::SystemReadOnly,
                    "DataRegion opened in read-only mode",
                ));
            }
            (Arc::clone(&guard.flush_gate), guard.wal_node.clone())
        };
        let Some(wal) = wal_opt else {
            return region.lock().write(node);
        };

        let _write_shared = flush_gate.read();
        let memtable_id = {
            let mut guard = region.lock();
            if guard.config.read_only {
                return Err(IoTDBError::status(
                    TSStatusCode::SystemReadOnly,
                    "DataRegion opened in read-only mode",
                ));
            }
            let mid = guard.next_memtable_id;
            guard.ensure_wal_memtable_registered(mid)?;
            mid
        };

        // Release `DataRegion` mutex across WAL group-commit I/O so concurrent threads coalesce!
        wal.log(memtable_id, node)?;

        let mut guard = region.lock();
        let reg = &mut *guard;
        let affected_partitions = apply_node_to_memtables(
            node,
            &reg.partition_calc,
            &reg.last_flush_time,
            &reg.config.database,
            &reg.config.region_id,
            memtable_id,
            &mut reg.active_seq_memtables,
            &mut reg.active_unseq_memtables,
        )?;
        let threshold = reg.config.memtable_size_threshold;
        for (part_id, is_seq) in affected_partitions {
            let should_flush = if is_seq {
                reg.active_seq_memtables
                    .get(&part_id)
                    .is_some_and(|m| m.mem_size() >= threshold)
            } else {
                reg.active_unseq_memtables
                    .get(&part_id)
                    .is_some_and(|m| m.mem_size() >= threshold)
            };
            if should_flush {
                reg.flush_partition(part_id, is_seq)?;
            }
        }
        Ok(())
    }

    /// Executes a write or delete `WritePlanNode` through WAL -> MemTable (and `.mods2` for deletes),
    /// automatically flushing any MemTable exceeding `memtable_size_threshold`.
    pub fn write(&mut self, node: &WritePlanNode) -> Result<()> {
        if self.config.read_only {
            return Err(IoTDBError::status(
                TSStatusCode::SystemReadOnly,
                "DataRegion opened in read-only mode",
            ));
        }

        if let WritePlanNode::DeleteData(del) = node {
            return self.delete_data(del);
        }

        let memtable_id = self.next_memtable_id;
        self.ensure_wal_memtable_registered(memtable_id)?;
        if let Some(ref wal) = self.wal_node {
            wal.log(memtable_id, node)?;
        }

        let affected_partitions = apply_node_to_memtables(
            node,
            &self.partition_calc,
            &self.last_flush_time,
            &self.config.database,
            &self.config.region_id,
            memtable_id,
            &mut self.active_seq_memtables,
            &mut self.active_unseq_memtables,
        )?;

        // Check memory threshold for auto-flush.
        let threshold = self.config.memtable_size_threshold;
        for (part_id, is_seq) in affected_partitions {
            let should_flush = if is_seq {
                self.active_seq_memtables
                    .get(&part_id)
                    .is_some_and(|m| m.mem_size() >= threshold)
            } else {
                self.active_unseq_memtables
                    .get(&part_id)
                    .is_some_and(|m| m.mem_size() >= threshold)
            };
            if should_flush {
                self.flush_partition(part_id, is_seq)?;
            }
        }
        Ok(())
    }

    fn ensure_wal_memtable_registered(&mut self, memtable_id: i64) -> Result<()> {
        if memtable_id <= self.registered_wal_memtable_id {
            return Ok(());
        }
        if let Some(ref wal) = self.wal_node {
            wal.on_memtable_created(memtable_id, String::new())?;
        }
        self.registered_wal_memtable_id = memtable_id;
        Ok(())
    }

    fn delete_mod_entries(del: &DeleteDataNode) -> Vec<ModEntry> {
        del.paths
            .iter()
            .map(|p| ModEntry::TreeDeletion {
                path_pattern: p.clone(),
                time_range: TimeRange::new(del.start_time, del.end_time),
            })
            .collect()
    }

    fn delete_data(&mut self, del: &DeleteDataNode) -> Result<()> {
        let has_active =
            !self.active_seq_memtables.is_empty() || !self.active_unseq_memtables.is_empty();
        if has_active {
            let mid = self.next_memtable_id;
            self.ensure_wal_memtable_registered(mid)?;
            if let Some(ref wal) = self.wal_node {
                let wrap = WritePlanNode::DeleteData(del.clone());
                wal.log(mid, &wrap)?;
            }
            for mt in self
                .active_seq_memtables
                .values_mut()
                .chain(self.active_unseq_memtables.values_mut())
            {
                mt.record_wal_memtable_id(mid);
                mt.delete(del)?;
            }
        }
        // Immutable MemTables are being flushed off-lock and cannot be mutated: remember the delete
        // so it is re-applied (as `.mods2`) to each resulting TsFile when the flush commits.
        if !self.immutable_memtables.is_empty() {
            self.inflight_flush_deletes
                .push((del.clone(), self.immutable_memtables.clone()));
        }
        // Likewise, compactions running off-lock will register a target file that never saw this
        // delete; remember it per source-set and re-apply to the target on commit.
        for srcs in &self.inflight_compactions {
            self.inflight_compaction_deletes
                .push((del.clone(), srcs.clone()));
        }
        let entries = Self::delete_mod_entries(del);
        for res in self
            .tsfile_manager
            .all_sequence_files()
            .into_iter()
            .chain(self.tsfile_manager.all_unsequence_files())
        {
            if res.max_end_time() >= del.start_time && res.min_start_time() <= del.end_time {
                ModificationFile::for_tsfile(&res.tsfile_path).append_entries(&entries)?;
            }
        }
        Ok(())
    }

    /// Synchronously flushes all active sequence and unsequence MemTables to TsFiles + `.resource`.
    pub fn sync_flush(&mut self) -> Result<usize> {
        let tasks = self.prepare_flush_tasks();
        let mut flushed = 0usize;
        for task in tasks {
            let done = task.execute()?;
            self.commit_flush_result(done)?;
            flushed += 1;
        }
        Ok(flushed)
    }

    /// Phase 1 of 3-phase decoupled flush: atomically detaches all non-empty active MemTables
    /// into `immutable_memtables` (keeping them readable) and returns off-lock [`PendingFlushTask`]s.
    ///
    /// Callers can drop the `DataRegion` mutex while executing each task's disk I/O, then re-lock
    /// briefly to call [`Self::commit_flush_result`].
    pub fn prepare_flush_tasks(&mut self) -> Vec<PendingFlushTask> {
        let mut tasks = Vec::new();
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        let seq_parts: Vec<i64> = self.active_seq_memtables.keys().copied().collect();
        let unseq_parts: Vec<i64> = self.active_unseq_memtables.keys().copied().collect();

        for (parts, is_seq) in [(seq_parts, true), (unseq_parts, false)] {
            for partition_id in parts {
                let mt_opt = if is_seq {
                    self.active_seq_memtables.remove(&partition_id)
                } else {
                    self.active_unseq_memtables.remove(&partition_id)
                };
                let Some(mt) = mt_opt else {
                    continue;
                };
                if mt.is_empty() {
                    let _ = self.retire_unused_wal_memtable_ids(mt.wal_memtable_ids());
                    continue;
                }
                let arc_mt = Arc::new(mt);
                self.immutable_memtables.push(Arc::clone(&arc_mt));
                let tsfile_dir = region_space_dir(
                    &self.config.datanode_dir,
                    is_seq,
                    &self.config.database,
                    &self.config.region_id,
                )
                .join(partition_id.to_string());
                let version = self.next_file_version;
                self.next_file_version += 1;
                let tsfile_path =
                    tsfile_dir.join(TsFileName::new(now_ms, version, 0, 0).to_tsfile_name());
                tasks.push(PendingFlushTask {
                    partition_id,
                    is_seq,
                    memtable: arc_mt,
                    tsfile_dir,
                    tsfile_path,
                });
            }
        }
        if !tasks.is_empty() {
            // All active MemTables were detached: new writes must use a fresh MemTable id so the
            // WAL checkpoint for the in-flight generation can be retired independently.
            self.next_memtable_id += 1;
        }
        tasks
    }

    /// Phase 3 of 3-phase decoupled flush: registers the sealed TsFile, updates `last_flush_time`
    /// and WAL checkpoints, and retires the immutable MemTable.
    pub fn commit_flush_result(&mut self, done: CompletedFlush) -> Result<()> {
        if done.is_seq {
            for (dev, &(_, end_t)) in &done.resource.time_index.devices {
                let entry = self
                    .last_flush_time
                    .entry((done.partition_id, dev.clone()))
                    .or_insert(i64::MIN);
                if end_t > *entry {
                    *entry = end_t;
                }
            }
            const MAX_LAST_FLUSH_ENTRIES: usize = 200_000;
            if self.last_flush_time.len() > MAX_LAST_FLUSH_ENTRIES {
                let drop_n = self.last_flush_time.len() - (MAX_LAST_FLUSH_ENTRIES * 9 / 10);
                let mut oldest: Vec<(i64, (i64, DeviceID))> = self
                    .last_flush_time
                    .iter()
                    .map(|(k, &t)| (t, k.clone()))
                    .collect();
                oldest.sort_by_key(|(t, _)| *t);
                for (_, k) in oldest.into_iter().take(drop_n) {
                    self.last_flush_time.remove(&k);
                }
            }
        }
        if let Some(ref cr) = self.compression_ratio {
            cr.update_ratio(done.mem_size, done.tsfile_size, &self.config.region_id)?;
        }

        // Re-apply DELETEs that raced with this off-lock flush onto the freshly written TsFile.
        let mut raced: Vec<DeleteDataNode> = Vec::new();
        for (del, targets) in self.inflight_flush_deletes.iter_mut() {
            if let Some(pos) = targets.iter().position(|m| Arc::ptr_eq(m, &done.memtable)) {
                targets.remove(pos);
                if done.resource.max_end_time() >= del.start_time
                    && done.resource.min_start_time() <= del.end_time
                {
                    raced.push(del.clone());
                }
            }
        }
        self.inflight_flush_deletes
            .retain(|(_, targets)| !targets.is_empty());
        for del in &raced {
            let entries = Self::delete_mod_entries(del);
            ModificationFile::for_tsfile(&done.resource.tsfile_path).append_entries(&entries)?;
        }

        self.tsfile_manager.add(done.partition_id, done.resource);
        self.immutable_memtables
            .retain(|m| !Arc::ptr_eq(m, &done.memtable));
        self.retire_unused_wal_memtable_ids(done.memtable.wal_memtable_ids())?;
        Ok(())
    }

    fn retire_unused_wal_memtable_ids(
        &mut self,
        candidate_ids: &std::collections::BTreeSet<i64>,
    ) -> Result<()> {
        let mut retired_any = false;
        for &done_id in candidate_ids {
            let still_used = self
                .active_seq_memtables
                .values()
                .chain(self.active_unseq_memtables.values())
                .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
                .any(|m| m.wal_memtable_ids().contains(&done_id));
            if !still_used {
                if let Some(ref wal) = self.wal_node {
                    wal.on_memtable_flushed(done_id)?;
                    retired_any = true;
                }
                if done_id >= self.next_memtable_id {
                    self.next_memtable_id = done_id + 1;
                }
            }
        }
        if retired_any {
            if let Some(ref wal) = self.wal_node {
                let _ = wal.delete_outdated_files();
            }
        }
        Ok(())
    }

    fn flush_partition(&mut self, partition_id: i64, is_seq: bool) -> Result<bool> {
        let mt_opt = if is_seq {
            self.active_seq_memtables.remove(&partition_id)
        } else {
            self.active_unseq_memtables.remove(&partition_id)
        };
        let Some(mt) = mt_opt else {
            return Ok(false);
        };
        if mt.is_empty() {
            let _ = self.retire_unused_wal_memtable_ids(mt.wal_memtable_ids());
            return Ok(false);
        }
        let arc_mt = Arc::new(mt);
        self.immutable_memtables.push(Arc::clone(&arc_mt));
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let tsfile_dir = region_space_dir(
            &self.config.datanode_dir,
            is_seq,
            &self.config.database,
            &self.config.region_id,
        )
        .join(partition_id.to_string());
        let version = self.next_file_version;
        self.next_file_version += 1;
        let tsfile_path = tsfile_dir.join(TsFileName::new(now_ms, version, 0, 0).to_tsfile_name());
        let task = PendingFlushTask {
            partition_id,
            is_seq,
            memtable: arc_mt,
            tsfile_dir,
            tsfile_path,
        };
        let done = task.execute()?;
        self.commit_flush_result(done)?;
        Ok(true)
    }

    /// Captures a lightweight MVCC read snapshot for `(device, measurement)` (extracting matching
    /// MemTable points in memory and pinning candidate TsFiles) so the caller can immediately drop
    /// the `DataRegion` lock before executing disk I/O.
    pub fn snapshot_series(
        &self,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
    ) -> RegionSeriesSnapshot {
        let memtables: Vec<&PrimitiveMemTable> = self
            .active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
            .collect();
        let mem_streams = crate::read::extract_memtable_streams_asc(
            &memtables,
            device,
            measurement,
            time_filter,
            self.ttl_lower_bound,
            None,
        );

        let keep_res = |res: &&TsFileResource| -> bool {
            let Some((ds, de)) = res.time_index.device_time_range(device) else {
                return false;
            };
            if self.ttl_lower_bound.is_some_and(|ttl| de < ttl) {
                return false;
            }
            if time_filter.is_some_and(|f| !f.satisfy_start_end_time(ds, de)) {
                return false;
            }
            true
        };

        let seq_resources: Vec<TsFileResource> = self
            .tsfile_manager
            .all_sequence_files()
            .into_iter()
            .filter(keep_res)
            .cloned()
            .collect();
        let unseq_resources: Vec<TsFileResource> = self
            .tsfile_manager
            .all_unsequence_files()
            .into_iter()
            .filter(keep_res)
            .cloned()
            .collect();

        let pin_paths: Vec<PathBuf> = seq_resources
            .iter()
            .chain(unseq_resources.iter())
            .map(|r| r.tsfile_path.clone())
            .collect();
        let pin_guard = self.tsfile_manager.pin_files_with_guard(pin_paths);

        RegionSeriesSnapshot {
            device: device.clone(),
            measurement: measurement.to_string(),
            seq_resources,
            unseq_resources,
            mem_streams,
            ttl_lower_bound: self.ttl_lower_bound,
            reader_cache: Arc::clone(self.tsfile_manager.reader_cache()),
            _pin_guard: pin_guard,
        }
    }

    /// Queries a single `(device, measurement)` series across all TsFiles and MemTables in this region.
    pub fn query_series(
        &self,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
    ) -> Result<Vec<(i64, TsValue)>> {
        self.query_series_with_limit(device, measurement, time_filter, None)
    }

    /// Queries a single `(device, measurement)` series with optional early-stop `limit` pushdown.
    pub fn query_series_with_limit(
        &self,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
        limit: Option<usize>,
    ) -> Result<Vec<(i64, TsValue)>> {
        let memtables: Vec<&PrimitiveMemTable> = self
            .active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
            .collect();
        let source = QueryDataSource::new(
            self.tsfile_manager.all_sequence_files(),
            self.tsfile_manager.all_unsequence_files(),
            memtables,
        )
        .with_ttl_lower_bound(self.ttl_lower_bound)
        .with_reader_cache(Arc::clone(self.tsfile_manager.reader_cache()));
        SeriesScan::scan_series_with_limit(&source, device, measurement, time_filter, limit)
    }

    /// Queries a single `(device, measurement)` series in **descending** timestamp order
    /// (`ORDER BY TIME DESC`) with optional early-stop `limit` pushdown.
    pub fn query_series_rev_with_limit(
        &self,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
        limit: Option<usize>,
    ) -> Result<Vec<(i64, TsValue)>> {
        let memtables: Vec<&PrimitiveMemTable> = self
            .active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
            .collect();
        let source = QueryDataSource::new(
            self.tsfile_manager.all_sequence_files(),
            self.tsfile_manager.all_unsequence_files(),
            memtables,
        )
        .with_ttl_lower_bound(self.ttl_lower_bound)
        .with_reader_cache(Arc::clone(self.tsfile_manager.reader_cache()));
        SeriesScan::scan_series_rev_with_limit(&source, device, measurement, time_filter, limit)
    }

    /// Aggregates a single `(device, measurement)` series using `ChunkMetadata::Statistics`
    /// zero-decompression pushdown on clean chunks.
    pub fn aggregate_series(
        &self,
        device: &DeviceID,
        measurement: &str,
        data_type: tsfile::enums::TSDataType,
        op: crate::read::SeriesAggOp,
        time_filter: Option<&Filter>,
    ) -> Result<crate::read::SeriesAggResult> {
        let memtables: Vec<&PrimitiveMemTable> = self
            .active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
            .collect();
        let source = QueryDataSource::new(
            self.tsfile_manager.all_sequence_files(),
            self.tsfile_manager.all_unsequence_files(),
            memtables,
        )
        .with_ttl_lower_bound(self.ttl_lower_bound)
        .with_reader_cache(Arc::clone(self.tsfile_manager.reader_cache()));
        SeriesScan::aggregate_series(&source, device, measurement, data_type, op, time_filter)
    }

    /// Discovers all `(DeviceID, BTreeSet<measurement_name>)` present in this region
    /// (both flushed TsFiles and WAL-replayed/active MemTables).
    pub fn discover_all_series(&self) -> Result<BTreeMap<DeviceID, BTreeSet<String>>> {
        let mut map: BTreeMap<DeviceID, BTreeSet<String>> = BTreeMap::new();
        for res in self
            .tsfile_manager
            .all_sequence_files()
            .into_iter()
            .chain(self.tsfile_manager.all_unsequence_files())
        {
            if !res.tsfile_path.exists() {
                continue;
            }
            let reader = TsFileSequenceReader::open(&res.tsfile_path)?;
            for dev in res.time_index.devices.keys() {
                if let Ok(cm_map) = reader.read_chunk_metadata_in_device(dev) {
                    let set = map.entry(dev.clone()).or_default();
                    for meas in cm_map.keys() {
                        if !meas.is_empty() {
                            set.insert(meas.clone());
                        }
                    }
                }
            }
        }
        for mt in self
            .active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .chain(self.immutable_memtables.iter().map(|m| m.as_ref()))
        {
            for (dev, group) in mt.devices() {
                let set = map.entry(dev.clone()).or_default();
                match group {
                    MemChunkGroup::NonAligned(g) => {
                        for meas in g.chunks().keys() {
                            set.insert(meas.clone());
                        }
                    }
                    MemChunkGroup::Aligned(g) => {
                        for s in g.chunk().schemas() {
                            set.insert(s.measurement_name.clone());
                        }
                    }
                }
            }
        }
        Ok(map)
    }

    /// Phase 1 of 3-phase decoupled inner-space compaction: selects unpinned candidate files,
    /// pins them against concurrent TTL/Pipe/compaction access, and returns off-lock
    /// [`PendingCompaction`] tasks so callers can drop the `DataRegion` mutex during disk I/O.
    pub fn prepare_inner_compaction_tasks(
        &mut self,
        min_file_num: usize,
        max_file_num: usize,
    ) -> Vec<PendingCompaction> {
        let mut tasks = Vec::new();
        let partitions = self.tsfile_manager.partition_ids();
        for part in partitions {
            for is_seq in [true, false] {
                let candidates: Vec<TsFileResource> = if is_seq {
                    self.tsfile_manager.sequence_files(part).to_vec()
                } else {
                    self.tsfile_manager.unsequence_files(part).to_vec()
                }
                .into_iter()
                .filter(|r| !self.tsfile_manager.is_pinned(&r.tsfile_path))
                .collect();
                if let Some(task) =
                    crate::compaction_scheduler::CompactionSelector::select_inner_space(
                        &candidates,
                        is_seq,
                        min_file_num,
                        max_file_num,
                    )
                {
                    let src_paths: Vec<PathBuf> = task
                        .seq_files
                        .iter()
                        .chain(task.unseq_files.iter())
                        .map(|r| r.tsfile_path.clone())
                        .collect();
                    for p in &src_paths {
                        self.tsfile_manager.pin_file(p.clone());
                    }
                    self.inflight_compactions.push(src_paths.clone());
                    tasks.push(PendingCompaction {
                        partition_id: part,
                        src_paths,
                        task,
                    });
                }
            }
        }
        tasks
    }

    /// Phase 1 of 3-phase decoupled cross-space compaction: selects unpinned unsequence files
    /// and overlapping sequence files, pins them, and returns off-lock [`PendingCompaction`] tasks.
    pub fn prepare_cross_compaction_tasks(&mut self) -> Vec<PendingCompaction> {
        let mut tasks = Vec::new();
        let partitions = self.tsfile_manager.partition_ids();
        for part in partitions {
            let seq_candidates: Vec<TsFileResource> = self
                .tsfile_manager
                .sequence_files(part)
                .iter()
                .filter(|r| !self.tsfile_manager.is_pinned(&r.tsfile_path))
                .cloned()
                .collect();
            let unseq_candidates: Vec<TsFileResource> = self
                .tsfile_manager
                .unsequence_files(part)
                .iter()
                .filter(|r| !self.tsfile_manager.is_pinned(&r.tsfile_path))
                .cloned()
                .collect();

            if let Some(task) = crate::compaction_scheduler::CompactionSelector::select_cross_space(
                &seq_candidates,
                &unseq_candidates,
            ) {
                let src_paths: Vec<PathBuf> = task
                    .seq_files
                    .iter()
                    .chain(task.unseq_files.iter())
                    .map(|r| r.tsfile_path.clone())
                    .collect();
                for p in &src_paths {
                    self.tsfile_manager.pin_file(p.clone());
                }
                self.inflight_compactions.push(src_paths.clone());
                tasks.push(PendingCompaction {
                    partition_id: part,
                    src_paths,
                    task,
                });
            }
        }
        tasks
    }

    /// Phase 3 of 3-phase decoupled compaction: atomically swaps source files for the merged
    /// TsFile, releases compaction's source pins, removes `.compaction.log`, and deletes old
    /// source files immediately or defers unlinking until any concurrent MVCC readers finish.
    pub fn commit_compaction_result(&mut self, done: CompletedCompaction) {
        for p in &done.src_paths {
            self.tsfile_manager.unpin_file(p);
        }
        self.tsfile_manager.remove_by_paths(&done.src_paths);

        // Re-apply DELETEs that raced with this off-lock compaction onto the merged target so
        // deleted points can never resurrect.
        let mut raced: Vec<DeleteDataNode> = Vec::new();
        let new_res = &done.new_resource;
        self.inflight_compaction_deletes.retain(|(del, srcs)| {
            if *srcs == done.src_paths {
                if new_res.max_end_time() >= del.start_time
                    && new_res.min_start_time() <= del.end_time
                {
                    raced.push(del.clone());
                }
                false
            } else {
                true
            }
        });
        self.inflight_compactions.retain(|s| *s != done.src_paths);
        for del in &raced {
            let entries = Self::delete_mod_entries(del);
            let _ = ModificationFile::for_tsfile(&done.new_resource.tsfile_path)
                .append_entries(&entries);
        }

        self.tsfile_manager
            .add(done.partition_id, done.new_resource);
        self.tsfile_manager.delete_or_defer_files(&done.src_paths);
        // Crash safety: only retire `.compaction.log` once every source file is really gone; if a
        // reader pin deferred deletion, the log stays so restart recovery rolls forward.
        if done.src_paths.iter().all(|p| !p.exists()) {
            done.task.remove_compaction_log();
        }
    }

    /// Releases source file pins if an off-lock [`PendingCompaction::execute`] fails.
    pub fn abort_compaction(&mut self, src_paths: &[PathBuf]) {
        for p in src_paths {
            self.tsfile_manager.unpin_file(p);
        }
        self.inflight_compactions
            .retain(|s| s.as_slice() != src_paths);
        self.inflight_compaction_deletes
            .retain(|(_, s)| s.as_slice() != src_paths);
    }

    /// Runs one inner-space compaction pass across all time partitions that have at least
    /// `min_file_num` sequence or unsequence TsFiles, merging up to `max_file_num` files per task.
    /// Returns the number of compaction tasks executed.
    pub fn compact_inner_space(
        &mut self,
        min_file_num: usize,
        max_file_num: usize,
    ) -> Result<usize> {
        self.compact_inner_space_throttled(min_file_num, max_file_num, None)
    }

    /// Runs one inner-space compaction pass with optional IO bandwidth rate limiting.
    pub fn compact_inner_space_throttled(
        &mut self,
        min_file_num: usize,
        max_file_num: usize,
        rate_limiter: Option<&crate::compaction_scheduler::CompactionRateLimiter>,
    ) -> Result<usize> {
        let tasks = self.prepare_inner_compaction_tasks(min_file_num, max_file_num);
        let mut completed = 0usize;
        let mut iter = tasks.into_iter();
        while let Some(pending) = iter.next() {
            let src_paths = pending.src_paths.clone();
            match pending.execute(rate_limiter) {
                Ok(done) => {
                    self.commit_compaction_result(done);
                    completed += 1;
                }
                Err(e) => {
                    self.abort_compaction(&src_paths);
                    // Release pins of all remaining not-yet-run tasks so files are never leaked.
                    for rest in iter {
                        self.abort_compaction(&rest.src_paths);
                    }
                    return Err(e);
                }
            }
        }
        Ok(completed)
    }

    /// Runs one cross-space compaction pass across all time partitions, merging unpinned
    /// unsequence TsFiles into overlapping sequence TsFiles (with optional IO throttling).
    /// Returns the number of cross-space compaction tasks executed.
    pub fn compact_cross_space(
        &mut self,
        rate_limiter: Option<&crate::compaction_scheduler::CompactionRateLimiter>,
    ) -> Result<usize> {
        let tasks = self.prepare_cross_compaction_tasks();
        let mut completed = 0usize;
        let mut iter = tasks.into_iter();
        while let Some(pending) = iter.next() {
            let src_paths = pending.src_paths.clone();
            match pending.execute(rate_limiter) {
                Ok(done) => {
                    self.commit_compaction_result(done);
                    completed += 1;
                }
                Err(e) => {
                    self.abort_compaction(&src_paths);
                    for rest in iter {
                        self.abort_compaction(&rest.src_paths);
                    }
                    return Err(e);
                }
            }
        }
        Ok(completed)
    }

    /// Gracefully closes the WAL node (if any).
    pub fn close(&self) -> Result<()> {
        if let Some(ref wal) = self.wal_node {
            wal.close()?;
        }
        Ok(())
    }
}

fn region_space_dir(datanode_dir: &Path, is_seq: bool, database: &str, region_id: &str) -> PathBuf {
    let space = if is_seq { "sequence" } else { "unsequence" };
    datanode_dir
        .join("data")
        .join(space)
        .join(database)
        .join(region_id)
}

fn quarantine_corrupted_tsfile(tsfile_path: &Path, res_path: &Path) {
    let bad_ts = PathBuf::from(format!("{}.corrupted", tsfile_path.to_string_lossy()));
    let _ = fs::rename(tsfile_path, &bad_ts);
    if res_path.exists() {
        let bad_res = PathBuf::from(format!("{}.corrupted", res_path.to_string_lossy()));
        let _ = fs::rename(res_path, &bad_res);
    }
}

fn recover_or_load_resource(
    tsfile_path: &Path,
    is_seq: bool,
    read_only: bool,
) -> Result<Option<TsFileResource>> {
    let res_path = PathBuf::from(format!("{}.resource", tsfile_path.to_string_lossy()));
    if res_path.exists() {
        // Verify both `.resource` and the underlying `.tsfile` header/footer are readable.
        // If `.resource` is corrupted while `.tsfile` is intact, fall through and rebuild `.resource`.
        if let Ok(res) = TsFileResource::deserialize_from_file(&res_path, is_seq) {
            if TsFileSequenceReader::open(tsfile_path).is_ok() {
                return Ok(Some(res));
            }
        }
    }

    // Java IoTDB's TsFileProcessor pre-creates a 0-byte .tsfile before the first MemTable flush;
    // when killed prior to flush, the actual data lives in WAL and this empty stub is skipped.
    let file_len = fs::metadata(tsfile_path)?.len();
    if file_len < 12 {
        return Ok(None);
    }

    // Missing/corrupted .resource (or unsealed crash TsFile): recover via RestorableTsFileIOWriter
    // if writable, or inspect directly in read-only mode. If the TsFile is irreparably corrupted,
    // quarantine it so the DataNode can still boot and serve all remaining healthy files.
    if !read_only {
        match RestorableTsFileIOWriter::open(tsfile_path) {
            Ok(mut restorable) => {
                if restorable.can_write() && restorable.end_file().is_err() {
                    quarantine_corrupted_tsfile(tsfile_path, &res_path);
                    return Ok(None);
                }
            }
            Err(_) => {
                quarantine_corrupted_tsfile(tsfile_path, &res_path);
                return Ok(None);
            }
        }
    }

    let reader = match TsFileSequenceReader::open(tsfile_path) {
        Ok(r) => r,
        Err(_) => {
            if !read_only {
                quarantine_corrupted_tsfile(tsfile_path, &res_path);
            }
            return Ok(None);
        }
    };
    let mut resource = TsFileResource::new(tsfile_path, is_seq);
    let devices = match reader.all_devices_with_is_aligned() {
        Ok(d) => d,
        Err(_) => {
            if !read_only {
                quarantine_corrupted_tsfile(tsfile_path, &res_path);
            }
            return Ok(None);
        }
    };
    for (dev, _) in devices {
        if let Ok(cm_map) = reader.read_chunk_metadata_in_device(&dev) {
            for cms in cm_map.values() {
                for cm in cms {
                    resource.update_start_time(&dev, cm.statistics.start_time());
                    resource.update_end_time(&dev, cm.statistics.end_time());
                }
            }
        }
    }
    if !read_only {
        resource.serialize_to_file()?;
    }
    Ok(Some(resource))
}

#[allow(clippy::too_many_arguments)]
fn apply_node_to_memtables(
    node: &WritePlanNode,
    partition_calc: &TimePartitionCalculator,
    last_flush_time: &HashMap<(i64, DeviceID), i64>,
    database: &str,
    region_id: &str,
    memtable_id: i64,
    seq_mts: &mut BTreeMap<i64, PrimitiveMemTable>,
    unseq_mts: &mut BTreeMap<i64, PrimitiveMemTable>,
) -> Result<Vec<(i64, bool)>> {
    let mut touched = Vec::new();
    match node {
        WritePlanNode::InsertRow(r) => {
            let part = partition_calc.time_partition_id(r.time);
            let dev = parse_tree_device_id(&r.device_path)?;
            let is_seq = last_flush_time
                .get(&(part, dev))
                .is_none_or(|&last_t| r.time > last_t);
            let mt = get_or_create_mt(
                if is_seq { seq_mts } else { unseq_mts },
                part,
                memtable_id,
                database,
                region_id,
            );
            mt.insert_row(r)?;
            touched.push((part, is_seq));
        }
        WritePlanNode::InsertTablet(t) => {
            if t.times.is_empty() {
                return Ok(touched);
            }
            let dev = parse_tree_device_id(&t.device_path)?;
            let mut groups: BTreeMap<(i64, bool), Vec<usize>> = BTreeMap::new();
            for (idx, &ts) in t.times.iter().enumerate() {
                let part = partition_calc.time_partition_id(ts);
                let is_seq = last_flush_time
                    .get(&(part, dev.clone()))
                    .is_none_or(|&last_t| ts > last_t);
                groups.entry((part, is_seq)).or_default().push(idx);
            }
            if groups.len() == 1 {
                let ((part, is_seq), _) = groups.into_iter().next().unwrap();
                let mt = get_or_create_mt(
                    if is_seq { seq_mts } else { unseq_mts },
                    part,
                    memtable_id,
                    database,
                    region_id,
                );
                mt.insert_tablet(t)?;
                touched.push((part, is_seq));
            } else {
                for ((part, is_seq), indices) in groups {
                    let sub_times: Vec<i64> = indices.iter().map(|&i| t.times[i]).collect();
                    let sub_cols: Vec<Vec<Option<TsValue>>> = t
                        .columns
                        .iter()
                        .map(|col| indices.iter().map(|&i| col[i].clone()).collect())
                        .collect();
                    let sub = iotdb_plan_serde::InsertTabletNode {
                        plan_node_id: t.plan_node_id.clone(),
                        search_index: t.search_index,
                        device_path: t.device_path.clone(),
                        is_aligned: t.is_aligned,
                        schemas: t.schemas.clone(),
                        times: sub_times,
                        columns: sub_cols,
                    };
                    let mt = get_or_create_mt(
                        if is_seq { seq_mts } else { unseq_mts },
                        part,
                        memtable_id,
                        database,
                        region_id,
                    );
                    mt.insert_tablet(&sub)?;
                    touched.push((part, is_seq));
                }
            }
        }
        WritePlanNode::InsertRows(rs) => {
            for r in &rs.rows {
                let sub = WritePlanNode::InsertRow(r.clone());
                touched.extend(apply_node_to_memtables(
                    &sub,
                    partition_calc,
                    last_flush_time,
                    database,
                    region_id,
                    memtable_id,
                    seq_mts,
                    unseq_mts,
                )?);
            }
        }
        WritePlanNode::RelationalInsertRow(r) => {
            let part = partition_calc.time_partition_id(r.inner.time);
            let dev = relational_row_device_id(r)?;
            let is_seq = last_flush_time
                .get(&(part, dev))
                .is_none_or(|&last_t| r.inner.time > last_t);
            let mt = get_or_create_mt(
                if is_seq { seq_mts } else { unseq_mts },
                part,
                memtable_id,
                database,
                region_id,
            );
            mt.insert_relational_row(r)?;
            touched.push((part, is_seq));
        }
        WritePlanNode::RelationalInsertTablet(t) => {
            if t.inner.times.is_empty() {
                return Ok(touched);
            }
            let table_name = t.inner.device_path.to_ascii_lowercase();
            let tag_indices: Vec<usize> = t
                .column_categories
                .iter()
                .enumerate()
                .filter_map(|(i, &c)| {
                    (c == iotdb_plan_serde::TsTableColumnCategory::Tag).then_some(i)
                })
                .collect();
            let mut groups: BTreeMap<(i64, bool), Vec<usize>> = BTreeMap::new();
            for (row_idx, &ts) in t.inner.times.iter().enumerate() {
                let part = partition_calc.time_partition_id(ts);
                let mut segs = Vec::with_capacity(1 + tag_indices.len());
                segs.push(Some(table_name.clone()));
                for &ti in &tag_indices {
                    segs.push(ts_val_to_tag_opt(&t.inner.columns[ti][row_idx]));
                }
                let dev = DeviceID::StringArray(
                    tsfile::device_id::StringArrayDeviceID::from_segments(segs)?,
                );
                let is_seq = last_flush_time
                    .get(&(part, dev))
                    .is_none_or(|&last_t| ts > last_t);
                groups.entry((part, is_seq)).or_default().push(row_idx);
            }
            if groups.len() == 1 {
                let ((part, is_seq), _) = groups.into_iter().next().unwrap();
                let mt = get_or_create_mt(
                    if is_seq { seq_mts } else { unseq_mts },
                    part,
                    memtable_id,
                    database,
                    region_id,
                );
                mt.insert_relational_tablet(t)?;
                touched.push((part, is_seq));
            } else {
                for ((part, is_seq), indices) in groups {
                    let sub_times: Vec<i64> = indices.iter().map(|&i| t.inner.times[i]).collect();
                    let sub_cols: Vec<Vec<Option<TsValue>>> = t
                        .inner
                        .columns
                        .iter()
                        .map(|col| indices.iter().map(|&i| col[i].clone()).collect())
                        .collect();
                    let sub = iotdb_plan_serde::RelationalInsertTabletNode {
                        inner: iotdb_plan_serde::InsertTabletNode {
                            plan_node_id: t.inner.plan_node_id.clone(),
                            search_index: t.inner.search_index,
                            device_path: t.inner.device_path.clone(),
                            is_aligned: t.inner.is_aligned,
                            schemas: t.inner.schemas.clone(),
                            times: sub_times,
                            columns: sub_cols,
                        },
                        column_categories: t.column_categories.clone(),
                    };
                    let mt = get_or_create_mt(
                        if is_seq { seq_mts } else { unseq_mts },
                        part,
                        memtable_id,
                        database,
                        region_id,
                    );
                    mt.insert_relational_tablet(&sub)?;
                    touched.push((part, is_seq));
                }
            }
        }
        WritePlanNode::RelationalInsertRows(rs) => {
            for r in &rs.rows {
                let sub = WritePlanNode::RelationalInsertRow(r.clone());
                touched.extend(apply_node_to_memtables(
                    &sub,
                    partition_calc,
                    last_flush_time,
                    database,
                    region_id,
                    memtable_id,
                    seq_mts,
                    unseq_mts,
                )?);
            }
        }
        WritePlanNode::DeleteData(del) => {
            for mt in seq_mts.values_mut().chain(unseq_mts.values_mut()) {
                mt.record_wal_memtable_id(memtable_id);
                mt.delete(del)?;
            }
        }
    }
    Ok(touched)
}

fn relational_row_device_id(r: &iotdb_plan_serde::RelationalInsertRowNode) -> Result<DeviceID> {
    let table_name = r.inner.device_path.to_ascii_lowercase();
    let mut segs = vec![Some(table_name)];
    for (i, &cat) in r.column_categories.iter().enumerate() {
        if cat == iotdb_plan_serde::TsTableColumnCategory::Tag {
            segs.push(ts_val_to_tag_opt(&r.inner.values[i]));
        }
    }
    Ok(DeviceID::StringArray(
        tsfile::device_id::StringArrayDeviceID::from_segments(segs)?,
    ))
}

fn ts_val_to_tag_opt(val: &Option<TsValue>) -> Option<String> {
    match val {
        None => None,
        Some(TsValue::String(b) | TsValue::Text(b)) => Some(b.to_string_lossy().into_owned()),
        Some(other) => Some(format!("{other:?}")),
    }
}

fn get_or_create_mt<'a>(
    map: &'a mut BTreeMap<i64, PrimitiveMemTable>,
    partition_id: i64,
    memtable_id: i64,
    database: &str,
    region_id: &str,
) -> &'a mut PrimitiveMemTable {
    let mt = map
        .entry(partition_id)
        .or_insert_with(|| PrimitiveMemTable::new(memtable_id, database, region_id));
    mt.record_wal_memtable_id(memtable_id);
    mt
}

/// Discovers all region IDs belonging to `database` under `datanode_dir` (scanning both `data/` and `wal/`)
/// and exports all surviving data into canonical JSON (`iotdb-tools storage-dump`).
pub fn dump_database_storage(datanode_dir: &Path, database: &str) -> Result<Value> {
    let mut region_ids: BTreeSet<String> = BTreeSet::new();

    for space in ["sequence", "unsequence"] {
        let db_dir = datanode_dir.join("data").join(space).join(database);
        if db_dir.exists() {
            for entry in fs::read_dir(&db_dir)? {
                let entry = entry?;
                if entry.file_type()?.is_dir() {
                    if let Some(name) = entry.file_name().to_str() {
                        region_ids.insert(name.to_string());
                    }
                }
            }
        }
    }

    let wal_root = datanode_dir.join("wal");
    let wal_prefix = format!("{database}-");
    if wal_root.exists() {
        for entry in fs::read_dir(&wal_root)? {
            let entry = entry?;
            if entry.file_type()?.is_dir() {
                if let Some(name) = entry.file_name().to_str() {
                    if let Some(rid) = name.strip_prefix(&wal_prefix) {
                        if !rid.is_empty() {
                            region_ids.insert(rid.to_string());
                        }
                    }
                }
            }
        }
    }

    let mut regions = Vec::new();
    let mut all_series: BTreeMap<DeviceID, BTreeSet<String>> = BTreeMap::new();

    for rid in &region_ids {
        let mut cfg = DataRegionConfig::new(datanode_dir, database, rid);
        cfg.read_only = true;
        cfg.wal_mode = WALMode::Disable;
        let region = DataRegion::open(cfg)?;
        for (dev, meas_set) in region.discover_all_series()? {
            all_series.entry(dev).or_default().extend(meas_set);
        }
        regions.push(region);
    }

    let mut devices_json = Vec::new();
    for (dev, meas_set) in all_series {
        let mut series_json = Vec::new();
        for meas in meas_set {
            let mut merger = PriorityMergeReader::new();
            for (r_idx, region) in regions.iter().enumerate() {
                let pts = region.query_series(&dev, &meas, None)?;
                if !pts.is_empty() {
                    merger.add_stream(MergeReaderPriority::new(r_idx as i64, 0), pts);
                }
            }
            let merged = merger.collect_all();
            if merged.is_empty() {
                continue;
            }
            let pts_json: Vec<Value> = merged
                .into_iter()
                .map(|(t, v)| json!([t, v.to_canonical_json()]))
                .collect();
            series_json.push(json!({
                "measurement": meas,
                "points": pts_json,
            }));
        }
        if !series_json.is_empty() {
            devices_json.push(json!({
                "device": dev.to_string(),
                "series": series_json,
            }));
        }
    }

    Ok(json!({
        "database": database,
        "devices": devices_json,
    }))
}
