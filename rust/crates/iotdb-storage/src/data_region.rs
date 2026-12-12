// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/DataRegion.java#DataRegion
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/StorageEngine.java#StorageEngine

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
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

/// Core storage region managing sequence/unsequence TsFiles, active MemTables, WAL,
/// `.mods2` deletions, flush, and crash recovery (`DataRegion.java`).
pub struct DataRegion {
    config: DataRegionConfig,
    partition_calc: TimePartitionCalculator,
    tsfile_manager: TsFileManager,
    /// Per-partition active sequence MemTable.
    active_seq_memtables: BTreeMap<i64, PrimitiveMemTable>,
    /// Per-partition active unsequence MemTable.
    active_unseq_memtables: BTreeMap<i64, PrimitiveMemTable>,
    /// Last flushed timestamp per `(time_partition, DeviceID)` for seq vs unseq classification.
    last_flush_time: HashMap<(i64, DeviceID), i64>,
    wal_node: Option<WALNode>,
    compression_ratio: Option<CompressionRatio>,
    next_file_version: i64,
    next_memtable_id: i64,
    ttl_lower_bound: Option<i64>,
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

        if wal_dir.exists() {
            let recovered = recover_wal_dir(&wal_dir)?;
            for &mid in recovered.active_memtables.keys() {
                max_mid = max_mid.max(mid);
            }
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
            Some(WALNode::open(wal_cfg)?)
        };

        let compression_ratio = if config.read_only {
            None
        } else {
            let cr_dir = config.datanode_dir.join("system").join("compression_ratio");
            Some(CompressionRatio::open(cr_dir)?)
        };

        Ok(Self {
            config,
            partition_calc,
            tsfile_manager,
            active_seq_memtables,
            active_unseq_memtables,
            last_flush_time,
            wal_node,
            compression_ratio,
            next_file_version: max_file_version + 1,
            next_memtable_id: max_mid + 1,
            ttl_lower_bound: None,
        })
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

    /// Returns total estimated bytes currently buffered in active seq + unseq MemTables.
    pub fn memtable_bytes(&self) -> u64 {
        self.active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .map(|mt| mt.mem_size() as u64)
            .sum()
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

    fn delete_data(&mut self, del: &DeleteDataNode) -> Result<()> {
        if let Some(ref wal) = self.wal_node {
            let wrap = WritePlanNode::DeleteData(del.clone());
            wal.log(self.next_memtable_id, &wrap)?;
        }
        for mt in self
            .active_seq_memtables
            .values_mut()
            .chain(self.active_unseq_memtables.values_mut())
        {
            mt.delete(del)?;
        }
        let entries: Vec<ModEntry> = del
            .paths
            .iter()
            .map(|p| ModEntry::TreeDeletion {
                path_pattern: p.clone(),
                time_range: TimeRange::new(del.start_time, del.end_time),
            })
            .collect();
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
        let seq_parts: Vec<i64> = self.active_seq_memtables.keys().copied().collect();
        let unseq_parts: Vec<i64> = self.active_unseq_memtables.keys().copied().collect();
        let mut flushed = 0;
        for p in seq_parts {
            if self.flush_partition(p, true)? {
                flushed += 1;
            }
        }
        for p in unseq_parts {
            if self.flush_partition(p, false)? {
                flushed += 1;
            }
        }
        if let Some(ref wal) = self.wal_node {
            let _ = wal.delete_outdated_files();
        }
        Ok(flushed)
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
            return Ok(false);
        }

        let dir = region_space_dir(
            &self.config.datanode_dir,
            is_seq,
            &self.config.database,
            &self.config.region_id,
        )
        .join(partition_id.to_string());
        fs::create_dir_all(&dir)?;

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let version = self.next_file_version;
        self.next_file_version += 1;
        let tsfile_path = dir.join(TsFileName::new(now_ms, version, 0, 0).to_tsfile_name());

        let mut writer = TsFileIOWriter::new(&tsfile_path)?;
        let mut resource = TsFileResource::new(&tsfile_path, is_seq);
        let stats = MemTableFlushTask::flush(&mt, &mut writer, &mut resource)?;
        let tsfile_bytes = writer.end_file()?;
        resource.status = TsFileResourceStatus::Normal;
        resource.serialize_to_file()?;

        if is_seq {
            for (dev, &(_, end_t)) in &resource.time_index.devices {
                let entry = self
                    .last_flush_time
                    .entry((partition_id, dev.clone()))
                    .or_insert(i64::MIN);
                if end_t > *entry {
                    *entry = end_t;
                }
            }
        }

        if let Some(ref cr) = self.compression_ratio {
            cr.update_ratio(
                stats.mem_size as u64,
                tsfile_bytes.len() as u64,
                &self.config.region_id,
            )?;
        }
        if let Some(ref wal) = self.wal_node {
            wal.on_memtable_flushed(mt.memtable_id())?;
        }
        self.next_memtable_id += 1;
        self.tsfile_manager.add(partition_id, resource);
        Ok(true)
    }

    /// Queries a single `(device, measurement)` series across all TsFiles and MemTables in this region.
    pub fn query_series(
        &self,
        device: &DeviceID,
        measurement: &str,
        time_filter: Option<&Filter>,
    ) -> Result<Vec<(i64, TsValue)>> {
        let memtables: Vec<&PrimitiveMemTable> = self
            .active_seq_memtables
            .values()
            .chain(self.active_unseq_memtables.values())
            .collect();
        let source = QueryDataSource::new(
            self.tsfile_manager.all_sequence_files(),
            self.tsfile_manager.all_unsequence_files(),
            memtables,
        )
        .with_ttl_lower_bound(self.ttl_lower_bound);
        SeriesScan::scan_series(&source, device, measurement, time_filter)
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

    /// Runs one inner-space compaction pass across all time partitions that have at least
    /// `min_file_num` sequence or unsequence TsFiles, merging up to `max_file_num` files per task.
    /// Returns the number of compaction tasks executed.
    pub fn compact_inner_space(
        &mut self,
        min_file_num: usize,
        max_file_num: usize,
    ) -> Result<usize> {
        let mut completed = 0usize;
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
                    let new_res = task.execute()?;
                    self.tsfile_manager.remove_by_paths(&src_paths);
                    self.tsfile_manager.add(part, new_res);
                    completed += 1;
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

fn recover_or_load_resource(
    tsfile_path: &Path,
    is_seq: bool,
    read_only: bool,
) -> Result<Option<TsFileResource>> {
    let res_path = PathBuf::from(format!("{}.resource", tsfile_path.to_string_lossy()));
    if res_path.exists() {
        return Ok(Some(TsFileResource::deserialize_from_file(
            &res_path, is_seq,
        )?));
    }

    // Java IoTDB's TsFileProcessor pre-creates a 0-byte .tsfile before the first MemTable flush;
    // when killed prior to flush, the actual data lives in WAL and this empty stub is skipped.
    let file_len = fs::metadata(tsfile_path)?.len();
    if file_len < 12 {
        return Ok(None);
    }

    // Missing .resource (or unsealed crash TsFile): recover via RestorableTsFileIOWriter if writable,
    // or inspect via self_check in read-only mode.
    if !read_only {
        let mut restorable = RestorableTsFileIOWriter::open(tsfile_path)?;
        if restorable.can_write() {
            restorable.end_file()?;
        }
    }

    let reader = TsFileSequenceReader::open(tsfile_path)?;
    let mut resource = TsFileResource::new(tsfile_path, is_seq);
    for (dev, _) in reader.all_devices_with_is_aligned()? {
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
            let min_t = t.times.iter().copied().min().unwrap_or(0);
            let part = partition_calc.time_partition_id(min_t);
            let dev = parse_tree_device_id(&t.device_path)?;
            let is_seq = last_flush_time
                .get(&(part, dev))
                .is_none_or(|&last_t| min_t > last_t);
            let mt = get_or_create_mt(
                if is_seq { seq_mts } else { unseq_mts },
                part,
                memtable_id,
                database,
                region_id,
            );
            mt.insert_tablet(t)?;
            touched.push((part, is_seq));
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
            let mt = get_or_create_mt(seq_mts, part, memtable_id, database, region_id);
            mt.insert_relational_row(r)?;
            touched.push((part, true));
        }
        WritePlanNode::RelationalInsertTablet(t) => {
            let min_t = t.inner.times.iter().copied().min().unwrap_or(0);
            let part = partition_calc.time_partition_id(min_t);
            let mt = get_or_create_mt(seq_mts, part, memtable_id, database, region_id);
            mt.insert_relational_tablet(t)?;
            touched.push((part, true));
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
                mt.delete(del)?;
            }
        }
    }
    Ok(touched)
}

fn get_or_create_mt<'a>(
    map: &'a mut BTreeMap<i64, PrimitiveMemTable>,
    partition_id: i64,
    memtable_id: i64,
    database: &str,
    region_id: &str,
) -> &'a mut PrimitiveMemTable {
    map.entry(partition_id)
        .or_insert_with(|| PrimitiveMemTable::new(memtable_id, database, region_id))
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
