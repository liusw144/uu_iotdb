// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/flush/MemTableFlushTask.java#MemTableFlushTask
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/flush/CompressionRatio.java#CompressionRatio
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/memtable/TsFileProcessor.java#TsFileProcessor

use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_plan_serde::WritePlanNode;
use tsfile::metadata::TableSchema;
use tsfile::reader::TsValue;
use tsfile::writer::{AlignedChunkWriter, ChunkWriter, TsFileIOWriter};

use crate::memtable::{MemChunkGroup, PrimitiveMemTable};
use crate::tsfile_resource::{TsFileResource, TsFileResourceStatus};

const COMPRESS_PREFIX: &str = "Compress-";
const LEGACY_RATIO_PREFIX: &str = "Ratio-";

/// Tracks and persists MemTable-to-TsFile compression ratios (`CompressionRatio.java`).
///
/// File naming convention matches IoTDB 2.0.12:
/// - Global: `<dir>/Compress-<totalMemorySize>-<totalDiskSize>`
/// - Per-region: `<dir>/Compress-<regionMemorySize>-<regionDiskSize>.<dataRegionId>`
pub struct CompressionRatio {
    dir: PathBuf,
    inner: Mutex<CompressionRatioState>,
}

struct CompressionRatioState {
    total_memory_size: u64,
    total_disk_size: u64,
    old_global_filename: String,
    region_ratios: HashMap<String, (u64, u64)>,
}

impl CompressionRatio {
    /// Opens or restores `CompressionRatio` state from `dir`.
    pub fn open(dir: impl Into<PathBuf>) -> Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        let mut total_memory_size = 0u64;
        let mut total_disk_size = 0u64;
        let mut old_global_filename = format!("{COMPRESS_PREFIX}0-0");
        let mut region_ratios: HashMap<String, (u64, u64)> = HashMap::new();

        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let fname = entry.file_name();
            let Some(name) = fname.to_str() else {
                continue;
            };
            if let Some((mem, disk, region_opt)) = parse_ratio_filename(name) {
                match region_opt {
                    None => {
                        if disk >= total_disk_size {
                            total_memory_size = mem;
                            total_disk_size = disk;
                            old_global_filename = name.to_string();
                        }
                    }
                    Some(region_id) => {
                        let cur = region_ratios.entry(region_id).or_insert((0, 0));
                        if disk >= cur.1 {
                            *cur = (mem, disk);
                        }
                    }
                }
            }
        }

        Ok(Self {
            dir,
            inner: Mutex::new(CompressionRatioState {
                total_memory_size,
                total_disk_size,
                old_global_filename,
                region_ratios,
            }),
        })
    }

    /// Updates global and per-region compression ratio counters and persists marker files.
    pub fn update_ratio(
        &self,
        memory_size: u64,
        disk_size: u64,
        data_region_id: &str,
    ) -> Result<()> {
        let mut st = self.inner.lock().map_err(|_| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                "CompressionRatio mutex poisoned",
            )
        })?;

        let old_global = self.dir.join(&st.old_global_filename);
        st.total_memory_size = st.total_memory_size.saturating_add(memory_size);
        st.total_disk_size = st.total_disk_size.saturating_add(disk_size);
        let new_global_name = format!(
            "{COMPRESS_PREFIX}{}-{}",
            st.total_memory_size, st.total_disk_size
        );
        let new_global = self.dir.join(&new_global_name);
        persist_marker_file(&old_global, &new_global)?;
        st.old_global_filename = new_global_name;

        let cur = st
            .region_ratios
            .entry(data_region_id.to_string())
            .or_insert((0, 0));
        let old_region = self.dir.join(format!(
            "{COMPRESS_PREFIX}{}-{}.{data_region_id}",
            cur.0, cur.1
        ));
        cur.0 = cur.0.saturating_add(memory_size);
        cur.1 = cur.1.saturating_add(disk_size);
        let new_region = self.dir.join(format!(
            "{COMPRESS_PREFIX}{}-{}.{data_region_id}",
            cur.0, cur.1
        ));
        persist_marker_file(&old_region, &new_region)?;
        Ok(())
    }

    pub fn get_ratio(&self) -> f64 {
        let Ok(st) = self.inner.lock() else {
            return 1.0;
        };
        if st.total_disk_size == 0 {
            1.0
        } else {
            (st.total_memory_size as f64 / st.total_disk_size as f64).max(1.0)
        }
    }

    pub fn get_region_ratio(&self, data_region_id: &str) -> f64 {
        let Ok(st) = self.inner.lock() else {
            return 1.0;
        };
        match st.region_ratios.get(data_region_id) {
            Some(&(mem, disk)) if disk > 0 => (mem as f64 / disk as f64).max(1.0),
            _ => self.get_ratio(),
        }
    }
}

/// Parses `Compress-<mem>-<disk>[.<regionId>]` or legacy `Ratio-<mem>-<disk>[.<regionId>]`.
pub fn parse_ratio_filename(name: &str) -> Option<(u64, u64, Option<String>)> {
    let rest = name
        .strip_prefix(COMPRESS_PREFIX)
        .or_else(|| name.strip_prefix(LEGACY_RATIO_PREFIX))?;
    let (nums_part, region_opt) = match rest.split_once('.') {
        Some((nums, reg)) if !reg.is_empty() => (nums, Some(reg.to_string())),
        _ => (rest, None),
    };
    let (mem_s, disk_s) = nums_part.split_once('-')?;
    let mem = mem_s.parse::<u64>().ok()?;
    let disk = disk_s.parse::<u64>().ok()?;
    Some((mem, disk, region_opt))
}

fn persist_marker_file(old_path: &Path, new_path: &Path) -> Result<()> {
    if old_path == new_path {
        if !new_path.exists() {
            File::create(new_path)?;
        }
        return Ok(());
    }
    if old_path.exists() {
        fs::rename(old_path, new_path)?;
    } else {
        File::create(new_path)?;
    }
    Ok(())
}

/// Statistics returned by [`MemTableFlushTask::flush`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FlushStats {
    pub mem_size: usize,
    pub points_flushed: u64,
    pub chunks_flushed: usize,
}

/// Flushes a [`PrimitiveMemTable`] into an open [`TsFileIOWriter`] and updates [`TsFileResource`]
/// (`MemTableFlushTask.java`).
pub struct MemTableFlushTask;

impl MemTableFlushTask {
    pub fn flush(
        memtable: &PrimitiveMemTable,
        writer: &mut TsFileIOWriter,
        resource: &mut TsFileResource,
    ) -> Result<FlushStats> {
        let mut stats = FlushStats {
            mem_size: memtable.mem_size(),
            points_flushed: 0,
            chunks_flushed: 0,
        };

        for schema in memtable.table_schemas().values() {
            writer.add_table_schema(schema.clone());
        }

        for (device_id, group) in memtable.devices() {
            match group {
                MemChunkGroup::NonAligned(g) => {
                    let mut started = false;
                    for chunk in g.chunks().values() {
                        let snap = chunk.snapshot(&[]);
                        if snap.is_empty() {
                            continue;
                        }
                        if !started {
                            writer.start_chunk_group(device_id.clone())?;
                            started = true;
                        }
                        let mut cw = ChunkWriter::new(snap.schema.clone())?;
                        for (t, v) in &snap.points {
                            cw.write(*t, v)?;
                            resource.update_time(device_id, *t);
                            stats.points_flushed += 1;
                        }
                        if let Some(serialized) = cw.finish_chunk()? {
                            writer.write_chunk(&serialized)?;
                            stats.chunks_flushed += 1;
                        }
                    }
                    if started {
                        writer.end_chunk_group()?;
                    }
                }
                MemChunkGroup::Aligned(g) => {
                    let snap = g.chunk().snapshot(None, &[]);
                    if snap.is_empty() {
                        continue;
                    }
                    writer.start_chunk_group(device_id.clone())?;
                    let mut acw = AlignedChunkWriter::new(snap.schemas.clone())?;
                    let mut row_refs: Vec<Option<&TsValue>> =
                        Vec::with_capacity(snap.schemas.len());
                    for row in &snap.rows {
                        row_refs.clear();
                        for v_opt in &row.values {
                            if v_opt.is_some() {
                                stats.points_flushed += 1;
                            }
                            row_refs.push(v_opt.as_ref());
                        }
                        acw.write_row(row.time, &row_refs)?;
                        resource.update_time(device_id, row.time);
                    }
                    if let Some((time_chunk, value_chunks)) = acw.finish_chunks()? {
                        writer.write_aligned_chunks(&time_chunk, &value_chunks)?;
                        stats.chunks_flushed += 1 + value_chunks.len();
                    }
                    writer.end_chunk_group()?;
                }
            }
        }

        Ok(stats)
    }
}

/// Manages active MemTable writes and flushing to a single TsFile + `.resource` (`TsFileProcessor.java`).
pub struct TsFileProcessor {
    database: String,
    data_region_id: String,
    tsfile_path: PathBuf,
    active_memtable: PrimitiveMemTable,
    next_memtable_id: i64,
    writer: TsFileIOWriter,
    resource: TsFileResource,
    flushed_mem_size: u64,
    closed: bool,
}

impl TsFileProcessor {
    pub fn new(
        database: impl Into<String>,
        data_region_id: impl Into<String>,
        tsfile_path: impl Into<PathBuf>,
        is_seq: bool,
        initial_memtable_id: i64,
    ) -> Result<Self> {
        let database = database.into();
        let data_region_id = data_region_id.into();
        let tsfile_path = tsfile_path.into();
        if let Some(parent) = tsfile_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let writer = TsFileIOWriter::new(&tsfile_path)?;
        let active_memtable = PrimitiveMemTable::new(
            initial_memtable_id,
            database.clone(),
            data_region_id.clone(),
        );
        let mut resource = TsFileResource::new(tsfile_path.clone(), is_seq);
        resource.status = TsFileResourceStatus::Unclosed;
        Ok(Self {
            database,
            data_region_id,
            tsfile_path,
            active_memtable,
            next_memtable_id: initial_memtable_id + 1,
            writer,
            resource,
            flushed_mem_size: 0,
            closed: false,
        })
    }

    /// Registers a v4 `TableSchema` in the underlying TsFile metadata (for table-model flushes).
    pub fn register_table_schema(&mut self, schema: TableSchema) {
        self.writer.add_table_schema(schema);
    }

    pub fn active_memtable(&self) -> &PrimitiveMemTable {
        &self.active_memtable
    }

    pub fn resource(&self) -> &TsFileResource {
        &self.resource
    }

    pub fn tsfile_path(&self) -> &Path {
        &self.tsfile_path
    }

    pub fn apply_write_plan_node(&mut self, node: &WritePlanNode) -> Result<()> {
        if self.closed {
            return Err(IoTDBError::status(
                TSStatusCode::WriteProcessError,
                "TsFileProcessor is already closed",
            ));
        }
        self.active_memtable.apply_write_plan_node(node)
    }

    /// Flushes the current active MemTable into the TsFile and allocates a fresh active MemTable.
    pub fn flush_active_memtable(&mut self) -> Result<FlushStats> {
        if self.active_memtable.is_empty() {
            return Ok(FlushStats::default());
        }
        let stats =
            MemTableFlushTask::flush(&self.active_memtable, &mut self.writer, &mut self.resource)?;
        self.flushed_mem_size = self.flushed_mem_size.saturating_add(stats.mem_size as u64);
        let next_id = self.next_memtable_id;
        self.next_memtable_id += 1;
        self.active_memtable =
            PrimitiveMemTable::new(next_id, self.database.clone(), self.data_region_id.clone());
        Ok(stats)
    }

    /// Seals the TsFile on disk, writes `<tsfile>.resource`, optionally updates [`CompressionRatio`],
    /// and returns the finalized [`TsFileResource`].
    pub fn close(mut self, compression_ratio: Option<&CompressionRatio>) -> Result<TsFileResource> {
        if !self.closed {
            let _ = self.flush_active_memtable()?;
            let tsfile_size = self.writer.end_file_to_disk()?;
            self.resource.status = TsFileResourceStatus::Normal;
            self.resource.serialize_to_file()?;

            if let Some(cr) = compression_ratio {
                cr.update_ratio(self.flushed_mem_size, tsfile_size, &self.data_region_id)?;
            }
            self.closed = true;
        }
        Ok(self.resource)
    }
}
