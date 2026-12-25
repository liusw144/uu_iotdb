// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/tsfile/TsFileResource.java#TsFileResource
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/tsfile/TsFileResourceStatus.java#TsFileResourceStatus
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/tsfile/TsFileResourceBlockType.java#TsFileResourceBlockType
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/tsfile/TsFileManager.java#TsFileManager
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/tsfile/timeindex/{ITimeIndex,FileTimeIndex,ArrayDeviceTimeIndex,PlainDeviceTimeIndex}.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/tsfile/generator/TsFileNameGenerator.java#TsFileNameGenerator

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use serde_json::{json, Value};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::utils::io::{
    read_bool_slice, read_i16_slice, read_i32_slice, read_i64_slice, read_opt_string_slice,
    read_u8_slice, write_bool, write_i16, write_i32, write_i64, write_opt_string, write_u8,
};

pub const RESOURCE_VERSION_NUMBER: u8 = 1;
pub const RESOURCE_SUFFIX: &str = ".resource";
pub const TEMP_SUFFIX: &str = ".temp";
pub const MODS2_SUFFIX: &str = ".mods2";

pub const PLAIN_DEVICE_TIME_INDEX_TYPE: u8 = 1;
pub const FILE_TIME_INDEX_TYPE: u8 = 2;
pub const ARRAY_DEVICE_TIME_INDEX_TYPE: u8 = 3;

/// Parsed IoTDB TsFile filename: `<time>-<version>-<innerCompaction>-<crossCompaction>.tsfile`
/// (`TsFileNameGenerator.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TsFileName {
    pub time: i64,
    pub version: i64,
    pub inner_compaction_count: i32,
    pub cross_compaction_count: i32,
}

impl TsFileName {
    pub const fn new(
        time: i64,
        version: i64,
        inner_compaction_count: i32,
        cross_compaction_count: i32,
    ) -> Self {
        Self {
            time,
            version,
            inner_compaction_count,
            cross_compaction_count,
        }
    }

    /// Parses `<time>-<version>-<inner>-<cross>.tsfile` (or with `.tsfile.resource` / `.tsfile.mods2` stripped).
    pub fn parse(filename: &str) -> Option<Self> {
        let base = filename
            .strip_suffix(".tsfile.resource")
            .or_else(|| filename.strip_suffix(".tsfile.mods2"))
            .or_else(|| filename.strip_suffix(".tsfile.mods"))
            .or_else(|| filename.strip_suffix(".tsfile"))?;
        let parts: Vec<&str> = base.split('-').collect();
        if parts.len() != 4 {
            return None;
        }
        Some(Self {
            time: parts[0].parse().ok()?,
            version: parts[1].parse().ok()?,
            inner_compaction_count: parts[2].parse().ok()?,
            cross_compaction_count: parts[3].parse().ok()?,
        })
    }

    pub fn to_tsfile_name(self) -> String {
        format!(
            "{}-{}-{}-{}.tsfile",
            self.time, self.version, self.inner_compaction_count, self.cross_compaction_count
        )
    }

    pub fn to_resource_name(self) -> String {
        format!("{}{}", self.to_tsfile_name(), RESOURCE_SUFFIX)
    }
}

/// Lifecycle status of a [`TsFileResource`] (`TsFileResourceStatus.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TsFileResourceStatus {
    Normal,
    Unclosed,
    Compacting,
    CompactionCandidate,
    Deleted,
}

/// File-level coarse time index (`FileTimeIndex.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileTimeIndex {
    pub start_time: i64,
    pub end_time: i64,
}

impl Default for FileTimeIndex {
    fn default() -> Self {
        Self {
            start_time: i64::MAX,
            end_time: i64::MIN,
        }
    }
}

impl FileTimeIndex {
    pub fn update_time(&mut self, t: i64) {
        if t < self.start_time {
            self.start_time = t;
        }
        if t > self.end_time {
            self.end_time = t;
        }
    }

    pub fn is_empty(&self) -> bool {
        self.start_time == i64::MAX && self.end_time == i64::MIN
    }
}

/// Device-level time index (`ArrayDeviceTimeIndex.java`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ArrayDeviceTimeIndex {
    /// Deterministic `BTreeMap` of `DeviceID -> (start_time, end_time)`.
    pub devices: BTreeMap<DeviceID, (i64, i64)>,
}

impl ArrayDeviceTimeIndex {
    pub fn new() -> Self {
        Self {
            devices: BTreeMap::new(),
        }
    }

    pub fn update_start_time(&mut self, device: &DeviceID, time: i64) {
        let entry = self
            .devices
            .entry(device.clone())
            .or_insert((i64::MAX, i64::MIN));
        if time < entry.0 {
            entry.0 = time;
        }
    }

    pub fn update_end_time(&mut self, device: &DeviceID, time: i64) {
        let entry = self
            .devices
            .entry(device.clone())
            .or_insert((i64::MAX, i64::MIN));
        if time > entry.1 {
            entry.1 = time;
        }
    }

    pub fn update_time(&mut self, device: &DeviceID, time: i64) {
        self.update_start_time(device, time);
        self.update_end_time(device, time);
    }

    pub fn device_time_range(&self, device: &DeviceID) -> Option<(i64, i64)> {
        self.devices.get(device).copied()
    }

    pub fn min_start_time(&self) -> i64 {
        self.devices
            .values()
            .map(|(s, _)| *s)
            .min()
            .unwrap_or(i64::MAX)
    }

    pub fn max_end_time(&self) -> i64 {
        self.devices
            .values()
            .map(|(_, e)| *e)
            .max()
            .unwrap_or(i64::MIN)
    }

    pub fn is_empty(&self) -> bool {
        self.devices.is_empty()
    }

    pub fn to_file_time_index(&self) -> FileTimeIndex {
        FileTimeIndex {
            start_time: self.min_start_time(),
            end_time: self.max_end_time(),
        }
    }

    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        write_u8(ARRAY_DEVICE_TIME_INDEX_TYPE, out)?;
        let device_num = self.devices.len() as i32;
        write_i32(device_num, out)?;
        // First write (startTime, endTime) pairs indexed 0..device_num.
        for &(start, end) in self.devices.values() {
            write_i64(start, out)?;
            write_i64(end, out)?;
        }
        // Then write (DeviceID, index) pairs.
        for (idx, device) in self.devices.keys().enumerate() {
            device.serialize(out)?;
            write_i32(idx as i32, out)?;
        }
        Ok(())
    }

    pub fn deserialize_array(cursor: &mut &[u8]) -> Result<Self> {
        let device_num = read_i32_slice(cursor)?;
        if device_num < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("negative deviceNum in ArrayDeviceTimeIndex: {device_num}"),
            ));
        }
        let n = device_num as usize;
        let mut ranges = Vec::with_capacity(n);
        for _ in 0..n {
            let s = read_i64_slice(cursor)?;
            let e = read_i64_slice(cursor)?;
            ranges.push((s, e));
        }
        let mut devices = BTreeMap::new();
        for _ in 0..n {
            let device = DeviceID::StringArray(StringArrayDeviceID::deserialize_slice(cursor)?);
            let idx = read_i32_slice(cursor)? as usize;
            let range = ranges.get(idx).copied().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("ArrayDeviceTimeIndex index {idx} out of bounds {n}"),
                )
            })?;
            devices.insert(device, range);
        }
        Ok(Self { devices })
    }

    pub fn deserialize_plain(cursor: &mut &[u8]) -> Result<Self> {
        let device_num = read_i32_slice(cursor)?;
        if device_num < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("negative deviceNum in PlainDeviceTimeIndex: {device_num}"),
            ));
        }
        let n = device_num as usize;
        let mut ranges = Vec::with_capacity(n);
        for _ in 0..n {
            let s = read_i64_slice(cursor)?;
            let e = read_i64_slice(cursor)?;
            ranges.push((s, e));
        }
        let mut devices = BTreeMap::new();
        for _ in 0..n {
            let path = read_opt_string_slice(cursor)?.unwrap_or_default();
            let idx = read_i32_slice(cursor)? as usize;
            let range = ranges.get(idx).copied().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("PlainDeviceTimeIndex index {idx} out of bounds {n}"),
                )
            })?;
            let device = DeviceID::StringArray(StringArrayDeviceID::from_path_str(&path)?);
            devices.insert(device, range);
        }
        Ok(Self { devices })
    }
}

/// Consensus progress index serialized in `PROGRESS_INDEX` resource block (`ProgressIndexType.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProgressIndex {
    Minimum,
    IoT(BTreeMap<i32, i64>),
    Simple {
        reboot_times: i32,
        memtable_flush_order_id: i64,
    },
    Recover(BTreeMap<i32, (i32, i64)>),
    Hybrid(BTreeMap<i16, ProgressIndex>),
}

impl ProgressIndex {
    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Minimum => {
                write_i16(1, out)?;
            }
            Self::IoT(map) => {
                write_i16(2, out)?;
                write_i32(map.len() as i32, out)?;
                for (&peer_id, &search_idx) in map {
                    write_i32(peer_id, out)?;
                    write_i64(search_idx, out)?;
                }
            }
            Self::Simple {
                reboot_times,
                memtable_flush_order_id,
            } => {
                write_i16(3, out)?;
                write_i32(*reboot_times, out)?;
                write_i64(*memtable_flush_order_id, out)?;
            }
            Self::Recover(map) => {
                write_i16(4, out)?;
                write_i32(map.len() as i32, out)?;
                for (&dn_id, &(reboot, flush_id)) in map {
                    write_i32(dn_id, out)?;
                    write_i16(3, out)?;
                    write_i32(reboot, out)?;
                    write_i64(flush_id, out)?;
                }
            }
            Self::Hybrid(map) => {
                write_i16(5, out)?;
                write_i32(map.len() as i32, out)?;
                for (&k, v) in map {
                    write_i16(k, out)?;
                    v.serialize(out)?;
                }
            }
        }
        Ok(())
    }

    pub fn deserialize(cursor: &mut &[u8]) -> Result<Self> {
        let code = read_i16_slice(cursor)?;
        match code {
            1 => Ok(Self::Minimum),
            2 => {
                let n = read_i32_slice(cursor)? as usize;
                let mut map = BTreeMap::new();
                for _ in 0..n {
                    let peer = read_i32_slice(cursor)?;
                    let idx = read_i64_slice(cursor)?;
                    map.insert(peer, idx);
                }
                Ok(Self::IoT(map))
            }
            3 => {
                let reboot_times = read_i32_slice(cursor)?;
                let memtable_flush_order_id = read_i64_slice(cursor)?;
                Ok(Self::Simple {
                    reboot_times,
                    memtable_flush_order_id,
                })
            }
            4 => {
                let n = read_i32_slice(cursor)? as usize;
                let mut map = BTreeMap::new();
                for _ in 0..n {
                    let dn_id = read_i32_slice(cursor)?;
                    let sub_code = read_i16_slice(cursor)?;
                    if sub_code != 3 {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("expected SimpleProgressIndex(3) inside RecoverProgressIndex, got {sub_code}"),
                        ));
                    }
                    let reboot = read_i32_slice(cursor)?;
                    let flush_id = read_i64_slice(cursor)?;
                    map.insert(dn_id, (reboot, flush_id));
                }
                Ok(Self::Recover(map))
            }
            5 => {
                let n = read_i32_slice(cursor)? as usize;
                let mut map = BTreeMap::new();
                for _ in 0..n {
                    let k = read_i16_slice(cursor)?;
                    let v = Self::deserialize(cursor)?;
                    map.insert(k, v);
                }
                Ok(Self::Hybrid(map))
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported ProgressIndexType code: {other}"),
            )),
        }
    }
}

/// Metadata sidecar (`.tsfile.resource`) for a TsFile (`TsFileResource.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TsFileResource {
    pub tsfile_path: PathBuf,
    pub is_seq: bool,
    pub status: TsFileResourceStatus,
    pub time_index: ArrayDeviceTimeIndex,
    pub max_plan_index: i64,
    pub min_plan_index: i64,
    pub shared_mod_file_path: Option<String>,
    pub shared_mod_file_offset: i64,
    pub max_progress_index: Option<ProgressIndex>,
    pub is_generated_by_iot_consensus_v2: bool,
    pub is_generated_by_pipe: bool,
}

impl TsFileResource {
    pub fn new(tsfile_path: impl Into<PathBuf>, is_seq: bool) -> Self {
        Self {
            tsfile_path: tsfile_path.into(),
            is_seq,
            status: TsFileResourceStatus::Normal,
            time_index: ArrayDeviceTimeIndex::new(),
            max_plan_index: i64::MIN,
            min_plan_index: i64::MAX,
            shared_mod_file_path: None,
            shared_mod_file_offset: 0,
            max_progress_index: None,
            is_generated_by_iot_consensus_v2: false,
            is_generated_by_pipe: false,
        }
    }

    pub fn resource_path(&self) -> PathBuf {
        PathBuf::from(format!(
            "{}{}",
            self.tsfile_path.to_string_lossy(),
            RESOURCE_SUFFIX
        ))
    }

    pub fn update_start_time(&mut self, device: &DeviceID, time: i64) {
        self.time_index.update_start_time(device, time);
    }

    pub fn update_end_time(&mut self, device: &DeviceID, time: i64) {
        self.time_index.update_end_time(device, time);
    }

    pub fn update_time(&mut self, device: &DeviceID, time: i64) {
        self.time_index.update_time(device, time);
    }

    pub fn min_start_time(&self) -> i64 {
        self.time_index.min_start_time()
    }

    pub fn max_end_time(&self) -> i64 {
        self.time_index.max_end_time()
    }

    /// Serializes to IoTDB 2.0.12 `.resource` binary format (`TsFileResource.serializeTo`).
    pub fn serialize_to_bytes(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(256);
        write_u8(RESOURCE_VERSION_NUMBER, &mut out)?;
        self.time_index.serialize(&mut out)?;
        write_i64(self.max_plan_index, &mut out)?;
        write_i64(self.min_plan_index, &mut out)?;

        if let Some(ref mod_path) = self.shared_mod_file_path {
            write_opt_string(Some(mod_path), &mut out)?;
            write_i64(self.shared_mod_file_offset, &mut out)?;
        } else {
            write_opt_string(None, &mut out)?;
        }

        if let Some(ref pi) = self.max_progress_index {
            write_u8(1, &mut out)?; // PROGRESS_INDEX
            pi.serialize(&mut out)?;
        } else {
            write_u8(0, &mut out)?; // EMPTY_BLOCK
        }

        write_u8(3, &mut out)?; // PIPE_MARK
        write_bool(self.is_generated_by_iot_consensus_v2, &mut out)?;
        write_bool(self.is_generated_by_pipe, &mut out)?;
        Ok(out)
    }

    /// Atomically writes `<tsfile>.resource` via `.temp` + fsync + rename.
    pub fn serialize_to_file(&self) -> Result<()> {
        let target = self.resource_path();
        if let Some(parent) = target.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let temp = PathBuf::from(format!("{}{}", target.to_string_lossy(), TEMP_SUFFIX));
        let bytes = self.serialize_to_bytes()?;
        {
            let mut f = File::create(&temp)?;
            f.write_all(&bytes)?;
            f.sync_data()?;
        }
        if target.exists() {
            let _ = fs::remove_file(&target);
        }
        fs::rename(&temp, &target)?;
        Ok(())
    }

    /// Deserializes `.resource` bytes (`TsFileResource.deserialize`).
    pub fn deserialize_from_bytes(
        tsfile_path: impl Into<PathBuf>,
        is_seq: bool,
        data: &[u8],
    ) -> Result<Self> {
        let mut cur = data;
        let _version = read_u8_slice(&mut cur)?;
        let time_index_type = read_u8_slice(&mut cur)?;
        let time_index = match time_index_type {
            ARRAY_DEVICE_TIME_INDEX_TYPE => ArrayDeviceTimeIndex::deserialize_array(&mut cur)?,
            PLAIN_DEVICE_TIME_INDEX_TYPE => ArrayDeviceTimeIndex::deserialize_plain(&mut cur)?,
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported ITimeIndex type byte: {other}"),
                ));
            }
        };
        let max_plan_index = read_i64_slice(&mut cur)?;
        let min_plan_index = read_i64_slice(&mut cur)?;

        let mut shared_mod_file_path = None;
        let mut shared_mod_file_offset = 0i64;
        if !cur.is_empty() {
            if let Some(mod_path) = read_opt_string_slice(&mut cur)? {
                if mod_path.ends_with(MODS2_SUFFIX) {
                    shared_mod_file_offset = read_i64_slice(&mut cur)?;
                    shared_mod_file_path = Some(mod_path);
                }
            }
        }

        let mut max_progress_index = None;
        let mut is_generated_by_iot_consensus_v2 = false;
        let mut is_generated_by_pipe = false;
        while !cur.is_empty() {
            let block_type = read_u8_slice(&mut cur)?;
            match block_type {
                0 => {} // EMPTY_BLOCK
                1 => {
                    max_progress_index = Some(ProgressIndex::deserialize(&mut cur)?);
                }
                3 => {
                    is_generated_by_iot_consensus_v2 = read_bool_slice(&mut cur)?;
                    is_generated_by_pipe = read_bool_slice(&mut cur)?;
                }
                other => {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!("unsupported TsFileResourceBlockType: {other}"),
                    ));
                }
            }
        }

        Ok(Self {
            tsfile_path: tsfile_path.into(),
            is_seq,
            status: TsFileResourceStatus::Normal,
            time_index,
            max_plan_index,
            min_plan_index,
            shared_mod_file_path,
            shared_mod_file_offset,
            max_progress_index,
            is_generated_by_iot_consensus_v2,
            is_generated_by_pipe,
        })
    }

    /// Reads and deserializes a `.resource` file from disk.
    pub fn deserialize_from_file(resource_path: &Path, is_seq: bool) -> Result<Self> {
        let data = fs::read(resource_path)?;
        let tsfile_path = resource_path
            .to_string_lossy()
            .strip_suffix(RESOURCE_SUFFIX)
            .map(PathBuf::from)
            .unwrap_or_else(|| resource_path.to_path_buf());
        Self::deserialize_from_bytes(tsfile_path, is_seq, &data)
    }

    /// Canonical JSON representation matching `java-harness resource-dump`.
    pub fn dump_to_canonical_json(&self) -> Value {
        let devices: Vec<Value> = self
            .time_index
            .devices
            .iter()
            .map(|(dev, &(start, end))| {
                json!({
                    "device": dev.to_string(),
                    "start_time": start,
                    "end_time": end,
                })
            })
            .collect();
        json!({
            "version": RESOURCE_VERSION_NUMBER,
            "min_start_time": self.min_start_time(),
            "max_end_time": self.max_end_time(),
            "max_plan_index": self.max_plan_index,
            "min_plan_index": self.min_plan_index,
            "devices": devices,
        })
    }
}

/// Bounded thread-safe LRU cache of open [`tsfile::reader::TsFileSequenceReader`] handles.
///
/// Eliminates repeated `File::open` syscalls and footer `TsFileMetadata` deserialization across
/// queries while ensuring invalidated/compacted/expired TsFiles immediately release their OS file
/// descriptors.
#[derive(Debug)]
pub struct TsFileReaderCache {
    capacity: usize,
    inner: parking_lot::Mutex<ReaderCacheInner>,
    hits: std::sync::atomic::AtomicU64,
    misses: std::sync::atomic::AtomicU64,
}

#[derive(Debug, Default)]
struct ReaderCacheInner {
    tick: u64,
    entries: std::collections::HashMap<
        PathBuf,
        (u64, std::sync::Arc<tsfile::reader::TsFileSequenceReader>),
    >,
}

impl Default for TsFileReaderCache {
    fn default() -> Self {
        Self::new(128)
    }
}

impl TsFileReaderCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            inner: parking_lot::Mutex::new(ReaderCacheInner::default()),
            hits: std::sync::atomic::AtomicU64::new(0),
            misses: std::sync::atomic::AtomicU64::new(0),
        }
    }

    pub fn get_or_open(
        &self,
        path: &Path,
    ) -> Result<std::sync::Arc<tsfile::reader::TsFileSequenceReader>> {
        {
            let mut guard = self.inner.lock();
            guard.tick = guard.tick.wrapping_add(1);
            let now = guard.tick;
            if let Some((last_used, reader)) = guard.entries.get_mut(path) {
                *last_used = now;
                self.hits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                return Ok(std::sync::Arc::clone(reader));
            }
        }

        self.misses
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let opened = std::sync::Arc::new(tsfile::reader::TsFileSequenceReader::open(path)?);
        let mut guard = self.inner.lock();
        guard.tick = guard.tick.wrapping_add(1);
        let now = guard.tick;
        if let Some((last_used, existing)) = guard.entries.get_mut(path) {
            *last_used = now;
            return Ok(std::sync::Arc::clone(existing));
        }
        if guard.entries.len() >= self.capacity {
            if let Some(lru_key) = guard
                .entries
                .iter()
                .min_by_key(|(_, (t, _))| *t)
                .map(|(k, _)| k.clone())
            {
                guard.entries.remove(&lru_key);
            }
        }
        guard
            .entries
            .insert(path.to_path_buf(), (now, std::sync::Arc::clone(&opened)));
        Ok(opened)
    }

    pub fn invalidate(&self, path: &Path) {
        self.inner.lock().entries.remove(path);
    }

    pub fn invalidate_many(&self, paths: &[PathBuf]) {
        let mut guard = self.inner.lock();
        for p in paths {
            guard.entries.remove(p);
        }
    }

    pub fn clear(&self) {
        self.inner.lock().entries.clear();
    }

    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn hits(&self) -> u64 {
        self.hits.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn misses(&self) -> u64 {
        self.misses.load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// Removes a TsFile and its sidecar files (`.resource`, `.mods2`, `.mods`) from disk.
pub(crate) fn remove_tsfile_and_sidecars(tsfile_path: &Path) {
    let _ = fs::remove_file(tsfile_path);
    let _ = fs::remove_file(format!("{}.resource", tsfile_path.to_string_lossy()));
    let _ = fs::remove_file(format!("{}.mods2", tsfile_path.to_string_lossy()));
    let _ = fs::remove_file(format!("{}.mods", tsfile_path.to_string_lossy()));
}

#[derive(Debug, Default)]
struct PinState {
    pins: std::collections::HashMap<PathBuf, usize>,
    pending_deletes: std::collections::HashSet<PathBuf>,
}

/// RAII pin guard releasing pinned TsFile paths automatically when dropped (enabling off-lock
/// MVCC snapshot reads without re-acquiring the `DataRegion` mutex). When the last pin on a
/// file marked for deferred deletion is released, the cached handle is evicted and the file
/// is unlinked from disk.
#[derive(Debug)]
pub struct PinnedFilesGuard {
    state: std::sync::Arc<parking_lot::Mutex<PinState>>,
    reader_cache: std::sync::Arc<TsFileReaderCache>,
    paths: Vec<PathBuf>,
}

impl Drop for PinnedFilesGuard {
    fn drop(&mut self) {
        if self.paths.is_empty() {
            return;
        }
        let mut to_delete = Vec::new();
        {
            let mut st = self.state.lock();
            for p in &self.paths {
                let mut released_all = false;
                if let Some(cnt) = st.pins.get_mut(p) {
                    if *cnt <= 1 {
                        st.pins.remove(p);
                        released_all = true;
                    } else {
                        *cnt -= 1;
                    }
                }
                if released_all && st.pending_deletes.remove(p) {
                    to_delete.push(p.clone());
                }
            }
        }
        for p in to_delete {
            self.reader_cache.invalidate(&p);
            remove_tsfile_and_sidecars(&p);
        }
    }
}

/// Manages sequence and unsequence [`TsFileResource`]s partitioned by time partition (`TsFileManager.java`).
#[derive(Debug, Default)]
pub struct TsFileManager {
    sequence_files: BTreeMap<i64, Vec<TsFileResource>>,
    unsequence_files: BTreeMap<i64, Vec<TsFileResource>>,
    /// Reference-counted pinned TsFiles and MVCC deferred-deletion set.
    pin_state: std::sync::Arc<parking_lot::Mutex<PinState>>,
    /// Bounded LRU cache of open `TsFileSequenceReader` handles for managed TsFiles.
    reader_cache: std::sync::Arc<TsFileReaderCache>,
}

impl TsFileManager {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn reader_cache(&self) -> &std::sync::Arc<TsFileReaderCache> {
        &self.reader_cache
    }

    pub fn add(&mut self, time_partition: i64, resource: TsFileResource) {
        let map = if resource.is_seq {
            &mut self.sequence_files
        } else {
            &mut self.unsequence_files
        };
        let list = map.entry(time_partition).or_default();
        list.push(resource);
        list.sort_by_key(|r| {
            r.tsfile_path
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(TsFileName::parse)
        });
    }

    pub fn sequence_files(&self, time_partition: i64) -> &[TsFileResource] {
        self.sequence_files
            .get(&time_partition)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn unsequence_files(&self, time_partition: i64) -> &[TsFileResource] {
        self.unsequence_files
            .get(&time_partition)
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn all_sequence_files(&self) -> Vec<&TsFileResource> {
        self.sequence_files
            .values()
            .flat_map(|v| v.iter())
            .collect()
    }

    pub fn all_unsequence_files(&self) -> Vec<&TsFileResource> {
        self.unsequence_files
            .values()
            .flat_map(|v| v.iter())
            .collect()
    }

    /// Returns all sorted time-partition IDs currently managed.
    pub fn partition_ids(&self) -> Vec<i64> {
        let mut ids: Vec<i64> = self
            .sequence_files
            .keys()
            .chain(self.unsequence_files.keys())
            .copied()
            .collect();
        ids.sort_unstable();
        ids.dedup();
        ids
    }

    /// Total number of managed sequence + unsequence TsFiles.
    pub fn total_file_count(&self) -> usize {
        self.sequence_files.values().map(Vec::len).sum::<usize>()
            + self.unsequence_files.values().map(Vec::len).sum::<usize>()
    }

    /// Removes managed `TsFileResource` entries whose `tsfile_path` is in `paths` and evicts
    /// any cached open file handles from [`TsFileReaderCache`].
    pub fn remove_by_paths(&mut self, paths: &[PathBuf]) {
        self.reader_cache.invalidate_many(paths);
        for list in self.sequence_files.values_mut() {
            list.retain(|r| !paths.iter().any(|p| p == &r.tsfile_path));
        }
        for list in self.unsequence_files.values_mut() {
            list.retain(|r| !paths.iter().any(|p| p == &r.tsfile_path));
        }
        self.sequence_files.retain(|_, v| !v.is_empty());
        self.unsequence_files.retain(|_, v| !v.is_empty());
    }

    /// Upstream `#19508`: Pins a TsFile path (e.g. during Pipe historical TsFile extraction)
    /// so background Compaction will not delete or compact it while it is being read.
    pub fn pin_file(&self, path: PathBuf) {
        *self.pin_state.lock().pins.entry(path).or_insert(0) += 1;
    }

    /// Pins multiple TsFile paths and returns an RAII [`PinnedFilesGuard`] that automatically
    /// unpins them on drop without requiring the `DataRegion` mutex.
    pub fn pin_files_with_guard(&self, paths: Vec<PathBuf>) -> PinnedFilesGuard {
        if !paths.is_empty() {
            let mut st = self.pin_state.lock();
            for p in &paths {
                *st.pins.entry(p.clone()).or_insert(0) += 1;
            }
        }
        PinnedFilesGuard {
            state: std::sync::Arc::clone(&self.pin_state),
            reader_cache: std::sync::Arc::clone(&self.reader_cache),
            paths,
        }
    }

    /// Releases one pin reference on `path`, executing any deferred unlink if the refcount reaches 0.
    pub fn unpin_file(&self, path: &Path) {
        let should_delete = {
            let mut st = self.pin_state.lock();
            let mut released_all = false;
            if let Some(cnt) = st.pins.get_mut(path) {
                if *cnt <= 1 {
                    st.pins.remove(path);
                    released_all = true;
                } else {
                    *cnt -= 1;
                }
            }
            released_all && st.pending_deletes.remove(path)
        };
        if should_delete {
            self.reader_cache.invalidate(path);
            remove_tsfile_and_sidecars(path);
        }
    }

    /// Immediately deletes unpinned files (and sidecars) from disk, or defers deletion until
    /// all active [`PinnedFilesGuard`] readers release their pins (MVCC-safe on Windows & POSIX).
    pub fn delete_or_defer_files(&self, paths: &[PathBuf]) {
        let mut delete_now = Vec::new();
        {
            let mut st = self.pin_state.lock();
            for p in paths {
                if st.pins.get(p).copied().unwrap_or(0) == 0 {
                    st.pending_deletes.remove(p);
                    delete_now.push(p.clone());
                } else {
                    st.pending_deletes.insert(p.clone());
                }
            }
        }
        for p in delete_now {
            self.reader_cache.invalidate(&p);
            remove_tsfile_and_sidecars(&p);
        }
    }

    /// Updates the on-disk `tsfile_path` of a managed resource in place (e.g. during Hot->Warm->Cold
    /// tiered storage migration) and invalidates the old path in [`TsFileReaderCache`].
    pub fn relocate_file(&mut self, old_path: &Path, new_path: PathBuf) -> bool {
        self.reader_cache.invalidate(old_path);
        let mut updated = false;
        for list in self
            .sequence_files
            .values_mut()
            .chain(self.unsequence_files.values_mut())
        {
            for res in list.iter_mut() {
                if res.tsfile_path == old_path {
                    res.tsfile_path = new_path.clone();
                    updated = true;
                }
            }
        }
        updated
    }

    /// Returns `true` if `path` currently has an active pin (must be skipped by Compaction / TTL).
    pub fn is_pinned(&self, path: &Path) -> bool {
        self.pin_state.lock().pins.get(path).copied().unwrap_or(0) > 0
    }
}
