// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/ModificationFile.java#ModificationFile
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/ModEntry.java#ModEntry
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/TreeDeletionEntry.java#TreeDeletionEntry
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/TableDeletionEntry.java#TableDeletionEntry
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/DeletionPredicate.java#DeletionPredicate
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/TagPredicate.java#TagPredicate
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/modification/v1/LocalTextModificationAccessor.java

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use serde_json::{json, Value};
use tsfile::device_id::{DeviceID, StringArrayDeviceID};
use tsfile::utils::io::{
    read_i64_slice, read_u8_slice, read_var_opt_string_slice, write_i64, write_u8,
    write_var_opt_string,
};
use tsfile::utils::varint::{read_var_int_slice, write_var_int};

use crate::memtable::TimeRange;

pub const MODS2_SUFFIX: &str = ".mods2";
pub const MODS_V1_SUFFIX: &str = ".mods";

pub const MOD_TYPE_TABLE_DELETION: u8 = 0x00;
pub const MOD_TYPE_TREE_DELETION: u8 = 0x01;

/// Table-model device/tag filter predicate (`TagPredicate.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TagPredicate {
    Nop,
    FullExactMatch(DeviceID),
    SegmentExactMatch {
        pattern: Option<String>,
        segment_index: i32,
    },
    And(Vec<TagPredicate>),
    DeviceIn(Vec<DeviceID>),
    SegmentNotNull {
        segment_index: i32,
    },
}

impl TagPredicate {
    pub fn matches(&self, device: &DeviceID) -> bool {
        match self {
            Self::Nop => true,
            Self::FullExactMatch(target) => target == device,
            Self::SegmentExactMatch {
                pattern,
                segment_index,
            } => {
                let seg = device_segment(device, *segment_index);
                seg == pattern.as_deref()
            }
            Self::And(preds) => preds.iter().all(|p| p.matches(device)),
            Self::DeviceIn(devs) => devs.iter().any(|d| d == device),
            Self::SegmentNotNull { segment_index } => {
                device_segment(device, *segment_index).is_some()
            }
        }
    }

    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::Nop => {
                write_u8(0, out)?;
            }
            Self::FullExactMatch(dev) => {
                write_u8(1, out)?;
                dev.serialize(out)?;
            }
            Self::SegmentExactMatch {
                pattern,
                segment_index,
            } => {
                write_u8(2, out)?;
                write_var_opt_string(pattern.as_deref(), out)?;
                write_var_int(*segment_index, out)?;
            }
            Self::And(preds) => {
                write_u8(3, out)?;
                write_var_int(preds.len() as i32, out)?;
                for p in preds {
                    p.serialize(out)?;
                }
            }
            Self::DeviceIn(devs) => {
                write_u8(4, out)?;
                write_var_int(devs.len() as i32, out)?;
                for d in devs {
                    d.serialize(out)?;
                }
            }
            Self::SegmentNotNull { segment_index } => {
                write_u8(5, out)?;
                write_var_int(*segment_index, out)?;
            }
        }
        Ok(())
    }

    pub fn deserialize(cursor: &mut &[u8]) -> Result<Self> {
        let code = read_u8_slice(cursor)?;
        match code {
            0 => Ok(Self::Nop),
            1 => {
                let dev = DeviceID::StringArray(StringArrayDeviceID::deserialize_slice(cursor)?);
                Ok(Self::FullExactMatch(dev))
            }
            2 => {
                let pattern = read_var_opt_string_slice(cursor)?;
                let segment_index = read_var_int_slice(cursor)?;
                Ok(Self::SegmentExactMatch {
                    pattern,
                    segment_index,
                })
            }
            3 => {
                let n = read_var_int_slice(cursor)?;
                if n < 0 {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("negative TagPredicate::And size: {n}"),
                    ));
                }
                let mut preds = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    preds.push(Self::deserialize(cursor)?);
                }
                Ok(Self::And(preds))
            }
            4 => {
                let n = read_var_int_slice(cursor)?;
                if n < 0 {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("negative TagPredicate::DeviceIn size: {n}"),
                    ));
                }
                let mut devs = Vec::with_capacity(n as usize);
                for _ in 0..n {
                    devs.push(DeviceID::StringArray(
                        StringArrayDeviceID::deserialize_slice(cursor)?,
                    ));
                }
                Ok(Self::DeviceIn(devs))
            }
            5 => {
                let segment_index = read_var_int_slice(cursor)?;
                Ok(Self::SegmentNotNull { segment_index })
            }
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unrecognized TagPredicateType ordinal: {other}"),
            )),
        }
    }

    pub fn to_canonical_json(&self) -> Value {
        match self {
            Self::Nop => json!({ "type": "NOP" }),
            Self::FullExactMatch(d) => json!({
                "type": "FULL_EXACT_MATCH",
                "device": d.to_string(),
            }),
            Self::SegmentExactMatch {
                pattern,
                segment_index,
            } => json!({
                "type": "SEGMENT_EXACT_MATCH",
                "pattern": pattern,
                "segment_index": segment_index,
            }),
            Self::And(preds) => json!({
                "type": "AND",
                "predicates": preds.iter().map(Self::to_canonical_json).collect::<Vec<_>>(),
            }),
            Self::DeviceIn(devs) => {
                let mut names: Vec<String> = devs.iter().map(ToString::to_string).collect();
                names.sort();
                json!({
                    "type": "DEVICE_IN",
                    "devices": names,
                })
            }
            Self::SegmentNotNull { segment_index } => json!({
                "type": "SEGMENT_NOT_NULL",
                "segment_index": segment_index,
            }),
        }
    }
}

fn device_segment(device: &DeviceID, segment_index: i32) -> Option<&str> {
    if segment_index < 0 {
        return None;
    }
    let idx = segment_index as usize;
    match device {
        DeviceID::StringArray(sa) => sa.segments().get(idx).and_then(|s| s.as_deref()),
        DeviceID::Plain(p) => {
            if idx == 0 {
                Some(p.table_name())
            } else {
                None
            }
        }
    }
}

/// Table deletion predicate (`DeletionPredicate.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletionPredicate {
    pub table_name: String,
    pub tag_predicate: TagPredicate,
    /// Empty list means all columns in the table are affected.
    pub measurement_names: Vec<String>,
}

impl DeletionPredicate {
    pub fn matches_device(&self, device: &DeviceID) -> bool {
        self.table_name == device.table_name() && self.tag_predicate.matches(device)
    }

    pub fn affects_measurement(&self, measurement: &str) -> bool {
        self.measurement_names.is_empty() || self.measurement_names.iter().any(|m| m == measurement)
    }

    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        write_var_opt_string(Some(&self.table_name), out)?;
        self.tag_predicate.serialize(out)?;
        write_var_int(self.measurement_names.len() as i32, out)?;
        for m in &self.measurement_names {
            write_var_opt_string(Some(m), out)?;
        }
        Ok(())
    }

    pub fn deserialize(cursor: &mut &[u8]) -> Result<Self> {
        let table_name = read_var_opt_string_slice(cursor)?.unwrap_or_default();
        let tag_predicate = TagPredicate::deserialize(cursor)?;
        let n = read_var_int_slice(cursor)?;
        if n < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("negative DeletionPredicate measurement count: {n}"),
            ));
        }
        let mut measurement_names = Vec::with_capacity(n as usize);
        for _ in 0..n {
            measurement_names.push(read_var_opt_string_slice(cursor)?.unwrap_or_default());
        }
        Ok(Self {
            table_name,
            tag_predicate,
            measurement_names,
        })
    }
}

/// Single modification entry in `.mods2` (`ModEntry.java`, `TreeDeletionEntry`, `TableDeletionEntry`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModEntry {
    TreeDeletion {
        path_pattern: String,
        time_range: TimeRange,
    },
    TableDeletion {
        predicate: DeletionPredicate,
        time_range: TimeRange,
    },
}

impl ModEntry {
    pub fn time_range(&self) -> TimeRange {
        match self {
            Self::TreeDeletion { time_range, .. } | Self::TableDeletion { time_range, .. } => {
                *time_range
            }
        }
    }

    /// Returns whether this deletion entry covers `(device, measurement)` (ignoring time range).
    pub fn affects_series(&self, device: &DeviceID, measurement: &str) -> bool {
        match self {
            Self::TreeDeletion { path_pattern, .. } => {
                let Ok(pat) = PartialPath::parse(path_pattern) else {
                    return false;
                };
                let Ok(full) = PartialPath::parse(&format!("{device}.{measurement}")) else {
                    return false;
                };
                pat.match_full_path(&full)
            }
            Self::TableDeletion { predicate, .. } => {
                predicate.matches_device(device) && predicate.affects_measurement(measurement)
            }
        }
    }

    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Self::TreeDeletion {
                path_pattern,
                time_range,
            } => {
                write_u8(MOD_TYPE_TREE_DELETION, out)?;
                write_i64(time_range.start_time, out)?;
                write_i64(time_range.end_time, out)?;
                write_var_opt_string(Some(path_pattern), out)?;
            }
            Self::TableDeletion {
                predicate,
                time_range,
            } => {
                write_u8(MOD_TYPE_TABLE_DELETION, out)?;
                write_i64(time_range.start_time, out)?;
                write_i64(time_range.end_time, out)?;
                predicate.serialize(out)?;
            }
        }
        Ok(())
    }

    pub fn deserialize(cursor: &mut &[u8]) -> Result<Self> {
        let mod_type = read_u8_slice(cursor)?;
        let start_time = read_i64_slice(cursor)?;
        let end_time = read_i64_slice(cursor)?;
        let time_range = TimeRange::new(start_time, end_time);
        match mod_type {
            MOD_TYPE_TREE_DELETION => {
                let path_pattern = read_var_opt_string_slice(cursor)?.unwrap_or_default();
                Ok(Self::TreeDeletion {
                    path_pattern,
                    time_range,
                })
            }
            MOD_TYPE_TABLE_DELETION => {
                let predicate = DeletionPredicate::deserialize(cursor)?;
                Ok(Self::TableDeletion {
                    predicate,
                    time_range,
                })
            }
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown ModType byte: {other}"),
            )),
        }
    }

    pub fn to_canonical_json(&self) -> Value {
        match self {
            Self::TreeDeletion {
                path_pattern,
                time_range,
            } => json!({
                "type": "TREE_DELETION",
                "path": path_pattern,
                "start_time": time_range.start_time,
                "end_time": time_range.end_time,
            }),
            Self::TableDeletion {
                predicate,
                time_range,
            } => json!({
                "type": "TABLE_DELETION",
                "table": predicate.table_name,
                "tag_predicate": predicate.tag_predicate.to_canonical_json(),
                "measurements": predicate.measurement_names,
                "start_time": time_range.start_time,
                "end_time": time_range.end_time,
            }),
        }
    }
}

/// Reads and writes IoTDB 2.0.12 `.mods2` files (and reads legacy v1 `.mods` files)
/// (`ModificationFile.java`).
pub struct ModificationFile {
    path: PathBuf,
}

impl ModificationFile {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn for_tsfile(tsfile_path: &Path) -> Self {
        Self {
            path: PathBuf::from(format!("{}{}", tsfile_path.to_string_lossy(), MODS2_SUFFIX)),
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Appends one or more `ModEntry` records to this `.mods2` file and fsyncs.
    pub fn append_entries(&self, entries: &[ModEntry]) -> Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        let mut buf = Vec::new();
        for e in entries {
            e.serialize(&mut buf)?;
        }
        let mut f = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        f.write_all(&buf)?;
        f.sync_data()?;
        Ok(())
    }

    /// Reads all entries from this `.mods2` (or legacy v1 `.mods`) file.
    pub fn read_all(&self) -> Result<Vec<ModEntry>> {
        if !self.path.exists() {
            return Ok(Vec::new());
        }
        if self.path.to_string_lossy().ends_with(MODS_V1_SUFFIX) {
            let text = fs::read_to_string(&self.path)?;
            return read_legacy_v1_mods_str(&text);
        }
        let data = fs::read(&self.path)?;
        read_mods2_bytes(&data)
    }
}

/// Decodes `.mods2` bytes into a list of [`ModEntry`] records.
pub fn read_mods2_bytes(data: &[u8]) -> Result<Vec<ModEntry>> {
    let mut cur = data;
    let mut entries = Vec::new();
    while !cur.is_empty() {
        entries.push(ModEntry::deserialize(&mut cur)?);
    }
    Ok(entries)
}

/// Parses legacy IoTDB v1 text `.mods` file lines (`DELETION,<path>,<offset>,[<start>,]<end>`).
pub fn read_legacy_v1_mods_str(content: &str) -> Result<Vec<ModEntry>> {
    let mut out = Vec::new();
    for raw_line in content.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let parts: Vec<&str> = line.split(',').collect();
        if parts.len() < 4 || parts[0] != "DELETION" {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid legacy v1 .mods line: {line}"),
            ));
        }
        let path_pattern = parts[1].to_string();
        let (start_time, end_time) = if parts.len() == 4 {
            let end: i64 = parts[3].parse().map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid endTime: {e}"),
                )
            })?;
            (i64::MIN, end)
        } else {
            let start: i64 = parts[3].parse().map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid startTime: {e}"),
                )
            })?;
            let end: i64 = parts[4].parse().map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("invalid endTime: {e}"),
                )
            })?;
            (start, end)
        };
        out.push(ModEntry::TreeDeletion {
            path_pattern,
            time_range: TimeRange::new(start_time, end_time),
        });
    }
    Ok(out)
}

/// Dumps a list of `ModEntry` records into canonical JSON matching `java-harness mods-dump`.
pub fn dump_mods_to_json(entries: &[ModEntry]) -> Value {
    json!({
        "entries": entries.iter().map(ModEntry::to_canonical_json).collect::<Vec<_>>(),
    })
}
