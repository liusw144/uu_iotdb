// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/io/WALFileVersion.java#WALFileVersion
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/io/LogWriter.java#LogWriter
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/io/WALWriter.java#WALWriter
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/io/WALMetaData.java#WALMetaData
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/buffer/WALEntryType.java#WALEntryType
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/buffer/WALInfoEntry.java#WALInfoEntry
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/utils/WALFileUtils.java#WALFileUtils

use std::collections::BTreeSet;
use std::path::Path;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_plan_serde::{
    deserialize_from_wal, serialize_to_wal, DeleteDataNode, InsertRowNode, InsertTabletNode,
    WritePlanNode,
};
use serde_json::{json, Value};
use tsfile::compress::{compress, uncompress};
use tsfile::enums::CompressionType;
use tsfile::utils::io::{
    read_i16_slice, read_i32_slice, read_i64_slice, read_u8_slice, write_i16, write_i32, write_i64,
    write_u8,
};

/// WAL file format version (`WALFileVersion.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WALFileVersion {
    V1,
    V2,
    V3,
}

impl WALFileVersion {
    pub const fn magic_bytes(self) -> &'static [u8] {
        match self {
            Self::V1 => b"WAL",
            Self::V2 => b"V2-WAL",
            Self::V3 => b"V3-WAL",
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V1 => "V1",
            Self::V2 => "V2",
            Self::V3 => "V3",
        }
    }

    /// Detects version from head magic (`V3-WAL` / `V2-WAL`, else `V1`).
    pub fn detect(data: &[u8]) -> Self {
        if data.starts_with(b"V3-WAL") {
            Self::V3
        } else if data.starts_with(b"V2-WAL") {
            Self::V2
        } else {
            Self::V1
        }
    }
}

/// WAL file status code encoded in `.wal` filenames (`WALFileStatus.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum WALFileStatus {
    ContainsSearchIndex = 0,
    ContainsNoneSearchIndex = 1,
}

/// Parses `_<versionId>-<searchIndex>-<status>.wal` (`WALFileUtils.java`).
pub fn parse_wal_filename(filename: &str) -> Option<(u64, i64, WALFileStatus)> {
    let stem = filename.strip_prefix('_')?.strip_suffix(".wal")?;
    let parts: Vec<&str> = stem.split('-').collect();
    if parts.len() != 3 {
        return None;
    }
    let version_id = parts[0].parse::<u64>().ok()?;
    let search_index = parts[1].parse::<i64>().ok()?;
    let status = match parts[2] {
        "0" => WALFileStatus::ContainsSearchIndex,
        "1" => WALFileStatus::ContainsNoneSearchIndex,
        _ => return None,
    };
    Some((version_id, search_index, status))
}

pub fn format_wal_filename(version_id: u64, search_index: i64, status: WALFileStatus) -> String {
    format!("_{version_id}-{search_index}-{}.wal", status as u8)
}

/// Parses `_<versionId>.checkpoint`.
pub fn parse_checkpoint_filename(filename: &str) -> Option<u64> {
    let stem = filename.strip_prefix('_')?.strip_suffix(".checkpoint")?;
    stem.parse::<u64>().ok()
}

pub fn format_checkpoint_filename(version_id: u64) -> String {
    format!("_{version_id}.checkpoint")
}

/// `WALEntryType` discriminant byte (`WALEntryType.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(i8)]
pub enum WALEntryType {
    InsertRowPlan = 0,
    InsertTabletPlan = 1,
    DeletePlan = 2,
    OldMemoryTableSnapshot = 3,
    InsertRowNode = 4,
    InsertTabletNode = 5,
    DeleteDataNode = 6,
    MemoryTableCheckpoint = 7,
    InsertRowsNode = 8,
    ContinuousSameSearchIndexSeparatorNode = 9,
    MemoryTableSnapshot = 10,
    RelationalDeleteDataNode = 11,
    ObjectFileNode = 12,
    CloseSignal = -128,
    RollWalLogWriterSignal = -127,
    WalFileInfoEndMarker = -126,
}

impl WALEntryType {
    #[inline]
    pub const fn code(self) -> i8 {
        self as i8
    }

    pub fn from_code(code: i8) -> Result<Self> {
        match code {
            0 => Ok(Self::InsertRowPlan),
            1 => Ok(Self::InsertTabletPlan),
            2 => Ok(Self::DeletePlan),
            3 => Ok(Self::OldMemoryTableSnapshot),
            4 => Ok(Self::InsertRowNode),
            5 => Ok(Self::InsertTabletNode),
            6 => Ok(Self::DeleteDataNode),
            7 => Ok(Self::MemoryTableCheckpoint),
            8 => Ok(Self::InsertRowsNode),
            9 => Ok(Self::ContinuousSameSearchIndexSeparatorNode),
            10 => Ok(Self::MemoryTableSnapshot),
            11 => Ok(Self::RelationalDeleteDataNode),
            12 => Ok(Self::ObjectFileNode),
            -128 => Ok(Self::CloseSignal),
            -127 => Ok(Self::RollWalLogWriterSignal),
            -126 => Ok(Self::WalFileInfoEndMarker),
            other => Err(IoTDBError::status(
                TSStatusCode::WalError,
                format!("invalid WALEntryType code: {other}"),
            )),
        }
    }

    #[inline]
    pub const fn is_signal(self) -> bool {
        matches!(
            self,
            Self::CloseSignal | Self::RollWalLogWriterSignal | Self::WalFileInfoEndMarker
        )
    }

    pub const fn from_plan_node(node: &WritePlanNode) -> Self {
        match node {
            WritePlanNode::InsertRow(_) | WritePlanNode::RelationalInsertRow(_) => {
                Self::InsertRowNode
            }
            WritePlanNode::InsertTablet(_) | WritePlanNode::RelationalInsertTablet(_) => {
                Self::InsertTabletNode
            }
            WritePlanNode::InsertRows(_) | WritePlanNode::RelationalInsertRows(_) => {
                Self::InsertRowsNode
            }
            WritePlanNode::DeleteData(_) => Self::DeleteDataNode,
        }
    }
}

/// Decoded WAL entry.
#[derive(Debug, Clone, PartialEq)]
pub enum WALEntry {
    Info {
        entry_type: WALEntryType,
        memtable_id: i64,
        node: WritePlanNode,
    },
    /// IoTConsensus continuous same-search-index separator (`ContinuousSameSearchIndexSeparatorNode`).
    SearchIndexSeparator {
        memtable_id: i64,
    },
    Signal(WALEntryType),
}

/// WAL file footer metadata (`WALMetaData.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WALMetaData {
    pub first_search_index: i64,
    pub buffers_size: Vec<i32>,
    pub memtable_ids: BTreeSet<i64>,
    pub min_data_ts: i64,
    pub max_data_ts: i64,
    pub physical_times: Vec<i64>,
    pub node_ids: Vec<i16>,
    pub local_seqs: Vec<i64>,
}

impl Default for WALMetaData {
    fn default() -> Self {
        Self {
            first_search_index: 0,
            buffers_size: Vec::new(),
            memtable_ids: BTreeSet::new(),
            min_data_ts: i64::MAX,
            max_data_ts: i64::MIN,
            physical_times: Vec::new(),
            node_ids: Vec::new(),
            local_seqs: Vec::new(),
        }
    }
}

impl WALMetaData {
    pub fn add_entry(&mut self, serialized_size: i32, search_index: i64, memtable_id: i64) {
        if self.buffers_size.is_empty() {
            self.first_search_index = search_index;
        }
        self.buffers_size.push(serialized_size);
        self.memtable_ids.insert(memtable_id);
        self.physical_times.push(0);
        self.node_ids.push(-1);
        self.local_seqs.push(search_index);
    }

    pub fn serialize(&self, version: WALFileVersion, out: &mut Vec<u8>) -> Result<()> {
        write_i64(self.first_search_index, out)?;
        write_i32(self.buffers_size.len() as i32, out)?;
        for &sz in &self.buffers_size {
            write_i32(sz, out)?;
        }
        if !self.memtable_ids.is_empty() {
            write_i32(self.memtable_ids.len() as i32, out)?;
            for &mid in &self.memtable_ids {
                write_i64(mid, out)?;
            }
        }
        if version == WALFileVersion::V3 {
            write_i64(self.min_data_ts, out)?;
            write_i64(self.max_data_ts, out)?;
            for &pt in &self.physical_times {
                write_i64(pt, out)?;
            }
            let default_node_id = self.node_ids.first().copied().unwrap_or(-1);
            let mut override_idx = Vec::new();
            let mut override_val = Vec::new();
            for (i, &nid) in self.node_ids.iter().enumerate() {
                if nid != default_node_id {
                    override_idx.push(i as i32);
                    override_val.push(nid);
                }
            }
            write_i16(default_node_id, out)?;
            write_i32(override_idx.len() as i32, out)?;
            for idx in override_idx {
                write_i32(idx, out)?;
            }
            for val in override_val {
                write_i16(val, out)?;
            }
            for &seq in &self.local_seqs {
                write_i64(seq, out)?;
            }
        }
        Ok(())
    }

    pub fn deserialize_slice(buf: &mut &[u8], version: WALFileVersion) -> Result<Self> {
        let first_search_index = read_i64_slice(buf)?;
        let entries_num = read_i32_slice(buf)?;
        if entries_num < 0 || (entries_num as usize) * 4 > buf.len() {
            return Err(IoTDBError::status(
                TSStatusCode::WalError,
                format!("corrupted WALMetaData entries_num: {entries_num}"),
            ));
        }
        let n = entries_num as usize;
        let mut buffers_size = Vec::with_capacity(n);
        for _ in 0..n {
            buffers_size.push(read_i32_slice(buf)?);
        }

        let mut memtable_ids = BTreeSet::new();
        let v3_empty_without_memtable = version == WALFileVersion::V3 && n == 0 && buf.len() == 22;
        if !buf.is_empty() && !v3_empty_without_memtable {
            let mem_cnt = read_i32_slice(buf)?;
            if mem_cnt < 0 || (mem_cnt as usize) * 8 > buf.len() {
                return Err(IoTDBError::status(
                    TSStatusCode::WalError,
                    format!("corrupted WALMetaData memtable_ids count: {mem_cnt}"),
                ));
            }
            for _ in 0..mem_cnt {
                memtable_ids.insert(read_i64_slice(buf)?);
            }
        }

        let mut min_data_ts = i64::MAX;
        let mut max_data_ts = i64::MIN;
        let mut physical_times = Vec::new();
        let mut node_ids = Vec::new();
        let mut local_seqs = Vec::new();

        if version == WALFileVersion::V3 && !buf.is_empty() {
            min_data_ts = read_i64_slice(buf)?;
            max_data_ts = read_i64_slice(buf)?;
            physical_times.reserve(n);
            for _ in 0..n {
                physical_times.push(read_i64_slice(buf)?);
            }
            let default_node_id = read_i16_slice(buf)?;
            node_ids = vec![default_node_id; n];
            let override_cnt_i32 = read_i32_slice(buf)?;
            if override_cnt_i32 < 0 || (override_cnt_i32 as usize).saturating_mul(6) > buf.len() {
                return Err(IoTDBError::status(
                    TSStatusCode::WalError,
                    format!("corrupted WALMetaData override_cnt: {override_cnt_i32}"),
                ));
            }
            let override_cnt = override_cnt_i32 as usize;
            let mut indices = Vec::with_capacity(override_cnt.min(1024));
            for _ in 0..override_cnt {
                indices.push(read_i32_slice(buf)? as usize);
            }
            for idx in indices {
                let val = read_i16_slice(buf)?;
                if idx < n {
                    node_ids[idx] = val;
                }
            }
            local_seqs.reserve(n);
            for _ in 0..n {
                local_seqs.push(read_i64_slice(buf)?);
            }
        }

        Ok(Self {
            first_search_index,
            buffers_size,
            memtable_ids,
            min_data_ts,
            max_data_ts,
            physical_times,
            node_ids,
            local_seqs,
        })
    }
}

/// Complete decoded contents of a `.wal` file.
#[derive(Debug, Clone, PartialEq)]
pub struct WALFileContent {
    pub version: WALFileVersion,
    pub sealed: bool,
    pub entries: Vec<WALEntry>,
    pub metadata: Option<WALMetaData>,
}

/// Reads and parses a `.wal` file from disk.
pub fn read_wal_file(path: impl AsRef<Path>) -> Result<WALFileContent> {
    let data = std::fs::read(path)?;
    read_wal_bytes(&data)
}

/// Parses a `.wal` byte buffer (V1, V2, or V3; compressed or uncompressed segments; sealed or unsealed).
pub fn read_wal_bytes(data: &[u8]) -> Result<WALFileContent> {
    if data.is_empty() {
        return Ok(WALFileContent {
            version: WALFileVersion::V3,
            sealed: false,
            entries: Vec::new(),
            metadata: None,
        });
    }

    let version = WALFileVersion::detect(data);
    let header_len = match version {
        WALFileVersion::V1 => 0,
        WALFileVersion::V2 | WALFileVersion::V3 => version.magic_bytes().len(),
    };
    if data.len() == header_len {
        return Ok(WALFileContent {
            version,
            sealed: false,
            entries: Vec::new(),
            metadata: None,
        });
    }

    // Check if sealed with tail magic + meta_size + WALMetaData.
    let magic = version.magic_bytes();
    let mut sealed = false;
    let mut metadata = None;
    let mut data_end = data.len();

    if data.len() >= header_len + 4 + magic.len() && &data[data.len() - magic.len()..] == magic {
        let size_start = data.len() - magic.len() - 4;
        let mut sz_slice = &data[size_start..size_start + 4];
        let meta_size = read_i32_slice(&mut sz_slice)?;
        if meta_size >= 0 && (meta_size as usize) <= size_start - header_len {
            let meta_start = size_start - (meta_size as usize);
            let mut meta_slice = &data[meta_start..size_start];
            if let Ok(md) = WALMetaData::deserialize_slice(&mut meta_slice, version) {
                sealed = true;
                metadata = Some(md);
                data_end = meta_start;
            }
        }
    }

    // Unpack segments (V2/V3) or raw stream (V1) into the logical entry stream.
    let mut logical_stream = Vec::new();
    if version == WALFileVersion::V1 {
        logical_stream.extend_from_slice(&data[header_len..data_end]);
    } else {
        let mut seg_cursor = &data[header_len..data_end];
        while !seg_cursor.is_empty() {
            let comp_byte = read_u8_slice(&mut seg_cursor)?;
            let comp = CompressionType::deserialize(comp_byte)?;
            let data_size = read_i32_slice(&mut seg_cursor)?;
            if data_size < 0 {
                return Err(IoTDBError::status(
                    TSStatusCode::WalError,
                    format!("negative WAL segment size: {data_size}"),
                ));
            }
            let uncompressed_size = if comp != CompressionType::Uncompressed {
                Some(read_i32_slice(&mut seg_cursor)? as usize)
            } else {
                None
            };
            let len = data_size as usize;
            if seg_cursor.len() < len {
                // Truncated tail segment (unsealed crash file): stop cleanly.
                break;
            }
            let seg_bytes = &seg_cursor[..len];
            seg_cursor = &seg_cursor[len..];

            if comp == CompressionType::Uncompressed {
                logical_stream.extend_from_slice(seg_bytes);
            } else {
                let raw = uncompress(comp, seg_bytes, uncompressed_size)?;
                logical_stream.extend_from_slice(&raw);
            }
        }
    }

    // Decode entries from the logical stream.
    let mut entries = Vec::new();
    let mut cur = logical_stream.as_slice();
    while !cur.is_empty() {
        let code = read_u8_slice(&mut cur)? as i8;
        let entry_type = WALEntryType::from_code(code)?;
        if entry_type == WALEntryType::WalFileInfoEndMarker {
            break;
        }
        if entry_type.is_signal() {
            entries.push(WALEntry::Signal(entry_type));
            continue;
        }
        let memtable_id = read_i64_slice(&mut cur)?;
        match entry_type {
            WALEntryType::InsertRowNode
            | WALEntryType::InsertTabletNode
            | WALEntryType::InsertRowsNode
            | WALEntryType::DeleteDataNode => {
                let node = deserialize_from_wal(&mut cur)?;
                entries.push(WALEntry::Info {
                    entry_type,
                    memtable_id,
                    node,
                });
            }
            WALEntryType::ContinuousSameSearchIndexSeparatorNode => {
                // PlanNodeType (i16) + search_index (i64, always -1)
                let _node_type = read_i16_slice(&mut cur)?;
                let _search_index = read_i64_slice(&mut cur)?;
                entries.push(WALEntry::SearchIndexSeparator { memtable_id });
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported WAL entry type in format parser: {other:?}"),
                ));
            }
        }
    }

    Ok(WALFileContent {
        version,
        sealed,
        entries,
        metadata,
    })
}

/// Writes IoTDB 2.0.12 compatible V2/V3 `.wal` files (`WALWriter.java` / `LogWriter.java`).
pub struct WalFileWriter {
    version: WALFileVersion,
    compression: CompressionType,
    buf: Vec<u8>,
    metadata: WALMetaData,
    closed: bool,
}

impl WalFileWriter {
    pub fn new(version: WALFileVersion, compression: CompressionType) -> Self {
        let mut buf = Vec::with_capacity(4096);
        if version != WALFileVersion::V1 {
            buf.extend_from_slice(version.magic_bytes());
        }
        Self {
            version,
            compression,
            buf,
            metadata: WALMetaData::default(),
            closed: false,
        }
    }

    /// Appends one `WALInfoEntry` (in its own segment, or batched via `write_entries`).
    pub fn write_entry(&mut self, memtable_id: i64, node: &WritePlanNode) -> Result<()> {
        self.write_entries(&[(memtable_id, node)])
    }

    /// Serializes a batch of `(memtable_id, WritePlanNode)` entries as a single WAL segment.
    pub fn write_entries(&mut self, batch: &[(i64, &WritePlanNode)]) -> Result<()> {
        if self.closed {
            return Err(IoTDBError::status(
                TSStatusCode::WalError,
                "WalFileWriter already closed",
            ));
        }
        if batch.is_empty() {
            return Ok(());
        }
        let mut segment_raw = Vec::new();
        for &(memtable_id, node) in batch {
            let start = segment_raw.len();
            let entry_type = WALEntryType::from_plan_node(node);
            write_u8(entry_type.code() as u8, &mut segment_raw)?;
            write_i64(memtable_id, &mut segment_raw)?;
            serialize_to_wal(node, &mut segment_raw)?;
            let entry_size = (segment_raw.len() - start) as i32;
            let search_idx = extract_search_index(node);
            self.metadata.add_entry(entry_size, search_idx, memtable_id);
        }
        self.write_segment(&segment_raw, true)
    }

    fn write_segment(&mut self, raw: &[u8], allow_compress: bool) -> Result<()> {
        if raw.is_empty() {
            return Ok(());
        }
        if self.version == WALFileVersion::V1 {
            self.buf.extend_from_slice(raw);
            return Ok(());
        }
        let comp = if allow_compress && self.compression != CompressionType::Uncompressed {
            self.compression
        } else {
            CompressionType::Uncompressed
        };
        if comp == CompressionType::Uncompressed {
            write_u8(CompressionType::Uncompressed.serialize(), &mut self.buf)?;
            write_i32(raw.len() as i32, &mut self.buf)?;
            self.buf.extend_from_slice(raw);
        } else {
            let compressed = compress(comp, raw)?;
            write_u8(comp.serialize(), &mut self.buf)?;
            write_i32(compressed.len() as i32, &mut self.buf)?;
            write_i32(raw.len() as i32, &mut self.buf)?;
            self.buf.extend_from_slice(&compressed);
        }
        Ok(())
    }

    /// Seals the WAL file with `WAL_FILE_INFO_END_MARKER`, `WALMetaData`, `meta_size`, and tail magic.
    pub fn close(mut self) -> Result<Vec<u8>> {
        if self.closed {
            return Ok(self.buf);
        }
        self.closed = true;
        if self.version != WALFileVersion::V1 && self.buf.len() == self.version.magic_bytes().len()
        {
            return Ok(self.buf);
        }
        let end_marker = [WALEntryType::WalFileInfoEndMarker.code() as u8];
        self.write_segment(&end_marker, false)?;

        let mut meta_bytes = Vec::new();
        self.metadata.serialize(self.version, &mut meta_bytes)?;
        self.buf.extend_from_slice(&meta_bytes);
        write_i32(meta_bytes.len() as i32, &mut self.buf)?;
        self.buf.extend_from_slice(self.version.magic_bytes());
        Ok(self.buf)
    }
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

/// Dumps a `WALFileContent` into canonical JSON matching `java-harness wal-dump`.
pub fn dump_wal_to_json(content: &WALFileContent) -> Value {
    let entries_json: Vec<Value> = content
        .entries
        .iter()
        .filter_map(|e| match e {
            WALEntry::Signal(_) => None,
            WALEntry::SearchIndexSeparator { memtable_id } => Some(json!({
                "memtable_id": *memtable_id,
                "node": { "kind": "CONTINUOUS_SAME_SEARCH_INDEX_SEPARATOR" },
            })),
            WALEntry::Info {
                memtable_id, node, ..
            } => Some(json!({
                "memtable_id": *memtable_id,
                "node": plan_node_to_json(node),
            })),
        })
        .collect();
    json!({
        "version": content.version.as_str(),
        "entries": entries_json,
    })
}

fn insert_row_to_json(kind: &str, r: &InsertRowNode, categories: Option<&[&str]>) -> Value {
    let cols: Vec<Value> = r
        .schemas
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let val = match &r.values[i] {
                Some(v) => v.to_canonical_json(),
                None => Value::Null,
            };
            let mut obj = json!({
                "name": s.measurement_name,
                "type": s.data_type.as_java_name(),
                "value": val,
            });
            if let Some(cats) = categories {
                obj["category"] = json!(cats[i]);
            }
            obj
        })
        .collect();
    json!({
        "kind": kind,
        "device": r.device_path,
        "aligned": r.is_aligned,
        "time": r.time,
        "columns": cols,
    })
}

fn insert_tablet_to_json(kind: &str, t: &InsertTabletNode, categories: Option<&[&str]>) -> Value {
    let cols: Vec<Value> = t
        .schemas
        .iter()
        .enumerate()
        .map(|(c, s)| {
            let vals: Vec<Value> = t.columns[c]
                .iter()
                .map(|v_opt| match v_opt {
                    Some(v) => v.to_canonical_json(),
                    None => Value::Null,
                })
                .collect();
            let mut obj = json!({
                "name": s.measurement_name,
                "type": s.data_type.as_java_name(),
                "values": vals,
            });
            if let Some(cats) = categories {
                obj["category"] = json!(cats[c]);
            }
            obj
        })
        .collect();
    json!({
        "kind": kind,
        "device": t.device_path,
        "aligned": t.is_aligned,
        "times": t.times,
        "columns": cols,
    })
}

fn cat_name(c: iotdb_plan_serde::TsTableColumnCategory) -> &'static str {
    match c {
        iotdb_plan_serde::TsTableColumnCategory::Tag => "TAG",
        iotdb_plan_serde::TsTableColumnCategory::Attribute => "ATTRIBUTE",
        iotdb_plan_serde::TsTableColumnCategory::Time => "TIME",
        iotdb_plan_serde::TsTableColumnCategory::Field => "FIELD",
    }
}

fn plan_node_to_json(node: &WritePlanNode) -> Value {
    match node {
        WritePlanNode::InsertRow(r) => insert_row_to_json("INSERT_ROW", r, None),
        WritePlanNode::RelationalInsertRow(r) => {
            let cats: Vec<&str> = r.column_categories.iter().map(|&c| cat_name(c)).collect();
            insert_row_to_json("RELATIONAL_INSERT_ROW", &r.inner, Some(&cats))
        }
        WritePlanNode::InsertTablet(t) => insert_tablet_to_json("INSERT_TABLET", t, None),
        WritePlanNode::RelationalInsertTablet(t) => {
            let cats: Vec<&str> = t.column_categories.iter().map(|&c| cat_name(c)).collect();
            insert_tablet_to_json("RELATIONAL_INSERT_TABLET", &t.inner, Some(&cats))
        }
        WritePlanNode::InsertRows(rs) => {
            let rows: Vec<Value> = rs
                .rows
                .iter()
                .map(|r| insert_row_to_json("INSERT_ROW", r, None))
                .collect();
            json!({
                "kind": "INSERT_ROWS",
                "rows": rows,
            })
        }
        WritePlanNode::RelationalInsertRows(rs) => {
            let rows: Vec<Value> = rs
                .rows
                .iter()
                .map(|r| {
                    let cats: Vec<&str> =
                        r.column_categories.iter().map(|&c| cat_name(c)).collect();
                    insert_row_to_json("RELATIONAL_INSERT_ROW", &r.inner, Some(&cats))
                })
                .collect();
            json!({
                "kind": "RELATIONAL_INSERT_ROWS",
                "rows": rows,
            })
        }
        WritePlanNode::DeleteData(DeleteDataNode {
            paths,
            start_time,
            end_time,
            ..
        }) => json!({
            "kind": "DELETE_DATA",
            "paths": paths,
            "start_time": start_time,
            "end_time": end_time,
        }),
    }
}
