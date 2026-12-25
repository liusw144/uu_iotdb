// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/TsFileSequenceReader.java#TsFileSequenceReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/LazyTsFileDeviceIterator.java#LazyTsFileDeviceIterator
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/chunk/ChunkReader.java#ChunkReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/page/PageReader.java#PageReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/Chunk.java#Chunk
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/BatchData.java#BatchData

pub mod aligned;
pub mod query;
pub mod table;

pub use aligned::{
    AlignedBatchData, AlignedChunkReader, AlignedPageReader, TimePageReader, ValuePageReader,
};
pub use query::{Pagination, QueryStats, SeriesQueryResult};
pub use table::{DeviceTableModelReader, ResultSetMetadata, TableResultSet, TableRow};

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use serde_json::{json, Value};

use crate::compress::uncompress;
use crate::config::TSFileConfig;
use crate::constant::{MetaMarker, TsFileConstant};
use crate::device_id::DeviceID;
use crate::encoding::get_decoder_by_type;
use crate::encrypt::{
    EncryptAlgorithm, EncryptConfig, PROP_ENCRYPT_IV, PROP_ENCRYPT_KEY_CHECK, PROP_ENCRYPT_TYPE,
};
use crate::enums::{MetadataIndexNodeType, TSDataType};
use crate::error::{Result, TsFileError};
use crate::header::{ChunkHeader, PageHeader};
use crate::metadata::{
    AlignedChunkMetadata, ChunkMetadata, MetadataIndexEntry, MetadataIndexNode, TableSchema,
    TimeRange, TimeseriesMetadata, TsFileMetadata,
};
use crate::statistics::Statistics;
use crate::utils::binary::Binary;
use crate::utils::date::format_date;
use crate::utils::io::read_i32_slice;
use crate::utils::varint::read_unsigned_var_int_slice;

/// Typed scalar value read from a TsFile page.
#[derive(Debug, Clone, PartialEq)]
pub enum TsValue {
    Boolean(bool),
    Int32(i32),
    Date(i32),
    Int64(i64),
    Timestamp(i64),
    Float(f32),
    Double(f64),
    Text(Binary),
    String(Binary),
    Blob(Binary),
}

/// Formats `f32` matching Java `Float.toString` / `ValueJsonCodec.formatFloat`.
pub fn format_java_f32(v: f32) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        };
    }
    if v.to_bits() == 0x8000_0000 {
        return "-0.0".to_string();
    }
    let mut s = v.to_string();
    if !s.contains('.') && !s.contains('e') && !s.contains('E') {
        s.push_str(".0");
    }
    s.replace('e', "E")
}

/// Formats `f64` matching Java `Double.toString` / `ValueJsonCodec.formatDouble`.
pub fn format_java_f64(v: f64) -> String {
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v.is_sign_positive() {
            "Infinity".to_string()
        } else {
            "-Infinity".to_string()
        };
    }
    if v.to_bits() == 0x8000_0000_0000_0000 {
        return "-0.0".to_string();
    }
    let mut s = v.to_string();
    if !s.contains('.') && !s.contains('e') && !s.contains('E') {
        s.push_str(".0");
    }
    s.replace('e', "E")
}

fn encode_hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    for &b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

impl TsValue {
    /// Converts to canonical Section 7.2 JSON representation matching `ValueJsonCodec.toJsonNode`.
    pub fn to_canonical_json(&self) -> Value {
        match self {
            Self::Boolean(b) => Value::Bool(*b),
            Self::Int32(v) => json!(*v),
            Self::Date(v) => Value::String(format_date(*v)),
            Self::Int64(v) | Self::Timestamp(v) => json!(*v),
            Self::Float(v) => Value::String(format_java_f32(*v)),
            Self::Double(v) => Value::String(format_java_f64(*v)),
            Self::Text(b) | Self::String(b) => {
                Value::String(String::from_utf8_lossy(b.values()).into_owned())
            }
            Self::Blob(b) => Value::String(encode_hex_lower(b.values())),
        }
    }
}

/// Columnar batch of `(timestamp, value)` points decoded from a page (`BatchData.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct BatchData {
    pub data_type: TSDataType,
    pub times: Vec<i64>,
    pub values: Vec<Option<TsValue>>,
}

impl BatchData {
    pub fn new(data_type: TSDataType) -> Self {
        Self {
            data_type,
            times: Vec::new(),
            values: Vec::new(),
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.times.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.times.is_empty()
    }
}

/// In-memory chunk (`Chunk.java`): header + raw compressed page stream + statistics.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub header: ChunkHeader,
    pub data: Vec<u8>,
    pub statistics: Statistics,
    pub delete_intervals: Vec<TimeRange>,
}

/// Non-aligned page reader (`PageReader.java`).
#[derive(Debug, Clone)]
pub struct PageReader {
    pub page_header: PageHeader,
    pub data_type: TSDataType,
    pub value_encoding: crate::enums::TSEncoding,
    pub time_encoding: crate::enums::TSEncoding,
    pub uncompressed_data: Vec<u8>,
    pub delete_intervals: Vec<TimeRange>,
}

impl PageReader {
    pub fn new(
        page_header: PageHeader,
        uncompressed_data: Vec<u8>,
        data_type: TSDataType,
        value_encoding: crate::enums::TSEncoding,
        time_encoding: crate::enums::TSEncoding,
        delete_intervals: Vec<TimeRange>,
    ) -> Self {
        Self {
            page_header,
            data_type,
            value_encoding,
            time_encoding,
            uncompressed_data,
            delete_intervals,
        }
    }

    fn is_deleted(&self, timestamp: i64) -> bool {
        self.delete_intervals
            .iter()
            .any(|r| timestamp >= r.min && timestamp <= r.max)
    }

    /// Decodes all non-deleted `(timestamp, value)` pairs in this page.
    pub fn get_all_satisfied_page_data(&self) -> Result<BatchData> {
        let mut cursor = self.uncompressed_data.as_slice();
        let time_len = read_unsigned_var_int_slice(&mut cursor)? as usize;
        if cursor.len() < time_len {
            return Err(TsFileError::UnexpectedEof {
                needed: time_len,
                remaining: cursor.len(),
            });
        }
        let mut time_buf = &cursor[..time_len];
        let mut value_buf = &cursor[time_len..];

        let mut time_dec = get_decoder_by_type(self.time_encoding, TSDataType::Int64)?;
        let mut val_dec = get_decoder_by_type(self.value_encoding, self.data_type)?;

        let mut batch = BatchData::new(self.data_type);
        while time_dec.has_next(&mut time_buf)? {
            let t = time_dec.read_i64(&mut time_buf)?;
            let v = match self.data_type {
                TSDataType::Boolean => TsValue::Boolean(val_dec.read_bool(&mut value_buf)?),
                TSDataType::Int32 => TsValue::Int32(val_dec.read_i32(&mut value_buf)?),
                TSDataType::Date => TsValue::Date(val_dec.read_i32(&mut value_buf)?),
                TSDataType::Int64 => TsValue::Int64(val_dec.read_i64(&mut value_buf)?),
                TSDataType::Timestamp => TsValue::Timestamp(val_dec.read_i64(&mut value_buf)?),
                TSDataType::Float => TsValue::Float(val_dec.read_f32(&mut value_buf)?),
                TSDataType::Double => TsValue::Double(val_dec.read_f64(&mut value_buf)?),
                TSDataType::Text => TsValue::Text(val_dec.read_binary(&mut value_buf)?),
                TSDataType::String => TsValue::String(val_dec.read_binary(&mut value_buf)?),
                TSDataType::Blob | TSDataType::Object => {
                    TsValue::Blob(val_dec.read_binary(&mut value_buf)?)
                }
                other => {
                    return Err(TsFileError::InvalidArgument(format!(
                        "unsupported PageReader data type: {other:?}"
                    )));
                }
            };
            if !self.is_deleted(t) {
                batch.times.push(t);
                batch.values.push(Some(v));
            }
        }
        Ok(batch)
    }
}

/// Non-aligned chunk reader (`ChunkReader.java`).
#[derive(Debug, Clone)]
pub struct ChunkReader {
    pub chunk_header: ChunkHeader,
    page_readers: Vec<PageReader>,
    next_idx: usize,
}

impl ChunkReader {
    pub fn new(chunk: &Chunk) -> Result<Self> {
        let mut buf = chunk.data.as_slice();
        let single_page = MetaMarker::is_single_page_chunk(chunk.header.chunk_type);
        let time_encoding = TSFileConfig::default().time_encoding;
        let mut page_readers = Vec::new();

        while !buf.is_empty() {
            let page_header = if single_page {
                PageHeader::deserialize_with_chunk_statistics(&mut buf, &chunk.statistics)?
            } else {
                PageHeader::deserialize(&mut buf, chunk.header.data_type, true)?
            };
            let comp_len = page_header.compressed_size as usize;
            if buf.len() < comp_len {
                return Err(TsFileError::UnexpectedEof {
                    needed: comp_len,
                    remaining: buf.len(),
                });
            }
            let comp_bytes = &buf[..comp_len];
            buf = &buf[comp_len..];

            if page_header.uncompressed_size == 0 {
                continue;
            }
            if page_header.uncompressed_size < 0
                || page_header.compressed_size < 0
                || page_header.uncompressed_size > 64 * 1024 * 1024
            {
                return Err(TsFileError::Corrupted(format!(
                    "invalid page size: uncompressed={}, compressed={}",
                    page_header.uncompressed_size, page_header.compressed_size
                )));
            }
            let uncompressed = uncompress(
                chunk.header.compression_type,
                comp_bytes,
                Some(page_header.uncompressed_size as usize),
            )?;
            page_readers.push(PageReader::new(
                page_header,
                uncompressed,
                chunk.header.data_type,
                chunk.header.encoding_type,
                time_encoding,
                chunk.delete_intervals.clone(),
            ));
        }

        Ok(Self {
            chunk_header: chunk.header.clone(),
            page_readers,
            next_idx: 0,
        })
    }

    #[inline]
    pub fn has_next_satisfied_page(&self) -> bool {
        self.next_idx < self.page_readers.len()
    }

    pub fn next_page_data(&mut self) -> Result<Option<BatchData>> {
        if self.next_idx >= self.page_readers.len() {
            return Ok(None);
        }
        let batch = self.page_readers[self.next_idx].get_all_satisfied_page_data()?;
        self.next_idx += 1;
        Ok(Some(batch))
    }

    pub fn page_count(&self) -> usize {
        self.page_readers.len()
    }
}

/// Backing byte storage for [`TsFileSequenceReader`].
///
/// `File` performs positional reads of only the byte ranges a query actually needs
/// (metadata index nodes, timeseries metadata, and individual chunks), so opening a
/// TsFile no longer loads the whole file into memory.
#[derive(Debug, Clone)]
enum ByteSource {
    Memory(Arc<Vec<u8>>),
    File { file: Arc<File>, len: u64 },
}

/// Bytes read ahead when decoding a chunk header of unknown length.
const CHUNK_HEADER_PREFETCH: usize = 4096;

impl ByteSource {
    fn len(&self) -> u64 {
        match self {
            ByteSource::Memory(d) => d.len() as u64,
            ByteSource::File { len, .. } => *len,
        }
    }

    /// Returns bytes `[start, end)`; borrows for in-memory sources, reads for file sources.
    fn read_range(&self, start: u64, end: u64) -> Result<Cow<'_, [u8]>> {
        if end < start || end > self.len() {
            return Err(TsFileError::Corrupted(format!(
                "invalid TsFile byte range [{start}, {end}) for file len {}",
                self.len()
            )));
        }
        match self {
            ByteSource::Memory(d) => Ok(Cow::Borrowed(&d[start as usize..end as usize])),
            ByteSource::File { file, .. } => {
                let mut buf = vec![0u8; (end - start) as usize];
                read_exact_at(file, &mut buf, start)?;
                Ok(Cow::Owned(buf))
            }
        }
    }
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    file.read_exact_at(buf, offset)
}

#[cfg(windows)]
fn read_exact_at(file: &File, mut buf: &mut [u8], mut offset: u64) -> std::io::Result<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        match file.seek_read(buf, offset) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "failed to fill whole buffer",
                ))
            }
            Ok(n) => {
                buf = &mut buf[n..];
                offset += n as u64;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn read_exact_at(file: &File, buf: &mut [u8], offset: u64) -> std::io::Result<()> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = file.try_clone()?;
    f.seek(SeekFrom::Start(offset))?;
    f.read_exact(buf)
}

/// Sequential / random-access TsFile reader (`TsFileSequenceReader.java`).
#[derive(Debug, Clone)]
pub struct TsFileSequenceReader {
    data: ByteSource,
    version: u8,
    file_metadata_pos: usize,
    file_metadata_size: usize,
    file_metadata: TsFileMetadata,
    decrypt_config: Option<EncryptConfig>,
}

impl TsFileSequenceReader {
    /// Opens a TsFile for random access. Only the head/tail magic and the file metadata
    /// are read up front; chunks and index nodes are read on demand.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Self::from_source(
            ByteSource::File {
                file: Arc::new(file),
                len,
            },
            None,
        )
    }

    /// Opens an encrypted TsFile using the provided [`EncryptConfig`] (validating algorithm and key).
    pub fn open_encrypted(path: impl AsRef<Path>, key: [u8; 16]) -> Result<Self> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Self::from_source(
            ByteSource::File {
                file: Arc::new(file),
                len,
            },
            Some(key),
        )
    }

    pub fn from_bytes(data: Vec<u8>) -> Result<Self> {
        Self::from_source(ByteSource::Memory(Arc::new(data)), None)
    }

    /// Opens an encrypted in-memory TsFile using the provided 16-byte key.
    pub fn from_bytes_encrypted(data: Vec<u8>, key: [u8; 16]) -> Result<Self> {
        Self::from_source(ByteSource::Memory(Arc::new(data)), Some(key))
    }

    fn from_source(data: ByteSource, decrypt_key: Option<[u8; 16]>) -> Result<Self> {
        let magic = TsFileConstant::MAGIC_BYTES;
        let mlen = magic.len() as u64;
        let total = data.len();
        let min_len = mlen + 1 + 4 + mlen;
        if total < min_len {
            return Err(TsFileError::Corrupted(format!(
                "TsFile too small: {total} bytes"
            )));
        }
        let head = data.read_range(0, mlen + 1)?;
        if &head[..magic.len()] != magic {
            return Err(TsFileError::Corrupted("invalid TsFile head magic".into()));
        }
        let version = head[magic.len()];
        if !(TsFileConstant::VERSION_NUMBER_V3..=TsFileConstant::VERSION_NUMBER).contains(&version)
        {
            return Err(TsFileError::Corrupted(format!(
                "unsupported TsFile version: {version}"
            )));
        }
        let tail_start = total - mlen;
        let tail = data.read_range(tail_start - 4, total)?;
        if &tail[4..] != magic {
            return Err(TsFileError::Corrupted("invalid TsFile tail magic".into()));
        }
        let mut size_slice = &tail[..4];
        let meta_size = read_i32_slice(&mut size_slice)?;
        if meta_size < 0 || (meta_size as u64) > tail_start - 4 {
            return Err(TsFileError::Corrupted(format!(
                "invalid TsFileMetadata size: {meta_size}"
            )));
        }
        let file_metadata_size = meta_size as usize;
        let file_metadata_pos = (tail_start - 4) as usize - file_metadata_size;
        let meta_buf = data.read_range(
            file_metadata_pos as u64,
            (file_metadata_pos + file_metadata_size) as u64,
        )?;
        let mut meta_slice: &[u8] = &meta_buf;
        let file_metadata = TsFileMetadata::deserialize_slice(&mut meta_slice, version, true)?;
        drop(meta_buf);

        let decrypt_config = resolve_decrypt_config(&file_metadata, decrypt_key)?;

        Ok(Self {
            data,
            version,
            file_metadata_pos,
            file_metadata_size,
            file_metadata,
            decrypt_config,
        })
    }

    /// Returns the transparent encryption algorithm declared in this TsFile's metadata.
    pub fn encryption_algorithm(&self) -> EncryptAlgorithm {
        self.decrypt_config
            .as_ref()
            .map(|c| c.algorithm)
            .unwrap_or(EncryptAlgorithm::Unencrypted)
    }

    #[inline]
    pub const fn version_number(&self) -> u8 {
        self.version
    }

    #[inline]
    pub const fn file_metadata_pos(&self) -> usize {
        self.file_metadata_pos
    }

    #[inline]
    pub const fn file_metadata_size(&self) -> usize {
        self.file_metadata_size
    }

    #[inline]
    pub const fn file_metadata(&self) -> &TsFileMetadata {
        &self.file_metadata
    }

    #[inline]
    pub fn table_schema_map(&self) -> &BTreeMap<String, TableSchema> {
        &self.file_metadata.table_schema_map
    }

    fn slice_range(&self, start: i64, end: i64) -> Result<Cow<'_, [u8]>> {
        if start < 0 || end < start {
            return Err(TsFileError::Corrupted(format!(
                "invalid TsFile byte range [{start}, {end}) for file len {}",
                self.data.len()
            )));
        }
        self.data.read_range(start as u64, end as u64)
    }

    fn read_metadata_index_node(
        &self,
        start: i64,
        end: i64,
        is_device_level: bool,
    ) -> Result<MetadataIndexNode> {
        let buf = self.slice_range(start, end)?;
        let mut slice: &[u8] = &buf;
        MetadataIndexNode::deserialize_slice(&mut slice, is_device_level, self.version)
    }

    fn collect_devices_from_node(
        &self,
        node: &MetadataIndexNode,
        out: &mut Vec<(DeviceID, i64, i64)>,
    ) -> Result<()> {
        for (i, child) in node.children.iter().enumerate() {
            let child_start = child.offset();
            let child_end = if i + 1 < node.children.len() {
                node.children[i + 1].offset()
            } else {
                node.end_offset
            };
            match node.node_type {
                MetadataIndexNodeType::InternalDevice => {
                    let sub = self.read_metadata_index_node(child_start, child_end, true)?;
                    self.collect_devices_from_node(&sub, out)?;
                }
                MetadataIndexNodeType::LeafDevice => {
                    if let MetadataIndexEntry::Device(d) = child {
                        out.push((d.device_id.clone(), child_start, child_end));
                    }
                }
                _ => {
                    return Err(TsFileError::Corrupted(format!(
                        "unexpected node type in device index tree: {:?}",
                        node.node_type
                    )));
                }
            }
        }
        Ok(())
    }

    pub fn is_measurement_root_aligned_pub(&self, start: i64, end: i64) -> Result<bool> {
        self.is_measurement_root_aligned(start, end)
    }

    fn is_measurement_root_aligned(&self, start: i64, end: i64) -> Result<bool> {
        let node = self.read_metadata_index_node(start, end, false)?;
        let Some(first) = node.children.first() else {
            return Ok(false);
        };
        Ok(matches!(first, MetadataIndexEntry::Measurement(m) if m.name.is_empty()))
    }

    /// Returns all `(DeviceID, is_aligned)` entries in the file (`getAllDevicesIteratorWithIsAligned`).
    pub fn all_devices_with_is_aligned(&self) -> Result<Vec<(DeviceID, bool)>> {
        let mut raw = Vec::new();
        for root_node in self.file_metadata.table_metadata_index_node_map.values() {
            self.collect_devices_from_node(root_node, &mut raw)?;
        }
        let mut result = Vec::with_capacity(raw.len());
        for (dev, start, end) in raw {
            let aligned = self.is_measurement_root_aligned(start, end)?;
            result.push((dev, aligned));
        }
        Ok(result)
    }

    /// Returns all devices belonging to a specific table in index order.
    pub fn devices_for_table(&self, table_name: &str) -> Result<Vec<DeviceID>> {
        let lower = table_name.to_ascii_lowercase();
        let Some(root_node) = self.file_metadata.table_metadata_index_node_map.get(&lower) else {
            return Ok(Vec::new());
        };
        let mut raw = Vec::new();
        self.collect_devices_from_node(root_node, &mut raw)?;
        Ok(raw.into_iter().map(|(dev, _, _)| dev).collect())
    }

    fn collect_timeseries_metadata_from_node(
        &self,
        node: &MetadataIndexNode,
        need_chunk_metadata: bool,
        out: &mut Vec<TimeseriesMetadata>,
    ) -> Result<()> {
        for (i, child) in node.children.iter().enumerate() {
            let child_start = child.offset();
            let child_end = if i + 1 < node.children.len() {
                node.children[i + 1].offset()
            } else {
                node.end_offset
            };
            match node.node_type {
                MetadataIndexNodeType::InternalMeasurement => {
                    let sub = self.read_metadata_index_node(child_start, child_end, false)?;
                    self.collect_timeseries_metadata_from_node(&sub, need_chunk_metadata, out)?;
                }
                MetadataIndexNodeType::LeafMeasurement => {
                    let buf = self.slice_range(child_start, child_end)?;
                    let mut sub: &[u8] = &buf;
                    while !sub.is_empty() {
                        out.push(TimeseriesMetadata::deserialize_slice(
                            &mut sub,
                            need_chunk_metadata,
                        )?);
                    }
                }
                _ => {
                    return Err(TsFileError::Corrupted(format!(
                        "unexpected node type in measurement index tree: {:?}",
                        node.node_type
                    )));
                }
            }
        }
        Ok(())
    }

    /// Locates the device's measurement root offset `[start, end)` in the metadata index tree
    /// via $O(\log D)$ B-tree binary search (`MetadataIndexNode::get_device_child_entry`).
    pub fn find_device_measurement_node_range(
        &self,
        device_id: &DeviceID,
    ) -> Result<Option<(i64, i64)>> {
        let owned_sa;
        let target_sa = match device_id {
            DeviceID::StringArray(sa) => sa,
            DeviceID::Plain(p) => {
                owned_sa = p.to_string_array_device_id()?;
                &owned_sa
            }
        };

        // Fast path: check the primary table root matching `device_id.table_name()` (or `""`).
        let primary_key = device_id.table_name();
        if let Some(root) = self
            .file_metadata
            .get_table_metadata_index_node(primary_key)
        {
            if let Some(range) = self.search_device_in_tree(root, target_sa, device_id)? {
                return Ok(Some(range));
            }
        }

        // Secondary check across any remaining table roots (each is still O(log D)).
        for (tname, root) in &self.file_metadata.table_metadata_index_node_map {
            if tname == primary_key || tname.is_empty() && primary_key.is_empty() {
                continue;
            }
            if let Some(range) = self.search_device_in_tree(root, target_sa, device_id)? {
                return Ok(Some(range));
            }
        }
        Ok(None)
    }

    fn search_device_in_tree(
        &self,
        root: &MetadataIndexNode,
        target_sa: &crate::device_id::StringArrayDeviceID,
        raw_device: &DeviceID,
    ) -> Result<Option<(i64, i64)>> {
        // Legacy v3 TsFiles store PlainDeviceID keys sorted by Java UTF-16 string order,
        // which can differ slightly from StringArrayDeviceID segment order on multi-dot paths;
        // for v3 files fall back to exact node scan.
        if self.version == TsFileConstant::VERSION_NUMBER_V3 {
            let mut raw = Vec::new();
            self.collect_devices_from_node(root, &mut raw)?;
            for (dev, start, end) in raw {
                if &dev == raw_device {
                    return Ok(Some((start, end)));
                }
            }
            return Ok(None);
        }

        let mut current: std::borrow::Cow<'_, MetadataIndexNode> = std::borrow::Cow::Borrowed(root);
        loop {
            match current.node_type {
                MetadataIndexNodeType::InternalDevice => {
                    let Some((entry, child_end)) = current.get_device_child_entry(target_sa, false)
                    else {
                        return Ok(None);
                    };
                    if let MetadataIndexEntry::Device(d) = entry {
                        if let DeviceID::StringArray(first_sa) = &d.device_id {
                            if target_sa < first_sa {
                                return Ok(None);
                            }
                        }
                    }
                    let next = self.read_metadata_index_node(entry.offset(), child_end, true)?;
                    current = std::borrow::Cow::Owned(next);
                }
                MetadataIndexNodeType::LeafDevice => {
                    let Some((entry, child_end)) = current.get_device_child_entry(target_sa, true)
                    else {
                        return Ok(None);
                    };
                    return Ok(Some((entry.offset(), child_end)));
                }
                _ => {
                    return Err(TsFileError::Corrupted(format!(
                        "unexpected node type in device index tree: {:?}",
                        current.node_type
                    )));
                }
            }
        }
    }

    /// Reads the `TimeseriesMetadata` (including `ChunkMetadata` list when `need_chunk_metadata`
    /// is true) of a single `measurement` under a device's measurement index root `[start, end)`
    /// via $O(\log M)$ B-tree binary search.
    pub fn read_single_measurement_from_root(
        &self,
        start: i64,
        end: i64,
        measurement: &str,
        need_chunk_metadata: bool,
    ) -> Result<Option<TimeseriesMetadata>> {
        let mut current = self.read_metadata_index_node(start, end, false)?;
        loop {
            match current.node_type {
                MetadataIndexNodeType::InternalMeasurement => {
                    let Some((entry, child_end)) =
                        current.get_measurement_child_entry(measurement, false)
                    else {
                        return Ok(None);
                    };
                    if let MetadataIndexEntry::Measurement(m) = entry {
                        if crate::device_id::compare_java_str(measurement, &m.name)
                            == std::cmp::Ordering::Less
                        {
                            return Ok(None);
                        }
                    }
                    current = self.read_metadata_index_node(entry.offset(), child_end, false)?;
                }
                MetadataIndexNodeType::LeafMeasurement => {
                    let Some((entry, child_end)) =
                        current.get_measurement_child_entry(measurement, false)
                    else {
                        return Ok(None);
                    };
                    if let MetadataIndexEntry::Measurement(m) = entry {
                        if crate::device_id::compare_java_str(measurement, &m.name)
                            == std::cmp::Ordering::Less
                        {
                            return Ok(None);
                        }
                    }
                    let buf = self.slice_range(entry.offset(), child_end)?;
                    let mut sub: &[u8] = &buf;
                    let mut merged: Option<TimeseriesMetadata> = None;
                    while !sub.is_empty() {
                        let tsm =
                            TimeseriesMetadata::deserialize_slice(&mut sub, need_chunk_metadata)?;
                        match crate::device_id::compare_java_str(&tsm.measurement_id, measurement) {
                            std::cmp::Ordering::Less => continue,
                            std::cmp::Ordering::Equal => match &mut merged {
                                None => merged = Some(tsm),
                                Some(existing) => {
                                    existing.chunk_metadata_list.extend(tsm.chunk_metadata_list);
                                }
                            },
                            std::cmp::Ordering::Greater => break,
                        }
                    }
                    return Ok(merged);
                }
                _ => {
                    return Err(TsFileError::Corrupted(format!(
                        "unexpected node type in measurement index tree: {:?}",
                        current.node_type
                    )));
                }
            }
        }
    }

    /// Reads `(time_chunk_metadata, Option<value_chunk_metadata>)` pairs for a single aligned
    /// `measurement` under `[start, end)` in $O(\log M)$ index lookups without reading unrelated
    /// value columns.
    pub fn read_aligned_single_measurement_from_root(
        &self,
        start: i64,
        end: i64,
        measurement: &str,
    ) -> Result<Option<(TSDataType, Vec<AlignedChunkMetadata>)>> {
        let Some(time_tsm) = self.read_single_measurement_from_root(start, end, "", true)? else {
            return Ok(None);
        };
        let Some(val_tsm) =
            self.read_single_measurement_from_root(start, end, measurement, true)?
        else {
            return Ok(None);
        };
        let data_type = val_tsm
            .chunk_metadata_list
            .first()
            .map(|c| c.data_type)
            .unwrap_or(val_tsm.data_type);
        let mut out = Vec::with_capacity(time_tsm.chunk_metadata_list.len());
        for (i, time_cm) in time_tsm.chunk_metadata_list.into_iter().enumerate() {
            let v = val_tsm.chunk_metadata_list.get(i).and_then(|cm| {
                if cm.statistics.count() == 0 {
                    None
                } else {
                    Some(cm.clone())
                }
            });
            out.push(AlignedChunkMetadata::new(time_cm, vec![v]));
        }
        Ok(Some((data_type, out)))
    }

    /// Reads all `TimeseriesMetadata` belonging to `device_id`.
    pub fn read_device_timeseries_metadata(
        &self,
        device_id: &DeviceID,
        need_chunk_metadata: bool,
    ) -> Result<Vec<TimeseriesMetadata>> {
        let Some((start, end)) = self.find_device_measurement_node_range(device_id)? else {
            return Ok(Vec::new());
        };
        let root = self.read_metadata_index_node(start, end, false)?;
        let mut out = Vec::new();
        self.collect_timeseries_metadata_from_node(&root, need_chunk_metadata, &mut out)?;
        Ok(out)
    }

    /// Mirrors `TsFileSequenceReader.readChunkMetadataInDevice(IDeviceID)`.
    pub fn read_chunk_metadata_in_device(
        &self,
        device_id: &DeviceID,
    ) -> Result<BTreeMap<String, Vec<ChunkMetadata>>> {
        let tsm_list = self.read_device_timeseries_metadata(device_id, true)?;
        let mut map: BTreeMap<String, Vec<ChunkMetadata>> = BTreeMap::new();
        for tsm in tsm_list {
            map.entry(tsm.measurement_id)
                .or_default()
                .extend(tsm.chunk_metadata_list);
        }
        Ok(map)
    }

    /// Mirrors `TsFileSequenceReader.getAlignedChunkMetadata(IDeviceID, boolean)`.
    pub fn get_aligned_chunk_metadata(
        &self,
        device_id: &DeviceID,
        ignore_all_null_rows: bool,
    ) -> Result<Vec<AlignedChunkMetadata>> {
        let tsm_list = self.read_device_timeseries_metadata(device_id, true)?;
        if tsm_list.is_empty() {
            return Ok(Vec::new());
        }
        let time_tsm = &tsm_list[0];
        if !time_tsm.measurement_id.is_empty() {
            return Err(TsFileError::InvalidArgument(format!(
                "device {device_id} is not an aligned device"
            )));
        }
        let value_tsms = &tsm_list[1..];
        let mut res = Vec::with_capacity(time_tsm.chunk_metadata_list.len());
        for (i, time_cm) in time_tsm.chunk_metadata_list.iter().enumerate() {
            if value_tsms.is_empty() {
                res.push(AlignedChunkMetadata::new(time_cm.clone(), Vec::new()));
                continue;
            }
            let mut val_cms: Vec<Option<ChunkMetadata>> = Vec::with_capacity(value_tsms.len());
            let mut exists = false;
            for vtsm in value_tsms {
                let v = vtsm.chunk_metadata_list.get(i).and_then(|cm| {
                    if cm.statistics.count() == 0 {
                        None
                    } else {
                        Some(cm.clone())
                    }
                });
                if v.is_some() {
                    exists = true;
                }
                val_cms.push(v);
            }
            if !ignore_all_null_rows || exists {
                res.push(AlignedChunkMetadata::new(time_cm.clone(), val_cms));
            }
        }
        Ok(res)
    }

    /// Mirrors `TsFileSequenceReader.readMemChunk(ChunkMetadata)`.
    pub fn read_mem_chunk(&self, chunk_meta: &ChunkMetadata) -> Result<Chunk> {
        let offset = chunk_meta.offset_of_chunk_header;
        let total = self.data.len();
        if offset < 0 || (offset as u64) >= total {
            return Err(TsFileError::Corrupted(format!(
                "invalid chunk offset: {offset}"
            )));
        }
        let offset = offset as u64;
        let remaining = total - offset;

        // Decode the variable-length chunk header from a bounded prefetch window,
        // widening to the rest of the file only if the header does not fit.
        let prefetch_end = offset + remaining.min(CHUNK_HEADER_PREFETCH as u64);
        let mut window = self.data.read_range(offset, prefetch_end)?;
        let (header, header_len) = loop {
            let mut slice: &[u8] = &window;
            let before = slice.len();
            match ChunkHeader::deserialize_with_marker(&mut slice) {
                Ok(h) => break (h, before - slice.len()),
                Err(e) => {
                    if window.len() as u64 >= remaining {
                        return Err(e);
                    }
                    window = self.data.read_range(offset, total)?;
                }
            }
        };

        let data_size = header.data_size as usize;
        let data_start = offset + header_len as u64;
        let available = total - data_start;
        if (data_size as u64) > available {
            return Err(TsFileError::UnexpectedEof {
                needed: data_size,
                remaining: available as usize,
            });
        }
        let raw_data = if header_len + data_size <= window.len() {
            window[header_len..header_len + data_size].to_vec()
        } else {
            self.data
                .read_range(data_start, data_start + data_size as u64)?
                .into_owned()
        };
        let data = match &self.decrypt_config {
            Some(cfg) => cfg.apply_ctr(offset, &raw_data),
            None => raw_data,
        };
        Ok(Chunk {
            header,
            data,
            statistics: chunk_meta.statistics.clone(),
            delete_intervals: chunk_meta.delete_intervals.clone(),
        })
    }

    /// Dumps this TsFile into the canonical Section 7.2 JSON format matching `java-harness dump-tsfile`.
    pub fn dump_to_canonical_json(&self) -> Result<Value> {
        let mut devices = self.all_devices_with_is_aligned()?;
        devices.sort_by_key(|a| a.0.to_string());

        let mut devices_arr = Vec::with_capacity(devices.len());
        for (device_id, aligned) in devices {
            let mut series_arr = Vec::new();
            if !aligned {
                let cm_map = self.read_chunk_metadata_in_device(&device_id)?;
                for (measurement, cms) in cm_map {
                    if cms.is_empty() {
                        continue;
                    }
                    let first_chunk = self.read_mem_chunk(&cms[0])?;
                    let dt = first_chunk.header.data_type;
                    let enc = first_chunk.header.encoding_type.as_java_name();
                    let comp = first_chunk.header.compression_type.as_java_name();
                    let mut points = Vec::new();
                    for (i, cm) in cms.iter().enumerate() {
                        let ch = if i == 0 {
                            first_chunk.clone()
                        } else {
                            self.read_mem_chunk(cm)?
                        };
                        let mut cr = ChunkReader::new(&ch)?;
                        while let Some(bd) = cr.next_page_data()? {
                            for (t, v) in bd.times.into_iter().zip(bd.values) {
                                let val_json = match v {
                                    Some(tv) => tv.to_canonical_json(),
                                    None => Value::Null,
                                };
                                points.push(json!([t, val_json]));
                            }
                        }
                    }
                    series_arr.push(json!({
                        "measurement": measurement,
                        "type": dt.as_java_name(),
                        "encoding": enc,
                        "compression": comp,
                        "points": points,
                    }));
                }
            } else {
                struct SeriesAcc {
                    measurement: String,
                    data_type: TSDataType,
                    encoding: &'static str,
                    compression: &'static str,
                    points: Vec<(i64, Value)>,
                }
                let aligned_cms = self.get_aligned_chunk_metadata(&device_id, false)?;
                let mut series_acc_map: BTreeMap<String, SeriesAcc> = BTreeMap::new();
                for acm in aligned_cms {
                    let time_chunk = self.read_mem_chunk(&acm.time_chunk_metadata)?;
                    let mut value_chunks: Vec<Option<Chunk>> =
                        Vec::with_capacity(acm.value_chunk_metadata_list.len());
                    let mut names: Vec<Option<String>> =
                        Vec::with_capacity(acm.value_chunk_metadata_list.len());

                    for vcm_opt in &acm.value_chunk_metadata_list {
                        if let Some(vcm) = vcm_opt {
                            let vc = self.read_mem_chunk(vcm)?;
                            let m_name = vc.header.measurement_id.clone();
                            let dt = vc.header.data_type;
                            let enc = vc.header.encoding_type.as_java_name();
                            let comp = vc.header.compression_type.as_java_name();
                            series_acc_map
                                .entry(m_name.clone())
                                .or_insert_with(|| SeriesAcc {
                                    measurement: m_name.clone(),
                                    data_type: dt,
                                    encoding: enc,
                                    compression: comp,
                                    points: Vec::new(),
                                });
                            names.push(Some(m_name));
                            value_chunks.push(Some(vc));
                        } else {
                            names.push(None);
                            value_chunks.push(None);
                        }
                    }

                    let mut acr = AlignedChunkReader::new(&time_chunk, &value_chunks)?;
                    while let Some(bd) = acr.next_page_data()? {
                        for (row_idx, &t) in bd.times.iter().enumerate() {
                            for (col_idx, name_opt) in names.iter().enumerate() {
                                if let Some(m_name) = name_opt {
                                    let val_json = match &bd.columns[col_idx][row_idx] {
                                        Some(tv) => tv.to_canonical_json(),
                                        None => Value::Null,
                                    };
                                    if let Some(acc) = series_acc_map.get_mut(m_name) {
                                        acc.points.push((t, val_json));
                                    }
                                }
                            }
                        }
                    }
                }
                for acc in series_acc_map.into_values() {
                    let pts: Vec<Value> =
                        acc.points.into_iter().map(|(t, v)| json!([t, v])).collect();
                    series_arr.push(json!({
                        "measurement": acc.measurement,
                        "type": acc.data_type.as_java_name(),
                        "encoding": acc.encoding,
                        "compression": acc.compression,
                        "points": pts,
                    }));
                }
            }
            devices_arr.push(json!({
                "device": device_id.to_string(),
                "aligned": aligned,
                "series": series_arr,
            }));
        }

        let mut tables_arr = Vec::new();
        for (table_name, schema) in &self.file_metadata.table_schema_map {
            let mut cols = Vec::with_capacity(schema.column_schemas.len());
            for (i, cs) in schema.column_schemas.iter().enumerate() {
                let cat = schema
                    .column_categories
                    .get(i)
                    .map(|c| c.as_java_name())
                    .unwrap_or("FIELD");
                cols.push(json!({
                    "name": cs.measurement_name,
                    "category": cat,
                    "type": cs.data_type.as_java_name(),
                }));
            }
            tables_arr.push(json!({
                "name": table_name,
                "columns": cols,
            }));
        }

        Ok(json!({
            "version": self.version,
            "devices": devices_arr,
            "tables": tables_arr,
        }))
    }
}

fn resolve_decrypt_config(
    meta: &TsFileMetadata,
    decrypt_key: Option<[u8; 16]>,
) -> Result<Option<EncryptConfig>> {
    let Some(Some(raw_type)) = meta.ts_file_properties.get(PROP_ENCRYPT_TYPE) else {
        return Ok(None);
    };
    let type_str = std::str::from_utf8(raw_type).map_err(|_| {
        TsFileError::Corrupted("invalid UTF-8 in encrypt_type TsFile property".into())
    })?;
    let algo = EncryptAlgorithm::from_property_str(type_str)?;
    if algo == EncryptAlgorithm::Unencrypted {
        return Ok(None);
    }
    let key = decrypt_key.ok_or_else(|| {
        TsFileError::InvalidArgument(format!(
            "TsFile is encrypted with {} and requires a 16-byte decryption key",
            algo.as_property_str()
        ))
    })?;
    let iv_bytes = meta
        .ts_file_properties
        .get(PROP_ENCRYPT_IV)
        .and_then(|v| v.as_deref())
        .ok_or_else(|| TsFileError::Corrupted("missing encrypt_iv TsFile property".into()))?;
    if iv_bytes.len() != 16 {
        return Err(TsFileError::Corrupted(format!(
            "invalid encrypt_iv length: {}",
            iv_bytes.len()
        )));
    }
    let mut iv = [0u8; 16];
    iv.copy_from_slice(iv_bytes);
    let cfg = EncryptConfig {
        algorithm: algo,
        key,
        iv,
    };
    if let Some(Some(expected_check)) = meta.ts_file_properties.get(PROP_ENCRYPT_KEY_CHECK) {
        if expected_check.as_slice() != cfg.key_check_token() {
            return Err(TsFileError::InvalidArgument(
                "invalid TsFile decryption key (key check failed)".into(),
            ));
        }
    }
    Ok(Some(cfg))
}
