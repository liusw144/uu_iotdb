// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/schema/MeasurementSchema.java#MeasurementSchema
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/ColumnSchema.java#ColumnSchema
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/TableSchema.java#TableSchema
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/ChunkMetadata.java#ChunkMetadata
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/AlignedChunkMetadata.java#AlignedChunkMetadata
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/ChunkGroupMetadata.java#ChunkGroupMetadata
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/TimeseriesMetadata.java#TimeseriesMetadata
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/AlignedTimeSeriesMetadata.java#AlignedTimeSeriesMetadata
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/DeviceMetadataIndexEntry.java#DeviceMetadataIndexEntry
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/MeasurementMetadataIndexEntry.java#MeasurementMetadataIndexEntry
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/MetadataIndexNode.java#MetadataIndexNode
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/TsFileMetadata.java#TsFileMetadata

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;

use crate::config::TSFileConfig;
use crate::constant::TsFileConstant;
use crate::device_id::{compare_java_str, DeviceID, PlainDeviceID, StringArrayDeviceID};
use crate::encoding::{Encoder, TSEncodingBuilder};
use crate::enums::{
    ColumnCategory, CompressionType, MetadataIndexNodeType, TSDataType, TSEncoding,
};
use crate::error::{Result, TsFileError};
use crate::statistics::Statistics;
use crate::utils::bloom_filter::BloomFilter;
use crate::utils::io::{
    read_compression_type_slice, read_data_type_slice, read_encoding_slice, read_i32_slice,
    read_i64_slice, read_opt_string_slice, read_u8_slice, read_var_opt_string_slice,
    write_compression_type, write_data_type, write_encoding, write_i32, write_i64,
    write_opt_string, write_u8, write_var_opt_string,
};
use crate::utils::varint::{
    read_unsigned_var_int_slice, read_var_int_slice, u_var_int_size, var_int_string_size,
    write_unsigned_var_int, write_var_int,
};

/// Closed time interval `[min, max]` matching `org.apache.tsfile.read.common.TimeRange`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimeRange {
    pub min: i64,
    pub max: i64,
}

impl TimeRange {
    pub const fn new(min: i64, max: i64) -> Self {
        Self { min, max }
    }
}

/// Measurement schema (`org.apache.tsfile.write.schema.MeasurementSchema`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasurementSchema {
    pub measurement_name: String,
    pub data_type: TSDataType,
    pub encoding: TSEncoding,
    pub compression_type: CompressionType,
    pub props: Option<BTreeMap<String, String>>,
}

impl MeasurementSchema {
    pub fn with_defaults(measurement_name: impl Into<String>, data_type: TSDataType) -> Self {
        let cfg = TSFileConfig::default();
        Self {
            measurement_name: measurement_name.into(),
            data_type,
            encoding: cfg.value_encoder_for(data_type),
            compression_type: cfg.compressor_for(data_type),
            props: None,
        }
    }

    pub fn new(
        measurement_name: impl Into<String>,
        data_type: TSDataType,
        encoding: TSEncoding,
        compression_type: CompressionType,
        props: Option<BTreeMap<String, String>>,
    ) -> Self {
        Self {
            measurement_name: measurement_name.into(),
            data_type,
            encoding,
            compression_type,
            props,
        }
    }

    pub fn value_encoder(&self) -> Result<Box<dyn Encoder>> {
        let mut builder = TSEncodingBuilder::get_encoding_builder(self.encoding)?;
        let map: Option<HashMap<String, String>> = self
            .props
            .as_ref()
            .map(|p| p.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
        builder.init_from_props(map.as_ref());
        builder.get_encoder(self.data_type)
    }

    pub fn serialized_size(&self) -> usize {
        let mut n = 4 + self.measurement_name.len() + 3 + 4;
        if let Some(props) = &self.props {
            for (k, v) in props {
                n += 4 + k.len() + 4 + v.len();
            }
        }
        n
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_opt_string(Some(&self.measurement_name), out)?;
        n += write_data_type(self.data_type, out)?;
        n += write_encoding(self.encoding, out)?;
        n += write_compression_type(self.compression_type, out)?;
        match &self.props {
            None => {
                n += write_i32(0, out)?;
            }
            Some(props) => {
                n += write_i32(props.len() as i32, out)?;
                for (k, v) in props {
                    n += write_opt_string(Some(k), out)?;
                    n += write_opt_string(Some(v), out)?;
                }
            }
        }
        Ok(n)
    }

    pub fn deserialize_slice(buf: &mut &[u8]) -> Result<Self> {
        let measurement_name = read_opt_string_slice(buf)?.unwrap_or_default();
        let data_type = read_data_type_slice(buf)?;
        let encoding = read_encoding_slice(buf)?;
        let compression_type = read_compression_type_slice(buf)?;
        let size = read_i32_slice(buf)?;
        let props = if size > 0 {
            let mut map = BTreeMap::new();
            for _ in 0..size {
                let k = read_opt_string_slice(buf)?.unwrap_or_default();
                let v = read_opt_string_slice(buf)?.unwrap_or_default();
                map.insert(k, v);
            }
            Some(map)
        } else {
            None
        };
        Ok(Self {
            measurement_name,
            data_type,
            encoding,
            compression_type,
            props,
        })
    }

    pub fn partial_serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_u8(0, out)?;
        n += write_opt_string(Some(&self.measurement_name), out)?;
        n += write_data_type(self.data_type, out)?;
        n += write_encoding(self.encoding, out)?;
        n += write_compression_type(self.compression_type, out)?;
        Ok(n)
    }

    pub fn partial_deserialize_slice(buf: &mut &[u8]) -> Result<Self> {
        let measurement_name = read_opt_string_slice(buf)?.unwrap_or_default();
        let data_type = read_data_type_slice(buf)?;
        let encoding = read_encoding_slice(buf)?;
        let compression_type = read_compression_type_slice(buf)?;
        Ok(Self {
            measurement_name,
            data_type,
            encoding,
            compression_type,
            props: None,
        })
    }
}

/// Column definition (`org.apache.tsfile.file.metadata.ColumnSchema`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSchema {
    pub column_name: String,
    pub data_type: TSDataType,
    pub column_category: ColumnCategory,
}

impl ColumnSchema {
    pub fn new(
        column_name: impl Into<String>,
        data_type: TSDataType,
        column_category: ColumnCategory,
    ) -> Self {
        Self {
            column_name: column_name.into(),
            data_type,
            column_category,
        }
    }
}

/// Table schema (`org.apache.tsfile.file.metadata.TableSchema`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableSchema {
    pub table_name: String,
    pub column_schemas: Vec<MeasurementSchema>,
    pub column_categories: Vec<ColumnCategory>,
    pub updatable: bool,
}

impl TableSchema {
    pub fn new(
        table_name: impl Into<String>,
        column_schemas: Vec<MeasurementSchema>,
        column_categories: Vec<ColumnCategory>,
    ) -> Result<Self> {
        if column_schemas.len() != column_categories.len() {
            return Err(TsFileError::InvalidArgument(
                "TableSchema column_schemas and column_categories length mismatch".to_string(),
            ));
        }
        let mut seen = HashSet::with_capacity(column_schemas.len());
        let mut normalized = Vec::with_capacity(column_schemas.len());
        for mut s in column_schemas {
            s.measurement_name = s.measurement_name.to_lowercase();
            if !seen.insert(s.measurement_name.clone()) {
                return Err(TsFileError::InvalidArgument(format!(
                    "duplicate column in TableSchema: {}",
                    s.measurement_name
                )));
            }
            normalized.push(s);
        }
        Ok(Self {
            table_name: table_name.into().to_lowercase(),
            column_schemas: normalized,
            column_categories,
            updatable: false,
        })
    }

    pub fn from_column_schemas(
        table_name: impl Into<String>,
        columns: Vec<ColumnSchema>,
    ) -> Result<Self> {
        let mut schemas = Vec::with_capacity(columns.len());
        let mut cats = Vec::with_capacity(columns.len());
        for c in columns {
            schemas.push(MeasurementSchema::with_defaults(c.column_name, c.data_type));
            cats.push(c.column_category);
        }
        Self::new(table_name, schemas, cats)
    }

    pub fn set_table_name(&mut self, table_name: &str) {
        self.table_name = table_name.to_lowercase();
    }

    pub fn find_column_index(&self, column_name: &str) -> Option<usize> {
        let lower = column_name.to_lowercase();
        self.column_schemas
            .iter()
            .position(|s| s.measurement_name == lower)
    }

    pub fn find_id_column_order(&self, column_name: &str) -> Option<usize> {
        let lower = column_name.to_lowercase();
        let mut order = 0usize;
        for (s, &cat) in self.column_schemas.iter().zip(&self.column_categories) {
            if cat == ColumnCategory::Tag {
                if s.measurement_name == lower {
                    return Some(order);
                }
                order += 1;
            }
        }
        None
    }

    pub fn tag_column_count(&self) -> usize {
        self.column_categories
            .iter()
            .filter(|&&c| c == ColumnCategory::Tag)
            .count()
    }

    pub fn serialized_size(&self) -> usize {
        let mut n = u_var_int_size(self.column_schemas.len() as u32);
        for s in &self.column_schemas {
            n += s.serialized_size() + 4;
        }
        n
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_unsigned_var_int(self.column_schemas.len() as u32, out)?;
        for (s, &cat) in self.column_schemas.iter().zip(&self.column_categories) {
            n += s.serialize(out)?;
            n += write_i32(cat.serialize() as i32, out)?;
        }
        Ok(n)
    }

    pub fn deserialize_slice(buf: &mut &[u8]) -> Result<Self> {
        let cnt = read_unsigned_var_int_slice(buf)? as usize;
        if cnt > buf.len() {
            return Err(TsFileError::UnexpectedEof {
                needed: cnt,
                remaining: buf.len(),
            });
        }
        let mut schemas = Vec::with_capacity(cnt.min(1024));
        let mut cats = Vec::with_capacity(cnt.min(1024));
        for _ in 0..cnt {
            let mut ms = MeasurementSchema::deserialize_slice(buf)?;
            ms.measurement_name = ms.measurement_name.to_lowercase();
            let cat_ord = read_i32_slice(buf)?;
            let cat = u8::try_from(cat_ord)
                .map_err(|_| TsFileError::InvalidColumnCategory(cat_ord as u8))
                .and_then(ColumnCategory::deserialize)?;
            schemas.push(ms);
            cats.push(cat);
        }
        Ok(Self {
            table_name: String::new(),
            column_schemas: schemas,
            column_categories: cats,
            updatable: false,
        })
    }
}

/// Metadata of a single chunk (`org.apache.tsfile.file.metadata.ChunkMetadata`).
#[derive(Debug, Clone, PartialEq)]
pub struct ChunkMetadata {
    pub measurement_uid: String,
    pub offset_of_chunk_header: i64,
    pub data_type: TSDataType,
    pub encoding: Option<TSEncoding>,
    pub compression_type: Option<CompressionType>,
    pub version: i64,
    pub delete_intervals: Vec<TimeRange>,
    pub modified: bool,
    pub data_type_modified_and_cannot_use_statistics: bool,
    pub statistics: Statistics,
    pub is_seq: bool,
    pub is_closed: bool,
    /// `0x80` time chunk, `0x40` value chunk, `0x00` common chunk.
    pub mask: u8,
}

impl ChunkMetadata {
    pub fn new(
        measurement_uid: impl Into<String>,
        data_type: TSDataType,
        encoding: Option<TSEncoding>,
        compression_type: Option<CompressionType>,
        offset_of_chunk_header: i64,
        statistics: Statistics,
    ) -> Self {
        Self {
            measurement_uid: measurement_uid.into(),
            offset_of_chunk_header,
            data_type,
            encoding,
            compression_type,
            version: 0,
            delete_intervals: Vec::new(),
            modified: false,
            data_type_modified_and_cannot_use_statistics: false,
            statistics,
            is_seq: true,
            is_closed: false,
            mask: 0,
        }
    }

    #[inline]
    pub fn start_time(&self) -> i64 {
        self.statistics.start_time()
    }

    #[inline]
    pub fn end_time(&self) -> i64 {
        self.statistics.end_time()
    }

    #[inline]
    pub fn num_of_points(&self) -> i64 {
        self.statistics.count() as i64
    }

    pub fn serialized_size(&self, include_statistics: bool) -> usize {
        8 + if include_statistics {
            self.statistics.serialized_size()
        } else {
            0
        }
    }

    pub fn serialize(&self, out: &mut impl Write, serialize_statistic: bool) -> Result<usize> {
        let mut n = write_i64(self.offset_of_chunk_header, out)?;
        if serialize_statistic {
            n += self.statistics.serialize(out)?;
        }
        Ok(n)
    }

    pub fn deserialize_slice(
        buf: &mut &[u8],
        measurement_uid: &str,
        data_type: TSDataType,
        ts_metadata_type: u8,
        ts_statistics: &Statistics,
    ) -> Result<Self> {
        let offset = read_i64_slice(buf)?;
        let stats = if (ts_metadata_type & 0x3F) != 0 {
            Statistics::deserialize_slice(buf, data_type)?
        } else {
            ts_statistics.clone()
        };
        Ok(Self::new(
            measurement_uid.to_string(),
            data_type,
            None,
            None,
            offset,
            stats,
        ))
    }

    pub fn deserialize_standalone_slice(buf: &mut &[u8], data_type: TSDataType) -> Result<Self> {
        let offset = read_i64_slice(buf)?;
        let stats = Statistics::deserialize_slice(buf, data_type)?;
        Ok(Self::new(
            String::new(),
            data_type,
            None,
            None,
            offset,
            stats,
        ))
    }

    pub fn insert_into_sorted_deletions(&mut self, range: TimeRange) {
        if let Some(last) = self.delete_intervals.last() {
            if last.max < range.min {
                self.delete_intervals.push(range);
                return;
            }
        }
        let mut res = Vec::with_capacity(self.delete_intervals.len() + 1);
        let mut start = range.min;
        let mut end = range.max;
        let mut inserted = false;
        for interval in self.delete_intervals.drain(..) {
            if interval.max < start {
                res.push(interval);
            } else if interval.min > end {
                if !inserted {
                    res.push(TimeRange::new(start, end));
                    inserted = true;
                }
                res.push(interval);
            } else {
                start = start.min(interval.min);
                end = end.max(interval.max);
            }
        }
        if !inserted {
            res.push(TimeRange::new(start, end));
        }
        self.delete_intervals = res;
    }
}

/// Aligned chunk metadata (`org.apache.tsfile.file.metadata.AlignedChunkMetadata`).
#[derive(Debug, Clone, PartialEq)]
pub struct AlignedChunkMetadata {
    pub time_chunk_metadata: ChunkMetadata,
    pub value_chunk_metadata_list: Vec<Option<ChunkMetadata>>,
}

impl AlignedChunkMetadata {
    pub fn new(
        time_chunk_metadata: ChunkMetadata,
        value_chunk_metadata_list: Vec<Option<ChunkMetadata>>,
    ) -> Self {
        Self {
            time_chunk_metadata,
            value_chunk_metadata_list,
        }
    }

    pub fn statistics(&self) -> &Statistics {
        if self.value_chunk_metadata_list.len() == 1 {
            if let Some(v) = &self.value_chunk_metadata_list[0] {
                return &v.statistics;
            }
        }
        &self.time_chunk_metadata.statistics
    }

    pub fn has_null_value(&self, measurement_index: usize) -> bool {
        match self.value_chunk_metadata_list.get(measurement_index) {
            Some(Some(val)) => val
                .statistics
                .has_null_value(self.time_chunk_metadata.statistics.count() as i64),
            _ => true,
        }
    }

    pub fn time_all_selected(&self) -> bool {
        (0..self.value_chunk_metadata_list.len()).any(|i| !self.has_null_value(i))
    }
}

/// In-memory chunk group metadata during writing (`ChunkGroupMetadata.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct ChunkGroupMetadata {
    pub device: DeviceID,
    pub chunk_metadata_list: Vec<ChunkMetadata>,
}

/// Metadata of a timeseries within one device (`org.apache.tsfile.file.metadata.TimeseriesMetadata`).
#[derive(Debug, Clone, PartialEq)]
pub struct TimeseriesMetadata {
    /// Bit 0: `0` = single chunk (no per-chunk stats), `1` = multiple chunks (each has stats).
    /// Bit 7 (`0x80`): time column of aligned series; bit 6 (`0x40`): value column of aligned series.
    pub time_series_metadata_type: u8,
    pub chunk_metadata_list_data_size: i32,
    pub measurement_id: String,
    pub data_type: TSDataType,
    pub statistics: Statistics,
    pub modified: bool,
    pub is_seq: bool,
    pub chunk_metadata_list: Vec<ChunkMetadata>,
    /// Raw serialized chunk-metadata bytes used when writing (`chunkMetadataListBuffer`).
    pub chunk_metadata_list_buffer: Vec<u8>,
}

impl TimeseriesMetadata {
    /// Mirrors `TSMIterator.constructOneTimeseriesMetadata(measurementId, chunkMetadataList)`.
    pub fn from_chunks(
        measurement_id: impl Into<String>,
        chunks: Vec<ChunkMetadata>,
    ) -> Result<Self> {
        if chunks.is_empty() {
            return Err(TsFileError::InvalidArgument(
                "TimeseriesMetadata requires at least one ChunkMetadata".to_string(),
            ));
        }
        let data_type = chunks[chunks.len() - 1].data_type;
        let mut series_stats = Statistics::new_by_type(data_type)?;
        let serialize_statistic = chunks.len() > 1;
        let mut buf = Vec::new();
        for cm in &chunks {
            if cm.data_type != data_type {
                continue;
            }
            cm.serialize(&mut buf, serialize_statistic)?;
            series_stats.merge_statistics(&cm.statistics)?;
        }
        let mask = chunks[0].mask;
        let ts_type = (if serialize_statistic { 1u8 } else { 0u8 }) | mask;
        Ok(Self {
            time_series_metadata_type: ts_type,
            chunk_metadata_list_data_size: buf.len() as i32,
            measurement_id: measurement_id.into(),
            data_type,
            statistics: series_stats,
            modified: false,
            is_seq: true,
            chunk_metadata_list: chunks,
            chunk_metadata_list_buffer: buf,
        })
    }

    pub fn serialized_size_without_metadata(&self) -> usize {
        1 + var_int_string_size(&self.measurement_id)
            + 1
            + u_var_int_size(self.chunk_metadata_list_data_size as u32)
            + self.statistics.serialized_size()
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_u8(self.time_series_metadata_type, out)?;
        n += write_var_opt_string(Some(&self.measurement_id), out)?;
        n += write_data_type(self.data_type, out)?;
        n += write_unsigned_var_int(self.chunk_metadata_list_data_size as u32, out)?;
        n += self.statistics.serialize(out)?;
        out.write_all(&self.chunk_metadata_list_buffer)?;
        n += self.chunk_metadata_list_buffer.len();
        Ok(n)
    }

    pub fn deserialize_slice(buf: &mut &[u8], need_chunk_metadata: bool) -> Result<Self> {
        let ts_type = read_u8_slice(buf)?;
        let measurement_id = read_var_opt_string_slice(buf)?.unwrap_or_default();
        let data_type = read_data_type_slice(buf)?;
        let list_size = read_unsigned_var_int_slice(buf)? as usize;
        let statistics = Statistics::deserialize_slice(buf, data_type)?;

        if buf.len() < list_size {
            return Err(TsFileError::UnexpectedEof {
                needed: list_size,
                remaining: buf.len(),
            });
        }
        let chunk_bytes = &buf[..list_size];
        *buf = &buf[list_size..];

        let mut chunk_metadata_list = Vec::new();
        if need_chunk_metadata {
            let mut sub = chunk_bytes;
            while !sub.is_empty() {
                let mut cm = ChunkMetadata::deserialize_slice(
                    &mut sub,
                    &measurement_id,
                    data_type,
                    ts_type,
                    &statistics,
                )?;
                cm.mask = ts_type
                    & (TsFileConstant::TIME_COLUMN_MASK | TsFileConstant::VALUE_COLUMN_MASK);
                chunk_metadata_list.push(cm);
            }
        }

        Ok(Self {
            time_series_metadata_type: ts_type,
            chunk_metadata_list_data_size: list_size as i32,
            measurement_id,
            data_type,
            statistics,
            modified: false,
            is_seq: true,
            chunk_metadata_list,
            chunk_metadata_list_buffer: chunk_bytes.to_vec(),
        })
    }
}

/// Aligned timeseries metadata (`org.apache.tsfile.file.metadata.AlignedTimeSeriesMetadata`).
#[derive(Debug, Clone, PartialEq)]
pub struct AlignedTimeSeriesMetadata {
    pub time_metadata: TimeseriesMetadata,
    pub value_metadata_list: Vec<Option<TimeseriesMetadata>>,
}

impl AlignedTimeSeriesMetadata {
    pub fn new(
        time_metadata: TimeseriesMetadata,
        value_metadata_list: Vec<Option<TimeseriesMetadata>>,
    ) -> Self {
        Self {
            time_metadata,
            value_metadata_list,
        }
    }

    pub fn statistics(&self) -> &Statistics {
        if self.value_metadata_list.len() == 1 {
            if let Some(v) = &self.value_metadata_list[0] {
                return &v.statistics;
            }
        }
        &self.time_metadata.statistics
    }

    pub fn has_null_value(&self, measurement_index: usize) -> bool {
        match self.value_metadata_list.get(measurement_index) {
            Some(Some(val)) => val
                .statistics
                .has_null_value(self.time_metadata.statistics.count() as i64),
            _ => true,
        }
    }

    pub fn time_all_selected(&self) -> bool {
        (0..self.value_metadata_list.len()).any(|i| !self.has_null_value(i))
    }
}

/// Device-level metadata index entry (`DeviceMetadataIndexEntry.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceMetadataIndexEntry {
    pub device_id: DeviceID,
    pub offset: i64,
}

impl DeviceMetadataIndexEntry {
    pub fn new(device_id: DeviceID, offset: i64) -> Self {
        Self { device_id, offset }
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = self.device_id.serialize(out)?;
        n += write_i64(self.offset, out)?;
        Ok(n)
    }

    pub fn deserialize_slice(buf: &mut &[u8], version_number: u8) -> Result<Self> {
        let device_id = if version_number == TsFileConstant::VERSION_NUMBER {
            DeviceID::StringArray(StringArrayDeviceID::deserialize_slice(buf)?)
        } else {
            DeviceID::Plain(PlainDeviceID::deserialize_slice(buf)?)
        };
        let offset = read_i64_slice(buf)?;
        Ok(Self { device_id, offset })
    }
}

/// Measurement-level metadata index entry (`MeasurementMetadataIndexEntry.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MeasurementMetadataIndexEntry {
    pub name: String,
    pub offset: i64,
}

impl MeasurementMetadataIndexEntry {
    pub fn new(name: impl Into<String>, offset: i64) -> Self {
        Self {
            name: name.into(),
            offset,
        }
    }

    pub fn serialized_size(&self) -> usize {
        var_int_string_size(&self.name) + 8
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_var_opt_string(Some(&self.name), out)?;
        n += write_i64(self.offset, out)?;
        Ok(n)
    }

    pub fn deserialize_slice(buf: &mut &[u8]) -> Result<Self> {
        let name = read_var_opt_string_slice(buf)?.unwrap_or_default();
        let offset = read_i64_slice(buf)?;
        Ok(Self { name, offset })
    }
}

/// Polymorphic `IMetadataIndexEntry`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetadataIndexEntry {
    Device(DeviceMetadataIndexEntry),
    Measurement(MeasurementMetadataIndexEntry),
}

impl MetadataIndexEntry {
    #[inline]
    pub fn offset(&self) -> i64 {
        match self {
            Self::Device(e) => e.offset,
            Self::Measurement(e) => e.offset,
        }
    }

    #[inline]
    pub fn is_device_level(&self) -> bool {
        matches!(self, Self::Device(_))
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        match self {
            Self::Device(e) => e.serialize(out),
            Self::Measurement(e) => e.serialize(out),
        }
    }

    pub fn deserialize_slice(
        buf: &mut &[u8],
        is_device_level: bool,
        version_number: u8,
    ) -> Result<Self> {
        if is_device_level {
            Ok(Self::Device(DeviceMetadataIndexEntry::deserialize_slice(
                buf,
                version_number,
            )?))
        } else {
            Ok(Self::Measurement(
                MeasurementMetadataIndexEntry::deserialize_slice(buf)?,
            ))
        }
    }
}

/// Node in the TsFile metadata B+-like index tree (`MetadataIndexNode.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetadataIndexNode {
    pub children: Vec<MetadataIndexEntry>,
    pub end_offset: i64,
    pub node_type: MetadataIndexNodeType,
}

impl MetadataIndexNode {
    pub fn new(node_type: MetadataIndexNodeType) -> Self {
        Self {
            children: Vec::new(),
            end_offset: -1,
            node_type,
        }
    }

    pub fn with_children(
        children: Vec<MetadataIndexEntry>,
        end_offset: i64,
        node_type: MetadataIndexNodeType,
    ) -> Self {
        Self {
            children,
            end_offset,
            node_type,
        }
    }

    #[inline]
    pub fn is_device_level(&self) -> bool {
        matches!(
            self.node_type,
            MetadataIndexNodeType::InternalDevice | MetadataIndexNodeType::LeafDevice
        )
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_unsigned_var_int(self.children.len() as u32, out)?;
        for child in &self.children {
            n += child.serialize(out)?;
        }
        n += write_i64(self.end_offset, out)?;
        n += write_u8(self.node_type.serialize(), out)?;
        Ok(n)
    }

    pub fn deserialize_slice(
        buf: &mut &[u8],
        is_device_level: bool,
        version_number: u8,
    ) -> Result<Self> {
        let size = read_unsigned_var_int_slice(buf)? as usize;
        if size > buf.len() {
            return Err(TsFileError::UnexpectedEof {
                needed: size,
                remaining: buf.len(),
            });
        }
        let mut children = Vec::with_capacity(size.min(1024));
        for _ in 0..size {
            children.push(MetadataIndexEntry::deserialize_slice(
                buf,
                is_device_level,
                version_number,
            )?);
        }
        let end_offset = read_i64_slice(buf)?;
        let node_type = MetadataIndexNodeType::deserialize(read_u8_slice(buf)?)?;
        Ok(Self {
            children,
            end_offset,
            node_type,
        })
    }

    /// Mirrors `MetadataIndexNode.getChildIndexEntry(Comparable key, boolean exactSearch)` for devices.
    pub fn get_device_child_entry(
        &self,
        key: &StringArrayDeviceID,
        exact_search: bool,
    ) -> Option<(&MetadataIndexEntry, i64)> {
        let idx = self.binary_search_with(
            |entry| match entry {
                MetadataIndexEntry::Device(d) => match &d.device_id {
                    DeviceID::StringArray(sa) => sa.cmp(key),
                    DeviceID::Plain(p) => p
                        .to_string_array_device_id()
                        .map(|sa| sa.cmp(key))
                        .unwrap_or(Ordering::Less),
                },
                MetadataIndexEntry::Measurement(_) => Ordering::Less,
            },
            exact_search,
        )?;
        let child_end = if idx + 1 < self.children.len() {
            self.children[idx + 1].offset()
        } else {
            self.end_offset
        };
        Some((&self.children[idx], child_end))
    }

    /// Mirrors `MetadataIndexNode.getChildIndexEntry(Comparable key, boolean exactSearch)` for measurements.
    pub fn get_measurement_child_entry(
        &self,
        key: &str,
        exact_search: bool,
    ) -> Option<(&MetadataIndexEntry, i64)> {
        let idx = self.binary_search_with(
            |entry| match entry {
                MetadataIndexEntry::Measurement(m) => compare_java_str(&m.name, key),
                MetadataIndexEntry::Device(_) => Ordering::Less,
            },
            exact_search,
        )?;
        let child_end = if idx + 1 < self.children.len() {
            self.children[idx + 1].offset()
        } else {
            self.end_offset
        };
        Some((&self.children[idx], child_end))
    }

    fn binary_search_with<F>(&self, cmp_entry: F, exact_search: bool) -> Option<usize>
    where
        F: Fn(&MetadataIndexEntry) -> Ordering,
    {
        if self.children.is_empty() {
            return None;
        }
        let mut low: isize = 0;
        let mut high: isize = self.children.len() as isize - 1;
        while low <= high {
            let mid = ((low + high) as usize) >> 1;
            match cmp_entry(&self.children[mid]) {
                Ordering::Less => low = mid as isize + 1,
                Ordering::Greater => high = mid as isize - 1,
                Ordering::Equal => return Some(mid),
            }
        }
        if exact_search {
            None
        } else if low == 0 {
            Some(0)
        } else {
            Some((low - 1) as usize)
        }
    }
}

/// Top-level TsFile metadata footer (`org.apache.tsfile.file.metadata.TsFileMetadata`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TsFileMetadata {
    pub table_metadata_index_node_map: BTreeMap<String, MetadataIndexNode>,
    pub table_schema_map: BTreeMap<String, TableSchema>,
    pub meta_offset: i64,
    pub bloom_filter: Option<BloomFilter>,
    pub properties_offset: usize,
    pub ts_file_properties: BTreeMap<String, Option<Vec<u8>>>,
    pub encrypt_level: i32,
    pub encrypt_type: Option<String>,
}

impl TsFileMetadata {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get_table_metadata_index_node(&self, table_name: &str) -> Option<&MetadataIndexNode> {
        self.table_metadata_index_node_map
            .get(table_name)
            .or_else(|| self.table_metadata_index_node_map.get(""))
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_unsigned_var_int(self.table_metadata_index_node_map.len() as u32, out)?;
        for (table_name, node) in &self.table_metadata_index_node_map {
            n += write_var_opt_string(Some(table_name), out)?;
            n += node.serialize(out)?;
        }

        n += write_unsigned_var_int(self.table_schema_map.len() as u32, out)?;
        for (table_name, schema) in &self.table_schema_map {
            n += write_var_opt_string(Some(table_name), out)?;
            n += schema.serialize(out)?;
        }

        n += write_i64(self.meta_offset, out)?;
        match &self.bloom_filter {
            Some(bf) => {
                n += bf.serialize(out)?;
            }
            None => {
                n += write_unsigned_var_int(0, out)?;
            }
        }

        n += write_var_int(self.ts_file_properties.len() as i32, out)?;
        for (k, v) in &self.ts_file_properties {
            n += write_var_opt_string(Some(k), out)?;
            match v {
                None => {
                    n += write_var_int(-1, out)?;
                }
                Some(bytes) => {
                    n += write_var_int(bytes.len() as i32, out)?;
                    out.write_all(bytes)?;
                    n += bytes.len();
                }
            }
        }
        Ok(n)
    }

    pub fn deserialize_slice(
        buf: &mut &[u8],
        version_number: u8,
        need_table_schema_map: bool,
    ) -> Result<Self> {
        let initial_len = buf.len();
        let table_index_num = read_unsigned_var_int_slice(buf)? as usize;
        let mut table_metadata_index_node_map = BTreeMap::new();
        for _ in 0..table_index_num {
            let table_name = read_var_opt_string_slice(buf)?.unwrap_or_default();
            let node = MetadataIndexNode::deserialize_slice(buf, true, version_number)?;
            table_metadata_index_node_map.insert(table_name, node);
        }

        let table_schema_num = read_unsigned_var_int_slice(buf)? as usize;
        let mut table_schema_map = BTreeMap::new();
        for _ in 0..table_schema_num {
            let table_name = read_var_opt_string_slice(buf)?.unwrap_or_default();
            let mut schema = TableSchema::deserialize_slice(buf)?;
            if need_table_schema_map {
                schema.set_table_name(&table_name);
                table_schema_map.insert(table_name, schema);
            }
        }

        let meta_offset = read_i64_slice(buf)?;
        let bloom_filter = if !buf.is_empty() {
            BloomFilter::deserialize_slice(buf)?
        } else {
            None
        };

        let properties_offset = initial_len - buf.len();
        let mut ts_file_properties = BTreeMap::new();
        let mut encrypt_level = 0i32;
        let mut encrypt_type = None;

        if !buf.is_empty() {
            let props_size = read_var_int_slice(buf)?;
            if props_size < 0 {
                return Err(TsFileError::Corrupted(format!(
                    "negative tsFileProperties size: {props_size}"
                )));
            }
            for _ in 0..props_size {
                let key = read_var_opt_string_slice(buf)?.unwrap_or_default();
                let val_size = read_var_int_slice(buf)?;
                let val = if val_size >= 0 {
                    let usize_len = val_size as usize;
                    if buf.len() < usize_len {
                        return Err(TsFileError::UnexpectedEof {
                            needed: usize_len,
                            remaining: buf.len(),
                        });
                    }
                    let v = buf[..usize_len].to_vec();
                    *buf = &buf[usize_len..];
                    Some(v)
                } else {
                    None
                };
                ts_file_properties.insert(key, val);
            }

            let level_str = ts_file_properties
                .get("encryptLevel")
                .and_then(|v| v.as_ref())
                .and_then(|b| std::str::from_utf8(b).ok())
                .map(str::to_string);
            match level_str.as_deref() {
                None => {
                    ts_file_properties.insert("encryptLevel".into(), Some(b"0".to_vec()));
                    ts_file_properties.insert(
                        "encryptType".into(),
                        Some(b"org.apache.tsfile.encrypt.UNENCRYPTED".to_vec()),
                    );
                    ts_file_properties.insert("encryptKey".into(), Some(Vec::new()));
                }
                Some("0") => {
                    ts_file_properties.insert(
                        "encryptType".into(),
                        Some(b"org.apache.tsfile.encrypt.UNENCRYPTED".to_vec()),
                    );
                    ts_file_properties.insert("encryptKey".into(), Some(Vec::new()));
                }
                Some("1") => {
                    encrypt_level = 1;
                    encrypt_type = ts_file_properties
                        .get("encryptType")
                        .and_then(|v| v.as_ref())
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .map(str::to_string);
                }
                Some("2") => {
                    encrypt_level = 2;
                    encrypt_type = ts_file_properties
                        .get("encryptType")
                        .and_then(|v| v.as_ref())
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .map(str::to_string);
                }
                Some(other) => {
                    return Err(TsFileError::Corrupted(format!(
                        "unsupported encryptLevel in TsFileMetadata: {other}"
                    )));
                }
            }
        }

        Ok(Self {
            table_metadata_index_node_map,
            table_schema_map,
            meta_offset,
            bloom_filter,
            properties_offset,
            ts_file_properties,
            encrypt_level,
            encrypt_type,
        })
    }
}

/// Ensures `TSDataType::has_no_value_in_statistics()` helper is available for reader paths.
pub const fn data_type_has_no_value_in_statistics(dt: TSDataType) -> bool {
    matches!(dt, TSDataType::Blob | TSDataType::Object)
}
