// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/header/PageHeader.java#PageHeader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/header/ChunkHeader.java#ChunkHeader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/header/ChunkGroupHeader.java#ChunkGroupHeader

use std::io::Write;

use crate::constant::{MetaMarker, TsFileConstant};
use crate::device_id::{DeviceID, PlainDeviceID, StringArrayDeviceID};
use crate::enums::{CompressionType, TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::statistics::Statistics;
use crate::utils::io::{
    read_compression_type_slice, read_data_type_slice, read_encoding_slice, read_u8_slice,
    read_var_opt_string_slice, write_compression_type, write_data_type, write_encoding, write_u8,
    write_var_opt_string,
};
use crate::utils::varint::{
    read_unsigned_var_int_slice, u_var_int_size, var_int_size, write_unsigned_var_int,
};

/// `PageHeader`: `uVarInt(uncompressedSize)`, `uVarInt(compressedSize)`, optional `Statistics`.
/// An empty page (`uncompressedSize == 0`) serializes only the first varint.
#[derive(Debug, Clone, PartialEq)]
pub struct PageHeader {
    pub uncompressed_size: i32,
    pub compressed_size: i32,
    pub statistics: Option<Statistics>,
    pub modified: bool,
}

impl PageHeader {
    pub fn new(
        uncompressed_size: i32,
        compressed_size: i32,
        statistics: Option<Statistics>,
    ) -> Self {
        Self {
            uncompressed_size,
            compressed_size,
            statistics,
            modified: false,
        }
    }

    /// `estimateMaxPageHeaderSizeWithoutStatistics`.
    pub const fn estimate_max_page_header_size_without_statistics() -> usize {
        2 * (4 + 1)
    }

    /// `deserializeFrom(InputStream, dataType, hasStatistic)`.
    pub fn deserialize(
        buf: &mut &[u8],
        data_type: TSDataType,
        has_statistic: bool,
    ) -> Result<Self> {
        let uncompressed = read_unsigned_var_int_slice(buf)? as i32;
        if uncompressed == 0 {
            return Ok(Self::new(0, 0, None));
        }
        let compressed = read_unsigned_var_int_slice(buf)? as i32;
        let statistics = if has_statistic {
            Some(Statistics::deserialize_slice(buf, data_type)?)
        } else {
            None
        };
        Ok(Self::new(uncompressed, compressed, statistics))
    }

    /// `deserializeFrom(ByteBuffer, chunkStatistic)`: page shares the chunk statistics.
    pub fn deserialize_with_chunk_statistics(
        buf: &mut &[u8],
        chunk_statistics: &Statistics,
    ) -> Result<Self> {
        let uncompressed = read_unsigned_var_int_slice(buf)? as i32;
        if uncompressed == 0 {
            return Ok(Self::new(0, 0, None));
        }
        let compressed = read_unsigned_var_int_slice(buf)? as i32;
        Ok(Self::new(
            uncompressed,
            compressed,
            Some(chunk_statistics.clone()),
        ))
    }

    pub fn num_of_values(&self) -> Result<i64> {
        self.statistics
            .as_ref()
            .map(|s| s.count() as i64)
            .ok_or_else(|| TsFileError::InvalidArgument("page has no statistics".into()))
    }

    pub fn start_time(&self) -> Result<i64> {
        self.statistics
            .as_ref()
            .map(|s| s.start_time())
            .ok_or_else(|| TsFileError::InvalidArgument("page has no statistics".into()))
    }

    pub fn end_time(&self) -> Result<i64> {
        self.statistics
            .as_ref()
            .map(|s| s.end_time())
            .ok_or_else(|| TsFileError::InvalidArgument("page has no statistics".into()))
    }

    pub fn set_modified(&mut self, modified: bool) {
        self.modified |= modified;
    }

    /// `getSerializedSize` (note: Java uses the *zigzag* `varIntSize` for the two sizes, which
    /// differs from the unsigned varint actually written; ported verbatim).
    pub fn serialized_size(&self) -> usize {
        var_int_size(self.uncompressed_size)
            + var_int_size(self.compressed_size)
            + self.statistics.as_ref().map_or(0, |s| s.serialized_size())
    }

    /// `getSerializedPageSize` (header + page data).
    pub fn serialized_page_size(&self) -> usize {
        if self.uncompressed_size == 0 {
            return u_var_int_size(self.uncompressed_size as u32);
        }
        u_var_int_size(self.uncompressed_size as u32)
            + u_var_int_size(self.compressed_size as u32)
            + self.statistics.as_ref().map_or(0, |s| s.serialized_size())
            + self.compressed_size as usize
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_unsigned_var_int(self.uncompressed_size as u32, out)?;
        if self.uncompressed_size == 0 {
            return Ok(n);
        }
        n += write_unsigned_var_int(self.compressed_size as u32, out)?;
        let stats = self.statistics.as_ref().ok_or_else(|| {
            TsFileError::InvalidArgument("non-empty page requires statistics to serialize".into())
        })?;
        n += stats.serialize(out)?;
        Ok(n)
    }
}

/// `ChunkHeader`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkHeader {
    pub chunk_type: u8,
    pub measurement_id: String,
    pub data_size: i32,
    pub data_type: TSDataType,
    pub compression_type: CompressionType,
    pub encoding_type: TSEncoding,
    /// Not serialized.
    pub num_of_pages: i32,
    /// Not serialized.
    serialized_size: usize,
}

impl ChunkHeader {
    /// Constructor with `numOfPages` and `mask` (`TIME_COLUMN_MASK` / `VALUE_COLUMN_MASK` / 0).
    pub fn new(
        measurement_id: impl Into<String>,
        data_size: i32,
        data_type: TSDataType,
        compression_type: CompressionType,
        encoding: TSEncoding,
        num_of_pages: i32,
        mask: u8,
    ) -> Self {
        let measurement_id = measurement_id.into();
        let marker = if num_of_pages <= 1 {
            MetaMarker::ONLY_ONE_PAGE_CHUNK_HEADER
        } else {
            MetaMarker::CHUNK_HEADER
        };
        let serialized_size = Self::compute_serialized_size(&measurement_id, data_size);
        Self {
            chunk_type: marker | mask,
            measurement_id,
            data_size,
            data_type,
            compression_type,
            encoding_type: encoding,
            num_of_pages,
            serialized_size,
        }
    }

    /// Constructor with an explicit chunk type byte (`numOfPages == 0`).
    pub fn with_chunk_type(
        chunk_type: u8,
        measurement_id: impl Into<String>,
        data_size: i32,
        data_type: TSDataType,
        compression_type: CompressionType,
        encoding: TSEncoding,
    ) -> Self {
        let measurement_id = measurement_id.into();
        let serialized_size = Self::compute_serialized_size(&measurement_id, data_size);
        Self {
            chunk_type,
            measurement_id,
            data_size,
            data_type,
            compression_type,
            encoding_type: encoding,
            num_of_pages: 0,
            serialized_size,
        }
    }

    fn compute_serialized_size(measurement_id: &str, data_size: i32) -> usize {
        let id_len = measurement_id.len();
        1 + var_int_size(id_len as i32)
            + id_len
            + u_var_int_size(data_size as u32)
            + TSDataType::serialized_size()
            + CompressionType::serialized_size()
            + TSEncoding::serialized_size()
    }

    /// Exact serialized size for the current `measurement_id`/`data_size`
    /// (`ChunkHeader.getSerializedSize(String, int)`).
    pub fn serialized_size_of(measurement_id: &str, data_size: i32) -> usize {
        Self::compute_serialized_size(measurement_id, data_size)
    }

    /// Estimated size when `dataSize` is unknown (`getSerializedSize(String)`).
    pub fn estimated_serialized_size_of(measurement_id: &str) -> usize {
        1 + var_int_size(measurement_id.len() as i32)
            + measurement_id.len()
            + 4
            + 1
            + TSDataType::serialized_size()
            + CompressionType::serialized_size()
            + TSEncoding::serialized_size()
    }

    pub fn serialized_size(&self) -> usize {
        self.serialized_size
    }

    /// Deserializes after the marker byte (`chunk_type`) has been consumed.
    pub fn deserialize(buf: &mut &[u8], chunk_type: u8) -> Result<Self> {
        let measurement_id = read_var_opt_string_slice(buf)?.unwrap_or_default();
        let data_size = read_unsigned_var_int_slice(buf)? as i32;
        let data_type = read_data_type_slice(buf)?;
        let compression = read_compression_type_slice(buf)?;
        let encoding = read_encoding_slice(buf)?;
        Ok(Self::with_chunk_type(
            chunk_type,
            measurement_id,
            data_size,
            data_type,
            compression,
            encoding,
        ))
    }

    /// Deserializes including the leading marker byte (`deserializeFrom(TsFileInput, offset)`).
    pub fn deserialize_with_marker(buf: &mut &[u8]) -> Result<Self> {
        let chunk_type = read_u8_slice(buf)?;
        Self::deserialize(buf, chunk_type)
    }

    /// `deserializeCompressionTypeAndEncoding`: skips data size and data type.
    pub fn deserialize_compression_type_and_encoding(
        buf: &mut &[u8],
    ) -> Result<(CompressionType, TSEncoding)> {
        read_unsigned_var_int_slice(buf)?;
        read_u8_slice(buf)?;
        let c = read_compression_type_slice(buf)?;
        let e = read_encoding_slice(buf)?;
        Ok((c, e))
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_u8(self.chunk_type, out)?;
        n += write_var_opt_string(Some(&self.measurement_id), out)?;
        n += write_unsigned_var_int(self.data_size as u32, out)?;
        n += write_data_type(self.data_type, out)?;
        n += write_compression_type(self.compression_type, out)?;
        n += write_encoding(self.encoding_type, out)?;
        Ok(n)
    }

    pub fn merge_chunk_header(&mut self, other: &Self) {
        self.data_size = self.data_size.wrapping_add(other.data_size);
        self.num_of_pages += other.num_of_pages;
    }

    pub fn increase_page_nums(&mut self, n: i32) {
        self.num_of_pages += n;
    }

    pub fn is_time_chunk(&self) -> bool {
        MetaMarker::is_time_chunk(self.chunk_type)
    }

    pub fn is_value_chunk(&self) -> bool {
        MetaMarker::is_value_chunk(self.chunk_type)
    }
}

/// `ChunkGroupHeader`: marker `0` followed by the serialized device id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkGroupHeader {
    device_id: DeviceID,
    serialized_size: usize,
}

impl ChunkGroupHeader {
    pub fn new(device_id: DeviceID) -> Result<Self> {
        let mut tmp = Vec::new();
        device_id.serialize(&mut tmp)?;
        let len = tmp.len();
        // Java: Byte.BYTES + varIntSize(length) + length (ported verbatim).
        let serialized_size = 1 + var_int_size(len as i32) + len;
        Ok(Self {
            device_id,
            serialized_size,
        })
    }

    pub fn device_id(&self) -> &DeviceID {
        &self.device_id
    }

    pub fn serialized_size(&self) -> usize {
        self.serialized_size
    }

    /// `deserializeFrom(InputStream, markerRead, versionNumber)`.
    pub fn deserialize(buf: &mut &[u8], marker_read: bool, version_number: u8) -> Result<Self> {
        if !marker_read {
            let marker = read_u8_slice(buf)?;
            if marker != MetaMarker::CHUNK_GROUP_HEADER {
                return MetaMarker::handle_unexpected_marker(marker);
            }
        }
        let device_id = if version_number == TsFileConstant::VERSION_NUMBER {
            DeviceID::StringArray(StringArrayDeviceID::deserialize_slice(buf)?)
        } else {
            DeviceID::Plain(PlainDeviceID::deserialize_slice(buf)?)
        };
        Self::new(device_id)
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut n = write_u8(MetaMarker::CHUNK_GROUP_HEADER, out)?;
        n += self.device_id.serialize(out)?;
        Ok(n)
    }
}
