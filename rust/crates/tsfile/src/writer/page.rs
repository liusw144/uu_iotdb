// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/page/PageWriter.java#PageWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/page/TimePageWriter.java#TimePageWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/page/ValuePageWriter.java#ValuePageWriter

use crate::compress::compress;
use crate::config::TSFileConfig;
use crate::encoding::{get_encoder_by_type, Encoder};
use crate::enums::{CompressionType, TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::metadata::MeasurementSchema;
use crate::reader::TsValue;
use crate::statistics::Statistics;
use crate::utils::io::write_i32;
use crate::utils::varint::write_unsigned_var_int;

pub(crate) fn encode_ts_value(
    encoder: &mut dyn Encoder,
    data_type: TSDataType,
    value: &TsValue,
    out: &mut Vec<u8>,
) -> Result<()> {
    match (data_type, value) {
        (TSDataType::Boolean, TsValue::Boolean(v)) => encoder.encode_bool(*v, out),
        (TSDataType::Int32, TsValue::Int32(v))
        | (TSDataType::Date, TsValue::Date(v))
        | (TSDataType::Date, TsValue::Int32(v)) => encoder.encode_i32(*v, out),
        (TSDataType::Int64, TsValue::Int64(v))
        | (TSDataType::Timestamp, TsValue::Timestamp(v))
        | (TSDataType::Timestamp, TsValue::Int64(v)) => encoder.encode_i64(*v, out),
        (TSDataType::Float, TsValue::Float(v)) => encoder.encode_f32(*v, out),
        (TSDataType::Double, TsValue::Double(v)) => encoder.encode_f64(*v, out),
        (TSDataType::Text, TsValue::Text(v))
        | (TSDataType::String, TsValue::String(v))
        | (TSDataType::Text, TsValue::String(v))
        | (TSDataType::String, TsValue::Text(v))
        | (TSDataType::Blob | TSDataType::Object, TsValue::Blob(v))
        | (TSDataType::Object, TsValue::Text(v))
        | (TSDataType::Object, TsValue::String(v)) => encoder.encode_binary(v, out),
        _ => Err(TsFileError::InvalidArgument(format!(
            "value {value:?} does not match schema data type {data_type:?}"
        ))),
    }
}

pub(crate) fn update_statistics(stats: &mut Statistics, time: i64, value: &TsValue) -> Result<()> {
    match (stats, value) {
        (Statistics::Boolean(s), TsValue::Boolean(v)) => s.update(time, *v),
        (Statistics::Int32(s), TsValue::Int32(v)) => s.update(time, *v),
        (Statistics::Date(s), TsValue::Date(v)) | (Statistics::Date(s), TsValue::Int32(v)) => {
            s.update(time, *v)
        }
        (Statistics::Int64(s), TsValue::Int64(v)) => s.update(time, *v),
        (Statistics::Timestamp(s), TsValue::Timestamp(v))
        | (Statistics::Timestamp(s), TsValue::Int64(v)) => s.update(time, *v),
        (Statistics::Float(s), TsValue::Float(v)) => s.update(time, *v),
        (Statistics::Double(s), TsValue::Double(v)) => s.update(time, *v),
        (Statistics::Text(s), TsValue::Text(v)) | (Statistics::Text(s), TsValue::String(v)) => {
            s.update(time, v)
        }
        (Statistics::String(s), TsValue::String(v)) | (Statistics::String(s), TsValue::Text(v)) => {
            s.update(time, v)
        }
        (Statistics::Blob(s), TsValue::Blob(v)) => s.update(time, v),
        (Statistics::Object(s), TsValue::Blob(v))
        | (Statistics::Object(s), TsValue::Text(v))
        | (Statistics::Object(s), TsValue::String(v)) => s.update(time, v),
        (st, val) => {
            return Err(TsFileError::InvalidArgument(format!(
                "statistics {:?} cannot update with value {val:?}",
                st.data_type()
            )));
        }
    }
    Ok(())
}

/// Non-aligned page writer (`PageWriter.java`).
pub struct PageWriter {
    data_type: TSDataType,
    value_encoding: TSEncoding,
    time_encoding: TSEncoding,
    compressor: CompressionType,
    time_encoder: Box<dyn Encoder>,
    value_encoder: Box<dyn Encoder>,
    time_out: Vec<u8>,
    value_out: Vec<u8>,
    statistics: Statistics,
}

impl PageWriter {
    pub fn from_schema(schema: &MeasurementSchema) -> Result<Self> {
        let cfg = TSFileConfig::default();
        Self::new(
            schema.data_type,
            schema.encoding,
            cfg.time_encoding,
            schema.compression_type,
        )
    }

    pub fn new(
        data_type: TSDataType,
        value_encoding: TSEncoding,
        time_encoding: TSEncoding,
        compressor: CompressionType,
    ) -> Result<Self> {
        Ok(Self {
            data_type,
            value_encoding,
            time_encoding,
            compressor,
            time_encoder: get_encoder_by_type(time_encoding, TSDataType::Int64)?,
            value_encoder: get_encoder_by_type(value_encoding, data_type)?,
            time_out: Vec::new(),
            value_out: Vec::new(),
            statistics: Statistics::new_by_type(data_type)?,
        })
    }

    pub fn write(&mut self, time: i64, value: &TsValue) -> Result<()> {
        self.time_encoder.encode_i64(time, &mut self.time_out)?;
        encode_ts_value(
            &mut *self.value_encoder,
            self.data_type,
            value,
            &mut self.value_out,
        )?;
        update_statistics(&mut self.statistics, time, value)?;
        Ok(())
    }

    #[inline]
    pub fn point_number(&self) -> i32 {
        self.statistics.count()
    }

    #[inline]
    pub fn statistics(&self) -> &Statistics {
        &self.statistics
    }

    pub fn estimate_max_mem_size(&self) -> usize {
        self.time_out.len()
            + self.value_out.len()
            + self.time_encoder.max_byte_size()
            + self.value_encoder.max_byte_size()
    }

    /// Flushes encoders and returns uncompressed page bytes: `varint(time_len) || time_bytes || value_bytes`.
    pub fn get_uncompressed_bytes(&mut self) -> Result<Vec<u8>> {
        self.time_encoder.flush(&mut self.time_out)?;
        self.value_encoder.flush(&mut self.value_out)?;
        let mut buf = Vec::with_capacity(self.time_out.len() + self.value_out.len() + 5);
        write_unsigned_var_int(self.time_out.len() as u32, &mut buf)?;
        buf.extend_from_slice(&self.time_out);
        buf.extend_from_slice(&self.value_out);
        Ok(buf)
    }

    /// Serializes page header + compressed payload into `page_buffer`.
    /// Returns `size_without_statistic` when `first == true` (bytes written for uncompressed/compressed sizes).
    pub fn write_page_header_and_data_into_buff(
        &mut self,
        page_buffer: &mut Vec<u8>,
        first: bool,
    ) -> Result<usize> {
        if self.statistics.count() == 0 {
            return Ok(0);
        }
        let uncompressed = self.get_uncompressed_bytes()?;
        let uncompressed_size = uncompressed.len() as u32;
        let compressed = compress(self.compressor, &uncompressed)?;
        let compressed_size = compressed.len() as u32;

        let before = page_buffer.len();
        write_unsigned_var_int(uncompressed_size, page_buffer)?;
        write_unsigned_var_int(compressed_size, page_buffer)?;
        let size_without_statistic = page_buffer.len() - before;
        if !first {
            self.statistics.serialize(page_buffer)?;
        }
        page_buffer.extend_from_slice(&compressed);
        Ok(if first { size_without_statistic } else { 0 })
    }

    /// Resets this page writer for the next page.
    pub fn reset(&mut self) -> Result<()> {
        self.time_out.clear();
        self.value_out.clear();
        self.time_encoder = get_encoder_by_type(self.time_encoding, TSDataType::Int64)?;
        self.value_encoder = get_encoder_by_type(self.value_encoding, self.data_type)?;
        self.statistics = Statistics::new_by_type(self.data_type)?;
        Ok(())
    }
}

/// Aligned time page writer (`TimePageWriter.java`).
pub struct TimePageWriter {
    time_encoding: TSEncoding,
    compressor: CompressionType,
    time_encoder: Box<dyn Encoder>,
    time_out: Vec<u8>,
    statistics: Statistics,
}

impl TimePageWriter {
    pub fn new(time_encoding: TSEncoding, compressor: CompressionType) -> Result<Self> {
        Ok(Self {
            time_encoding,
            compressor,
            time_encoder: get_encoder_by_type(time_encoding, TSDataType::Int64)?,
            time_out: Vec::new(),
            statistics: Statistics::new_by_type(TSDataType::Vector)?,
        })
    }

    pub fn write(&mut self, time: i64) -> Result<()> {
        self.time_encoder.encode_i64(time, &mut self.time_out)?;
        if let Statistics::Time(ref mut s) = self.statistics {
            s.update(time);
        }
        Ok(())
    }

    #[inline]
    pub fn point_number(&self) -> i32 {
        self.statistics.count()
    }

    #[inline]
    pub fn statistics(&self) -> &Statistics {
        &self.statistics
    }

    pub fn estimate_max_mem_size(&self) -> usize {
        self.time_out.len() + self.time_encoder.max_byte_size()
    }

    pub fn get_uncompressed_bytes(&mut self) -> Result<Vec<u8>> {
        self.time_encoder.flush(&mut self.time_out)?;
        Ok(self.time_out.clone())
    }

    pub fn write_page_header_and_data_into_buff(
        &mut self,
        page_buffer: &mut Vec<u8>,
        first: bool,
    ) -> Result<usize> {
        if self.statistics.count() == 0 {
            return Ok(0);
        }
        let uncompressed = self.get_uncompressed_bytes()?;
        let uncompressed_size = uncompressed.len() as u32;
        let compressed = compress(self.compressor, &uncompressed)?;
        let compressed_size = compressed.len() as u32;

        let before = page_buffer.len();
        write_unsigned_var_int(uncompressed_size, page_buffer)?;
        write_unsigned_var_int(compressed_size, page_buffer)?;
        let size_without_statistic = page_buffer.len() - before;
        if !first {
            self.statistics.serialize(page_buffer)?;
        }
        page_buffer.extend_from_slice(&compressed);
        Ok(if first { size_without_statistic } else { 0 })
    }

    pub fn reset(&mut self) -> Result<()> {
        self.time_out.clear();
        self.time_encoder = get_encoder_by_type(self.time_encoding, TSDataType::Int64)?;
        self.statistics = Statistics::new_by_type(TSDataType::Vector)?;
        Ok(())
    }
}

/// Aligned value page writer (`ValuePageWriter.java`).
pub struct ValuePageWriter {
    data_type: TSDataType,
    value_encoding: TSEncoding,
    compressor: CompressionType,
    value_encoder: Box<dyn Encoder>,
    value_out: Vec<u8>,
    bitmap_out: Vec<u8>,
    current_byte: u8,
    size: usize,
    statistics: Statistics,
}

impl ValuePageWriter {
    pub fn new(
        data_type: TSDataType,
        value_encoding: TSEncoding,
        compressor: CompressionType,
    ) -> Result<Self> {
        Ok(Self {
            data_type,
            value_encoding,
            compressor,
            value_encoder: get_encoder_by_type(value_encoding, data_type)?,
            value_out: Vec::new(),
            bitmap_out: Vec::new(),
            current_byte: 0,
            size: 0,
            statistics: Statistics::new_by_type(data_type)?,
        })
    }

    fn set_bit(&mut self, is_null: bool) {
        if !is_null {
            self.current_byte |= 0x80u8 >> (self.size % 8);
        }
        self.size += 1;
        if self.size % 8 == 0 {
            self.bitmap_out.push(self.current_byte);
            self.current_byte = 0;
        }
    }

    pub fn write(&mut self, time: i64, value: Option<&TsValue>) -> Result<()> {
        match value {
            Some(v) => {
                self.set_bit(false);
                encode_ts_value(
                    &mut *self.value_encoder,
                    self.data_type,
                    v,
                    &mut self.value_out,
                )?;
                update_statistics(&mut self.statistics, time, v)?;
            }
            None => {
                self.set_bit(true);
            }
        }
        Ok(())
    }

    #[inline]
    pub fn row_count(&self) -> usize {
        self.size
    }

    #[inline]
    pub fn point_number(&self) -> i32 {
        self.statistics.count()
    }

    #[inline]
    pub fn statistics(&self) -> &Statistics {
        &self.statistics
    }

    pub fn estimate_max_mem_size(&self) -> usize {
        self.value_out.len() + self.bitmap_out.len() + 1 + self.value_encoder.max_byte_size()
    }

    /// Flushes encoder & partial bitmap byte, returning `size: i32 BE || bitmap || value_bytes`.
    pub fn get_uncompressed_bytes(&mut self) -> Result<Vec<u8>> {
        self.value_encoder.flush(&mut self.value_out)?;
        if self.size % 8 != 0 {
            self.bitmap_out.push(self.current_byte);
            self.current_byte = 0;
        }
        let mut buf = Vec::with_capacity(4 + self.bitmap_out.len() + self.value_out.len());
        write_i32(self.size as i32, &mut buf)?;
        buf.extend_from_slice(&self.bitmap_out);
        buf.extend_from_slice(&self.value_out);
        Ok(buf)
    }

    pub fn write_empty_page_into_buff(page_buffer: &mut Vec<u8>) -> Result<usize> {
        let before = page_buffer.len();
        write_unsigned_var_int(0, page_buffer)?;
        Ok(page_buffer.len() - before)
    }

    pub fn write_page_header_and_data_into_buff(
        &mut self,
        page_buffer: &mut Vec<u8>,
        first: bool,
    ) -> Result<usize> {
        if self.size == 0 {
            return Ok(0);
        }
        if self.statistics.count() == 0 {
            return Self::write_empty_page_into_buff(page_buffer);
        }

        let uncompressed = self.get_uncompressed_bytes()?;
        let uncompressed_size = uncompressed.len() as u32;
        let compressed = compress(self.compressor, &uncompressed)?;
        let compressed_size = compressed.len() as u32;

        let before = page_buffer.len();
        write_unsigned_var_int(uncompressed_size, page_buffer)?;
        write_unsigned_var_int(compressed_size, page_buffer)?;
        let size_without_statistic = page_buffer.len() - before;
        if !first {
            self.statistics.serialize(page_buffer)?;
        }
        page_buffer.extend_from_slice(&compressed);
        Ok(if first { size_without_statistic } else { 0 })
    }

    pub fn reset(&mut self) -> Result<()> {
        self.value_out.clear();
        self.bitmap_out.clear();
        self.current_byte = 0;
        self.size = 0;
        self.value_encoder = get_encoder_by_type(self.value_encoding, self.data_type)?;
        self.statistics = Statistics::new_by_type(self.data_type)?;
        Ok(())
    }
}
