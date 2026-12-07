// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/PlainEncoder.java#PlainEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/PlainDecoder.java#PlainDecoder

use crate::config::TSFileConfig;
use crate::encoding::{Decoder, Encoder};
use crate::enums::{TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::utils::binary::Binary;
use crate::utils::bytes::{double_to_bytes, float_to_bytes};
use crate::utils::io::{
    read_f32_slice, read_f64_slice, read_i16_slice, read_i64_slice, read_u8_slice,
};
use crate::utils::varint::{put_var_int, read_var_int_slice};

/// `PLAIN` encoder supporting all TsFile value types (`BOOLEAN`, `INT32`, `DATE`, `INT64`,
/// `TIMESTAMP`, `FLOAT`, `DOUBLE`, `TEXT`, `STRING`, `BLOB`).
///
/// Important TsFile wire format rules:
/// - `INT32` / `DATE` use ZigZag `varInt` (`ReadWriteForEncodingUtils.writeVarInt`), NOT 4-byte fixed int.
/// - `INT64` / `TIMESTAMP` use 8-byte big-endian `i64`.
/// - `FLOAT` / `DOUBLE` use 4/8-byte big-endian IEEE754 with canonical quiet NaN (`floatToIntBits` / `doubleToLongBits`).
/// - `Binary` (`TEXT` / `STRING` / `BLOB`) writes ZigZag `varInt` byte length followed by raw bytes.
#[derive(Debug, Clone)]
pub struct PlainEncoder {
    data_type: TSDataType,
    max_string_length: usize,
}

impl PlainEncoder {
    pub const fn new(data_type: TSDataType, max_string_length: usize) -> Self {
        Self {
            data_type,
            max_string_length,
        }
    }

    pub fn for_type(data_type: TSDataType) -> Self {
        Self::new(data_type, TSFileConfig::default().max_string_length)
    }

    #[inline]
    pub const fn data_type(&self) -> TSDataType {
        self.data_type
    }
}

impl Encoder for PlainEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Plain
    }

    #[inline]
    fn encode_bool(&mut self, value: bool, out: &mut Vec<u8>) -> Result<()> {
        out.push(if value { 1 } else { 0 });
        Ok(())
    }

    #[inline]
    fn encode_i16(&mut self, value: i16, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&value.to_be_bytes());
        Ok(())
    }

    #[inline]
    fn encode_i32(&mut self, value: i32, out: &mut Vec<u8>) -> Result<()> {
        put_var_int(value, out);
        Ok(())
    }

    #[inline]
    fn encode_i64(&mut self, value: i64, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&value.to_be_bytes());
        Ok(())
    }

    #[inline]
    fn encode_f32(&mut self, value: f32, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&float_to_bytes(value));
        Ok(())
    }

    #[inline]
    fn encode_f64(&mut self, value: f64, out: &mut Vec<u8>) -> Result<()> {
        out.extend_from_slice(&double_to_bytes(value));
        Ok(())
    }

    #[inline]
    fn encode_binary(&mut self, value: &Binary, out: &mut Vec<u8>) -> Result<()> {
        put_var_int(value.len() as i32, out);
        out.extend_from_slice(value.values());
        Ok(())
    }

    #[inline]
    fn flush(&mut self, _out: &mut Vec<u8>) -> Result<()> {
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        match self.data_type {
            TSDataType::Boolean => 1,
            TSDataType::Int32 | TSDataType::Date | TSDataType::Float => 4,
            TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Double => 8,
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                4 + 4 * self.max_string_length
            }
            TSDataType::Vector | TSDataType::Unknown => 0,
        }
    }

    #[inline]
    fn max_byte_size(&self) -> usize {
        0
    }
}

/// `PLAIN` decoder mirroring `org.apache.tsfile.encoding.decoder.PlainDecoder`.
#[derive(Debug, Clone, Default)]
pub struct PlainDecoder;

impl PlainDecoder {
    pub const fn new() -> Self {
        Self
    }
}

impl Decoder for PlainDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Plain
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(!buf.is_empty())
    }

    #[inline]
    fn read_bool(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(read_u8_slice(buf)? != 0)
    }

    #[inline]
    fn read_i16(&mut self, buf: &mut &[u8]) -> Result<i16> {
        read_i16_slice(buf)
    }

    #[inline]
    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        read_var_int_slice(buf)
    }

    #[inline]
    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        read_i64_slice(buf)
    }

    #[inline]
    fn read_f32(&mut self, buf: &mut &[u8]) -> Result<f32> {
        read_f32_slice(buf)
    }

    #[inline]
    fn read_f64(&mut self, buf: &mut &[u8]) -> Result<f64> {
        read_f64_slice(buf)
    }

    #[inline]
    fn read_binary(&mut self, buf: &mut &[u8]) -> Result<Binary> {
        let len = read_var_int_slice(buf)?;
        if len < 0 {
            return Err(TsFileError::Corrupted(format!(
                "negative Binary length in PlainDecoder: {len}"
            )));
        }
        let len = len as usize;
        if buf.len() < len {
            return Err(TsFileError::UnexpectedEof {
                needed: len,
                remaining: buf.len(),
            });
        }
        let bytes = buf[..len].to_vec();
        *buf = &buf[len..];
        Ok(Binary::new(bytes))
    }

    #[inline]
    fn reset(&mut self) {}
}
