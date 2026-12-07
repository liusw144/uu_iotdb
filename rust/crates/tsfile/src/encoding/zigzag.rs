// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/IntZigzagEncoder.java#IntZigzagEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/LongZigzagEncoder.java#LongZigzagEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/IntZigzagDecoder.java#IntZigzagDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/LongZigzagDecoder.java#LongZigzagDecoder

use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::varint::{put_unsigned_var_int, read_unsigned_var_int_slice};

#[inline]
fn put_zigzag_u32_leb128(v: i32, out: &mut Vec<u8>) {
    let mut n = ((v << 1) ^ (v >> 31)) as u32;
    while (n & !0x7F) != 0 {
        out.push(((n as u8) & 0x7F) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

#[inline]
fn put_zigzag_u64_leb128(v: i64, out: &mut Vec<u8>) {
    let mut n = ((v << 1) ^ (v >> 63)) as u64;
    while (n & !0x7F) != 0 {
        out.push(((n as u8) & 0x7F) | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

/// ZigZag + LEB128 encoder for `INT32` and `DATE`
/// (`org.apache.tsfile.encoding.encoder.IntZigzagEncoder`).
#[derive(Debug, Clone, Default)]
pub struct IntZigzagEncoder {
    values: Vec<i32>,
    byte_cache: Vec<u8>,
}

impl IntZigzagEncoder {
    pub const fn new() -> Self {
        Self {
            values: Vec::new(),
            byte_cache: Vec::new(),
        }
    }
}

impl Encoder for IntZigzagEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Zigzag
    }

    #[inline]
    fn encode_i32(&mut self, value: i32, _out: &mut Vec<u8>) -> Result<()> {
        self.values.push(value);
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if self.values.is_empty() {
            return Ok(());
        }
        self.byte_cache.clear();
        for &v in &self.values {
            put_zigzag_u32_leb128(v, &mut self.byte_cache);
        }
        put_unsigned_var_int(self.byte_cache.len() as u32, out);
        put_unsigned_var_int(self.values.len() as u32, out);
        out.extend_from_slice(&self.byte_cache);
        self.values.clear();
        self.byte_cache.clear();
        Ok(())
    }

    fn max_byte_size(&self) -> usize {
        8 + self.values.len() * 4
    }
}

/// ZigZag + LEB128 encoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.encoder.LongZigzagEncoder`).
#[derive(Debug, Clone, Default)]
pub struct LongZigzagEncoder {
    values: Vec<i64>,
    byte_cache: Vec<u8>,
}

impl LongZigzagEncoder {
    pub const fn new() -> Self {
        Self {
            values: Vec::new(),
            byte_cache: Vec::new(),
        }
    }
}

impl Encoder for LongZigzagEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Zigzag
    }

    #[inline]
    fn encode_i64(&mut self, value: i64, _out: &mut Vec<u8>) -> Result<()> {
        self.values.push(value);
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if self.values.is_empty() {
            return Ok(());
        }
        self.byte_cache.clear();
        for &v in &self.values {
            put_zigzag_u64_leb128(v, &mut self.byte_cache);
        }
        put_unsigned_var_int(self.byte_cache.len() as u32, out);
        put_unsigned_var_int(self.values.len() as u32, out);
        out.extend_from_slice(&self.byte_cache);
        self.values.clear();
        self.byte_cache.clear();
        Ok(())
    }

    fn max_byte_size(&self) -> usize {
        8 + self.values.len() * 4
    }
}

/// ZigZag + LEB128 decoder for `INT32` and `DATE`
/// (`org.apache.tsfile.encoding.decoder.IntZigzagDecoder`).
#[derive(Debug, Clone, Default)]
pub struct IntZigzagDecoder {
    current_count: usize,
    byte_cache: Vec<u8>,
    cache_pos: usize,
}

impl IntZigzagDecoder {
    pub const fn new() -> Self {
        Self {
            current_count: 0,
            byte_cache: Vec::new(),
            cache_pos: 0,
        }
    }

    fn load_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let length = read_unsigned_var_int_slice(buf)? as usize;
        let number = read_unsigned_var_int_slice(buf)? as usize;
        if buf.len() < length {
            return Err(TsFileError::UnexpectedEof {
                needed: length,
                remaining: buf.len(),
            });
        }
        self.byte_cache.clear();
        self.byte_cache.extend_from_slice(&buf[..length]);
        *buf = &buf[length..];
        self.cache_pos = 0;
        self.current_count = number;
        Ok(())
    }
}

impl Decoder for IntZigzagDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Zigzag
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.current_count > 0 || !buf.is_empty())
    }

    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        if self.current_count == 0 {
            self.load_block(buf)?;
            if self.current_count == 0 {
                return Err(TsFileError::Corrupted(
                    "IntZigzagDecoder block has count == 0".to_string(),
                ));
            }
        }
        let mut cache_slice = &self.byte_cache[self.cache_pos..];
        let n = read_unsigned_var_int_slice(&mut cache_slice)?;
        self.cache_pos = self.byte_cache.len() - cache_slice.len();
        self.current_count -= 1;
        Ok(((n >> 1) as i32) ^ -((n & 1) as i32))
    }

    fn reset(&mut self) {
        self.current_count = 0;
        self.byte_cache.clear();
        self.cache_pos = 0;
    }
}

/// ZigZag + LEB128 decoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.decoder.LongZigzagDecoder`).
#[derive(Debug, Clone, Default)]
pub struct LongZigzagDecoder {
    current_count: usize,
    byte_cache: Vec<u8>,
    cache_pos: usize,
}

impl LongZigzagDecoder {
    pub const fn new() -> Self {
        Self {
            current_count: 0,
            byte_cache: Vec::new(),
            cache_pos: 0,
        }
    }

    fn load_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let length = read_unsigned_var_int_slice(buf)? as usize;
        let number = read_unsigned_var_int_slice(buf)? as usize;
        if buf.len() < length {
            return Err(TsFileError::UnexpectedEof {
                needed: length,
                remaining: buf.len(),
            });
        }
        self.byte_cache.clear();
        self.byte_cache.extend_from_slice(&buf[..length]);
        *buf = &buf[length..];
        self.cache_pos = 0;
        self.current_count = number;
        Ok(())
    }
}

impl Decoder for LongZigzagDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Zigzag
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.current_count > 0 || !buf.is_empty())
    }

    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        if self.current_count == 0 {
            self.load_block(buf)?;
            if self.current_count == 0 {
                return Err(TsFileError::Corrupted(
                    "LongZigzagDecoder block has count == 0".to_string(),
                ));
            }
        }
        let mut n: u64 = 0;
        let mut shift: u32 = 0;
        let mut last_byte: u64 = 0;
        while self.cache_pos < self.byte_cache.len() {
            let b = self.byte_cache[self.cache_pos];
            self.cache_pos += 1;
            if (b & 0x80) != 0 {
                if shift >= 63 {
                    return Err(TsFileError::Corrupted(
                        "LongZigzagDecoder varlong exceeds 10 bytes".to_string(),
                    ));
                }
                n |= ((b & 0x7F) as u64) << shift;
                shift += 7;
            } else {
                last_byte = b as u64;
                break;
            }
        }
        n |= last_byte.wrapping_shl(shift);
        self.current_count -= 1;
        Ok(((n >> 1) as i64) ^ -((n & 1) as i64))
    }

    fn reset(&mut self) {
        self.current_count = 0;
        self.byte_cache.clear();
        self.cache_pos = 0;
    }
}
