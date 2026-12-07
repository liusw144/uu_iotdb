// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/CamelEncoder.java#CamelEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/CamelDecoder.java#CamelDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/common/bitStream/BitOutputStream.java#BitOutputStream
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/common/bitStream/BitInputStream.java#BitInputStream

use crate::encoding::float::java_math_round_f64;
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::varint::{put_var_int, read_var_int_slice};

const BITS_FOR_SIGN: u32 = 1;
const BITS_FOR_TYPE: u32 = 1;
const BITS_FOR_FIRST_VALUE: u32 = 64;
const BITS_FOR_LEADING_ZEROS: u32 = 6;
const BITS_FOR_SIGNIFICANT_BITS: u32 = 6;
const BITS_FOR_DECIMAL_COUNT: u32 = 4;
const DOUBLE_TOTAL_BITS: u32 = 64;
const DOUBLE_MANTISSA_BITS: u32 = 52;
const ENCODER_DECIMAL_MAX_COUNT: usize = 10;
const DECODER_DECIMAL_MAX_COUNT: usize = 15;

const POWERS: [i64; DECODER_DECIMAL_MAX_COUNT] = [
    10,
    100,
    1_000,
    10_000,
    100_000,
    1_000_000,
    10_000_000,
    100_000_000,
    1_000_000_000,
    10_000_000_000,
    100_000_000_000,
    1_000_000_000_000,
    10_000_000_000_000,
    100_000_000_000_000,
    1_000_000_000_000_000,
];

/// `threshold[l - 1] = powers[l - 1] / (1 << l)` (integer division).
fn threshold(l: usize) -> i64 {
    POWERS[l - 1] / (1i64 << l)
}

/// `Double.doubleToLongBits` (all NaNs canonicalized).
#[inline]
fn double_to_long_bits(v: f64) -> u64 {
    if v.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        v.to_bits()
    }
}

#[derive(Debug, Clone, Default)]
struct BitWriter {
    bytes: Vec<u8>,
    cur: u8,
    cnt: u32,
    bits_written: i32,
}

impl BitWriter {
    fn write_bits(&mut self, data: u64, num_bits: u32) {
        self.bits_written += num_bits as i32;
        for i in (0..num_bits).rev() {
            self.cur = (self.cur << 1) | (((data >> i) & 1) as u8);
            self.cnt += 1;
            if self.cnt == 8 {
                self.bytes.push(self.cur);
                self.cur = 0;
                self.cnt = 0;
            }
        }
    }

    fn write_bit(&mut self, bit: bool) {
        self.write_bits(bit as u64, 1);
    }

    fn write_var_long(&mut self, value: i64) {
        let mut u = ((value << 1) ^ (value >> 63)) as u64;
        while (u & !0x7F) != 0 {
            self.write_bits(u & 0x7F, 7);
            self.write_bit(true);
            u >>= 7;
        }
        self.write_bits(u & 0x7F, 7);
        self.write_bit(false);
    }

    /// Pads the last partial byte with zeros (`BitOutputStream.close`).
    fn finish(&mut self) -> i32 {
        if self.cnt > 0 {
            self.bytes.push(self.cur << (8 - self.cnt));
            self.cur = 0;
            self.cnt = 0;
        }
        self.bits_written
    }

    fn reset(&mut self) {
        self.bytes.clear();
        self.cur = 0;
        self.cnt = 0;
        self.bits_written = 0;
    }
}

/// Camel encoder for `DOUBLE` (`org.apache.tsfile.encoding.encoder.CamelEncoder`).
#[derive(Debug, Clone)]
pub struct CamelEncoder {
    stored_val: i64,
    is_first: bool,
    previous_value: u64,
    has_pending: bool,
    gorilla_leading_zeros: u32,
    gorilla_trailing_zeros: u32,
    writer: BitWriter,
}

impl Default for CamelEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl CamelEncoder {
    pub fn new() -> Self {
        Self {
            stored_val: 0,
            is_first: true,
            previous_value: 0,
            has_pending: false,
            gorilla_leading_zeros: i32::MAX as u32,
            gorilla_trailing_zeros: 0,
            writer: BitWriter::default(),
        }
    }

    fn reset_state(&mut self) {
        self.is_first = true;
        self.stored_val = 0;
        self.previous_value = 0;
        self.has_pending = false;
        self.gorilla_leading_zeros = i32::MAX as u32;
        self.gorilla_trailing_zeros = 0;
    }

    fn gorilla_encode(&mut self, value: f64) {
        let curr = double_to_long_bits(value);
        let xor = curr ^ self.previous_value;
        if xor == 0 {
            self.writer.write_bit(false);
        } else {
            self.writer.write_bit(true);
            let leading = xor.leading_zeros();
            let trailing = xor.trailing_zeros();
            if leading >= self.gorilla_leading_zeros && trailing >= self.gorilla_trailing_zeros {
                self.writer.write_bit(false);
                let sig =
                    DOUBLE_TOTAL_BITS - self.gorilla_leading_zeros - self.gorilla_trailing_zeros;
                self.writer
                    .write_bits(xor >> self.gorilla_trailing_zeros, sig);
            } else {
                self.writer.write_bit(true);
                self.writer
                    .write_bits(leading as u64, BITS_FOR_LEADING_ZEROS);
                let sig = DOUBLE_TOTAL_BITS - leading - trailing;
                self.writer
                    .write_bits((sig - 1) as u64, BITS_FOR_SIGNIFICANT_BITS);
                self.writer.write_bits(xor >> trailing, sig);
                self.gorilla_leading_zeros = leading;
                self.gorilla_trailing_zeros = trailing;
            }
        }
        self.previous_value = curr;
    }

    fn add_value(&mut self, value: f64) {
        if self.is_first {
            self.is_first = false;
            self.stored_val = value as i64;
            self.writer
                .write_bits(value.to_bits(), BITS_FOR_FIRST_VALUE);
        } else {
            self.compress_value(value);
        }
        self.previous_value = double_to_long_bits(value);
    }

    fn compress_value(&mut self, original: f64) {
        let sign_bit = (double_to_long_bits(original) >> 63) & 1;
        self.writer.write_bits(sign_bit, BITS_FOR_SIGN);

        let value = original.abs();
        if value > (i64::MAX as f64)
            || value == 0.0
            || value.log10().floor().abs() > (ENCODER_DECIMAL_MAX_COUNT as f64)
        {
            self.writer.write_bits(0, BITS_FOR_TYPE);
            self.gorilla_encode(value);
            return;
        }

        let integer_part = value as i64;
        let mut num_digits = 1usize;
        let mut abs_int = integer_part.wrapping_abs();
        while abs_int >= 10 {
            abs_int /= 10;
            num_digits += 1;
        }

        let mut factor = 1.0f64;
        let mut decimal_count = 0usize;
        while (value * factor - (java_math_round_f64(value * factor) as f64)).abs() > 0.0 {
            factor *= 10.0;
            decimal_count += 1;
            if num_digits + decimal_count > ENCODER_DECIMAL_MAX_COUNT {
                break;
            }
        }
        decimal_count = decimal_count.max(1);

        if decimal_count + num_digits <= ENCODER_DECIMAL_MAX_COUNT {
            let pow = POWERS[decimal_count - 1];
            let decimal_value = java_math_round_f64(value * (pow as f64)) % pow;

            self.writer.write_bits(1, BITS_FOR_TYPE);
            // compressIntegerValue
            let diff = integer_part.wrapping_sub(self.stored_val);
            self.stored_val = integer_part;
            self.writer.write_var_long(diff);
            // compressDecimalValue
            self.writer
                .write_bits((decimal_count - 1) as u64, BITS_FOR_DECIMAL_COUNT);
            let thresh = threshold(decimal_count);
            let mut m = decimal_value as i32;
            if decimal_value >= thresh {
                self.writer.write_bit(true);
                m = (decimal_value % thresh) as i32;
                let xor = (((decimal_value as f64) / (pow as f64)) + 1.0).to_bits()
                    ^ (((m as f64) / (pow as f64)) + 1.0).to_bits();
                self.writer.write_bits(
                    xor >> (DOUBLE_MANTISSA_BITS - decimal_count as u32),
                    decimal_count as u32,
                );
            } else {
                self.writer.write_bit(false);
            }
            self.writer.write_var_long(m as i64);
        } else {
            self.writer.write_bits(0, BITS_FOR_TYPE);
            self.gorilla_encode(value);
        }
    }
}

impl Encoder for CamelEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Camel
    }

    fn encode_f64(&mut self, value: f64, _out: &mut Vec<u8>) -> Result<()> {
        self.add_value(value);
        self.has_pending = true;
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if !self.has_pending {
            return Ok(());
        }
        let written_bits = self.writer.finish();
        put_var_int(written_bits, out);
        out.extend_from_slice(&self.writer.bytes);
        self.writer.reset();
        self.reset_state();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        8
    }

    fn max_byte_size(&self) -> usize {
        1 + self.writer.bytes.len() + 8 + 8
    }
}

struct BitReader<'a> {
    bytes: &'a [u8],
    pos: usize,
    buffer: u8,
    buf_cnt: u32,
    total_bits: i64,
    bits_read: i64,
}

impl<'a> BitReader<'a> {
    fn new(bytes: &'a [u8], total_bits: i64) -> Self {
        Self {
            bytes,
            pos: 0,
            buffer: 0,
            buf_cnt: 0,
            total_bits,
            bits_read: 0,
        }
    }

    fn available_bits(&self) -> i64 {
        let remaining = ((self.bytes.len() - self.pos) as i64) * 8 + self.buf_cnt as i64;
        remaining.min(self.total_bits - self.bits_read)
    }

    fn next_bit(&mut self) -> Result<u64> {
        if self.buf_cnt == 0 {
            let b = *self.bytes.get(self.pos).ok_or(TsFileError::UnexpectedEof {
                needed: 1,
                remaining: 0,
            })?;
            self.pos += 1;
            self.buffer = b;
            self.buf_cnt = 8;
        }
        self.buf_cnt -= 1;
        Ok(((self.buffer >> self.buf_cnt) & 1) as u64)
    }

    fn read_bits(&mut self, num_bits: u32) -> Result<u64> {
        if self.available_bits() <= 0 {
            return Err(TsFileError::UnexpectedEof {
                needed: 1,
                remaining: 0,
            });
        }
        self.bits_read += num_bits as i64;
        let mut v = 0u64;
        for _ in 0..num_bits {
            v = (v << 1) | self.next_bit()?;
        }
        Ok(v)
    }

    fn read_bit(&mut self) -> Result<bool> {
        Ok(self.read_bits(1)? == 1)
    }

    fn read_var_long(&mut self) -> Result<i64> {
        let mut result = 0u64;
        let mut shift = 0u32;
        loop {
            let chunk = self.read_bits(7)?;
            let has_next = self.read_bit()?;
            result |= chunk << shift;
            shift += 7;
            if !has_next {
                break;
            }
            if shift >= 64 {
                return Err(TsFileError::Corrupted(
                    "Camel VarLong too long: overflow".to_string(),
                ));
            }
        }
        Ok(((result >> 1) as i64) ^ -((result & 1) as i64))
    }
}

/// Camel decoder for `DOUBLE` (`org.apache.tsfile.encoding.decoder.CamelDecoder`).
#[derive(Debug, Clone)]
pub struct CamelDecoder {
    cache: Vec<f64>,
    cache_index: usize,
}

impl Default for CamelDecoder {
    fn default() -> Self {
        Self::new()
    }
}

struct BlockState {
    previous_value: u64,
    is_first: bool,
    stored_val: i64,
    scale: f64,
    gorilla_leading_zeros: u32,
    gorilla_trailing_zeros: u32,
}

impl CamelDecoder {
    pub const fn new() -> Self {
        Self {
            cache: Vec::new(),
            cache_index: 0,
        }
    }

    fn gorilla_decode(st: &mut BlockState, r: &mut BitReader<'_>) -> Result<f64> {
        let control = r.read_bit()?;
        if !control {
            return Ok(f64::from_bits(st.previous_value));
        }
        let reuse_block = !r.read_bit()?;
        let xor;
        if reuse_block {
            let sig = DOUBLE_TOTAL_BITS
                .checked_sub(st.gorilla_leading_zeros)
                .and_then(|v| v.checked_sub(st.gorilla_trailing_zeros))
                .ok_or_else(|| {
                    TsFileError::Corrupted("invalid Camel gorilla window".to_string())
                })?;
            if sig == 0 {
                return Ok(f64::from_bits(st.previous_value));
            }
            xor = r.read_bits(sig)? << st.gorilla_trailing_zeros;
        } else {
            st.gorilla_leading_zeros = r.read_bits(BITS_FOR_LEADING_ZEROS)? as u32;
            let sig = r.read_bits(BITS_FOR_SIGNIFICANT_BITS)? as u32 + 1;
            st.gorilla_trailing_zeros = DOUBLE_TOTAL_BITS
                .checked_sub(st.gorilla_leading_zeros)
                .and_then(|v| v.checked_sub(sig))
                .ok_or_else(|| {
                    TsFileError::Corrupted("invalid Camel gorilla window".to_string())
                })?;
            xor = r.read_bits(sig)? << st.gorilla_trailing_zeros;
        }
        st.previous_value ^= xor;
        Ok(f64::from_bits(st.previous_value))
    }

    fn read_decimal(st: &mut BlockState, r: &mut BitReader<'_>) -> Result<f64> {
        let count = r.read_bits(BITS_FOR_DECIMAL_COUNT)? as usize + 1;
        if count > DECODER_DECIMAL_MAX_COUNT {
            return Err(TsFileError::Corrupted(format!(
                "invalid Camel decimal count: {count}"
            )));
        }
        let has_xor = r.read_bit()?;
        let mut xor = 0u64;
        if has_xor {
            let bits = r.read_bits(count as u32)?;
            xor = bits << (DOUBLE_MANTISSA_BITS - count as u32);
        }
        let m_val = r.read_var_long()?;
        let pow = POWERS[count - 1] as f64;
        let frac = if has_xor {
            let base = (m_val as f64) / pow + 1.0;
            let merged = xor ^ base.to_bits();
            f64::from_bits(merged) - 1.0
        } else {
            (m_val as f64) / pow
        };
        st.scale = pow;
        Ok(java_math_round_f64(frac * st.scale) as f64)
    }

    fn next_value(st: &mut BlockState, r: &mut BitReader<'_>) -> Result<f64> {
        let sign_bit = r.read_bits(BITS_FOR_SIGN)?;
        let sign = if sign_bit == 1 { -1.0 } else { 1.0 };
        let use_camel = r.read_bits(BITS_FOR_TYPE)? == 1;
        if use_camel {
            let diff = r.read_var_long()?;
            st.stored_val = st.stored_val.wrapping_add(diff);
            let int_part = st.stored_val;
            let dec_part = Self::read_decimal(st, r)?;
            let value = if int_part >= 0 {
                ((int_part as f64) * st.scale + dec_part) / st.scale
            } else {
                -((int_part as f64) * st.scale + dec_part) / st.scale
            };
            Ok(sign * value)
        } else {
            Ok(sign * Self::gorilla_decode(st, r)?)
        }
    }

    fn read_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let block_bits = read_var_int_slice(buf)?;
        if block_bits <= 0 {
            return Err(TsFileError::Corrupted(format!(
                "Camel block with {block_bits} bits"
            )));
        }
        let nbytes = (block_bits as usize).div_ceil(8);
        if buf.len() < nbytes {
            return Err(TsFileError::UnexpectedEof {
                needed: nbytes,
                remaining: buf.len(),
            });
        }
        let block = &buf[..nbytes];
        let mut reader = BitReader::new(block, block_bits as i64);
        let mut st = BlockState {
            previous_value: 0,
            is_first: true,
            stored_val: 0,
            scale: 0.0,
            gorilla_leading_zeros: i32::MAX as u32,
            gorilla_trailing_zeros: 0,
        };
        let mut values = Vec::new();
        while reader.available_bits() > 0 {
            let result = if st.is_first {
                st.is_first = false;
                let first = f64::from_bits(reader.read_bits(BITS_FOR_FIRST_VALUE)?);
                st.stored_val = first as i64;
                first
            } else {
                Self::next_value(&mut st, &mut reader)?
            };
            st.previous_value = double_to_long_bits(result);
            values.push(result);
        }
        *buf = &buf[nbytes..];
        self.cache = values;
        self.cache_index = 0;
        Ok(())
    }
}

impl Decoder for CamelDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Camel
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.cache_index < self.cache.len() || !buf.is_empty())
    }

    fn read_f64(&mut self, buf: &mut &[u8]) -> Result<f64> {
        if self.cache_index >= self.cache.len() {
            if buf.is_empty() {
                return Err(TsFileError::Corrupted("Camel: no more data".to_string()));
            }
            self.read_block(buf)?;
        }
        let v = self.cache[self.cache_index];
        self.cache_index += 1;
        Ok(v)
    }

    fn reset(&mut self) {
        self.cache.clear();
        self.cache_index = 0;
    }
}
