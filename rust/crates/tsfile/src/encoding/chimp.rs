// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/IntChimpEncoder.java#IntChimpEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/LongChimpEncoder.java#LongChimpEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/SinglePrecisionChimpEncoder.java#SinglePrecisionChimpEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DoublePrecisionChimpEncoder.java#DoublePrecisionChimpEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/IntChimpDecoder.java#IntChimpDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/LongChimpDecoder.java#LongChimpDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/SinglePrecisionChimpDecoder.java#SinglePrecisionChimpDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DoublePrecisionChimpDecoder.java#DoublePrecisionChimpDecoder

use crate::config::TSFileConfig;
use crate::encoding::gorilla::{GorillaBitReaderV2, GorillaBitWriterV2};
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::Result;

const CHIMP_ENDING_FLOAT_BITS: i32 = 0x7fc0_0000u32 as i32;
const CHIMP_ENDING_DOUBLE_BITS: i64 = 0x7ff8_0000_0000_0000u64 as i64;

const LEADING_REPRESENTATION_ENC: [u64; 64] = [
    0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 4, 4, 5, 5, 6, 6, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
];

const LEADING_ROUND_ENC: [u32; 64] = [
    0, 0, 0, 0, 0, 0, 0, 0, 8, 8, 8, 8, 12, 12, 12, 12, 16, 16, 18, 18, 20, 20, 22, 22, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
    24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24, 24,
];

const LEADING_REPRESENTATION_DEC: [u32; 8] = [0, 8, 12, 16, 18, 20, 22, 24];

// 32-bit Chimp constants (PREVIOUS_VALUES = 64)
const INT_PREVIOUS_VALUES: usize = 64;
const INT_PREVIOUS_VALUES_LOG2: u32 = 6;
const INT_THRESHOLD: u32 = 5 + INT_PREVIOUS_VALUES_LOG2; // 11
const INT_SET_LSB: usize = (1usize << (INT_THRESHOLD + 1)) - 1; // 4095
const INT_CASE_ZERO_METADATA_LEN: u32 = INT_PREVIOUS_VALUES_LOG2 + 2; // 8
const INT_CASE_ONE_METADATA_LEN: u32 = INT_PREVIOUS_VALUES_LOG2 + 10; // 16
const INT_DEC_CASE_ONE_METADATA_LEN: u32 = INT_PREVIOUS_VALUES_LOG2 + 8; // 14 (after 2 control bits)

// 64-bit Chimp constants (PREVIOUS_VALUES = 128)
const LONG_PREVIOUS_VALUES: usize = 128;
const LONG_PREVIOUS_VALUES_LOG2: u32 = 7;
const LONG_THRESHOLD: u32 = 6 + LONG_PREVIOUS_VALUES_LOG2; // 13
const LONG_SET_LSB: usize = (1usize << (LONG_THRESHOLD + 1)) - 1; // 16383
const LONG_CASE_ZERO_METADATA_LEN: u32 = LONG_PREVIOUS_VALUES_LOG2 + 2; // 9
const LONG_CASE_ONE_METADATA_LEN: u32 = LONG_PREVIOUS_VALUES_LOG2 + 11; // 18
const LONG_DEC_CASE_ONE_METADATA_LEN: u32 = LONG_PREVIOUS_VALUES_LOG2 + 9; // 16 (after 2 control bits)

/// Chimp-64 ring-buffer encoder for 32-bit values (`INT32`, `DATE`)
/// (`org.apache.tsfile.encoding.encoder.IntChimpEncoder`).
#[derive(Debug, Clone)]
pub struct IntChimpEncoder {
    first_value_was_written: bool,
    stored_leading_zeros: u32,
    stored_values: [i32; INT_PREVIOUS_VALUES],
    indices: Vec<usize>,
    index: usize,
    current: usize,
    writer: GorillaBitWriterV2,
}

impl Default for IntChimpEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntChimpEncoder {
    pub fn new() -> Self {
        Self {
            first_value_was_written: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_values: [0; INT_PREVIOUS_VALUES],
            indices: vec![0; INT_SET_LSB + 1],
            index: 0,
            current: 0,
            writer: GorillaBitWriterV2::new(),
        }
    }

    fn reset(&mut self) {
        self.first_value_was_written = false;
        self.stored_leading_zeros = i32::MAX as u32;
        self.stored_values = [0; INT_PREVIOUS_VALUES];
        self.indices.fill(0);
        self.index = 0;
        self.current = 0;
        self.writer.reset();
    }

    pub(crate) fn encode_raw_i32(&mut self, value: i32, out: &mut Vec<u8>) {
        if !self.first_value_was_written {
            self.stored_values[self.current] = value;
            self.writer.write_bits(
                value as u32 as u64,
                TSFileConfig::VALUE_BITS_LENGTH_32BIT,
                out,
            );
            self.indices[(value as usize) & INT_SET_LSB] = self.index;
            self.first_value_was_written = true;
            return;
        }

        let key = (value as usize) & INT_SET_LSB;
        let curr_index = self.indices[key];
        let (previous_index, xor, trailing_zeros) = if self.index - curr_index < INT_PREVIOUS_VALUES
        {
            let candidate_idx = curr_index % INT_PREVIOUS_VALUES;
            let temp_xor = (value ^ self.stored_values[candidate_idx]) as u32;
            let tz = temp_xor.trailing_zeros();
            if tz > INT_THRESHOLD {
                (candidate_idx, temp_xor, tz)
            } else {
                let prev_idx = self.index % INT_PREVIOUS_VALUES;
                (prev_idx, (self.stored_values[prev_idx] ^ value) as u32, tz)
            }
        } else {
            let prev_idx = self.index % INT_PREVIOUS_VALUES;
            (prev_idx, (self.stored_values[prev_idx] ^ value) as u32, 0)
        };

        if xor == 0 {
            self.writer
                .write_bits(previous_index as u64, INT_CASE_ZERO_METADATA_LEN, out);
            self.stored_leading_zeros = TSFileConfig::VALUE_BITS_LENGTH_32BIT + 1;
        } else {
            let leading_zeros = LEADING_ROUND_ENC[xor.leading_zeros() as usize];
            if trailing_zeros > INT_THRESHOLD {
                let sig_bits =
                    TSFileConfig::VALUE_BITS_LENGTH_32BIT - leading_zeros - trailing_zeros;
                let meta = 256u64 * ((INT_PREVIOUS_VALUES + previous_index) as u64)
                    + 32u64 * LEADING_REPRESENTATION_ENC[leading_zeros as usize]
                    + (sig_bits as u64);
                self.writer.write_bits(meta, INT_CASE_ONE_METADATA_LEN, out);
                self.writer
                    .write_bits((xor >> trailing_zeros) as u64, sig_bits, out);
                self.stored_leading_zeros = TSFileConfig::VALUE_BITS_LENGTH_32BIT + 1;
            } else if leading_zeros == self.stored_leading_zeros {
                self.writer.write_bit(out);
                self.writer.skip_bit(out);
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_32BIT - leading_zeros;
                self.writer.write_bits(xor as u64, sig_bits, out);
            } else {
                self.stored_leading_zeros = leading_zeros;
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_32BIT - leading_zeros;
                self.writer.write_bits(
                    24u64 + LEADING_REPRESENTATION_ENC[leading_zeros as usize],
                    5,
                    out,
                );
                self.writer.write_bits(xor as u64, sig_bits, out);
            }
        }

        self.current = (self.current + 1) % INT_PREVIOUS_VALUES;
        self.stored_values[self.current] = value;
        self.index += 1;
        self.indices[key] = self.index;
    }

    pub(crate) fn finish_with_sentinel(&mut self, sentinel: i32, out: &mut Vec<u8>) {
        self.encode_raw_i32(sentinel, out);
        self.writer.flush_ending_byte(out);
        self.reset();
    }
}

impl Encoder for IntChimpEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn encode_i32(&mut self, value: i32, out: &mut Vec<u8>) -> Result<()> {
        self.encode_raw_i32(value, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.finish_with_sentinel(i32::MIN, out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        ((2 + TSFileConfig::LEADING_ZERO_BITS_LENGTH_32BIT
            + TSFileConfig::MEANINGFUL_XOR_BITS_LENGTH_32BIT
            + TSFileConfig::VALUE_BITS_LENGTH_32BIT)
            / 8
            + 1) as usize
    }
}

/// Chimp-128 ring-buffer encoder for 64-bit values (`INT64`, `TIMESTAMP`)
/// (`org.apache.tsfile.encoding.encoder.LongChimpEncoder`).
#[derive(Debug, Clone)]
pub struct LongChimpEncoder {
    first_value_was_written: bool,
    stored_leading_zeros: u32,
    stored_values: [i64; LONG_PREVIOUS_VALUES],
    indices: Vec<usize>,
    index: usize,
    current: usize,
    writer: GorillaBitWriterV2,
}

impl Default for LongChimpEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongChimpEncoder {
    pub fn new() -> Self {
        Self {
            first_value_was_written: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_values: [0; LONG_PREVIOUS_VALUES],
            indices: vec![0; LONG_SET_LSB + 1],
            index: 0,
            current: 0,
            writer: GorillaBitWriterV2::new(),
        }
    }

    fn reset(&mut self) {
        self.first_value_was_written = false;
        self.stored_leading_zeros = i32::MAX as u32;
        self.stored_values = [0; LONG_PREVIOUS_VALUES];
        self.indices.fill(0);
        self.index = 0;
        self.current = 0;
        self.writer.reset();
    }

    pub(crate) fn encode_raw_i64(&mut self, value: i64, out: &mut Vec<u8>) {
        if !self.first_value_was_written {
            self.stored_values[self.current] = value;
            self.writer
                .write_bits(value as u64, TSFileConfig::VALUE_BITS_LENGTH_64BIT, out);
            self.indices[(value as usize) & LONG_SET_LSB] = self.index;
            self.first_value_was_written = true;
            return;
        }

        let key = (value as usize) & LONG_SET_LSB;
        let curr_index = self.indices[key];
        let (previous_index, xor, trailing_zeros) =
            if self.index - curr_index < LONG_PREVIOUS_VALUES {
                let candidate_idx = curr_index % LONG_PREVIOUS_VALUES;
                let temp_xor = (value ^ self.stored_values[candidate_idx]) as u64;
                let tz = temp_xor.trailing_zeros();
                if tz > LONG_THRESHOLD {
                    (candidate_idx, temp_xor, tz)
                } else {
                    let prev_idx = self.index % LONG_PREVIOUS_VALUES;
                    (prev_idx, (self.stored_values[prev_idx] ^ value) as u64, tz)
                }
            } else {
                let prev_idx = self.index % LONG_PREVIOUS_VALUES;
                (prev_idx, (self.stored_values[prev_idx] ^ value) as u64, 0)
            };

        if xor == 0 {
            self.writer
                .write_bits(previous_index as u64, LONG_CASE_ZERO_METADATA_LEN, out);
            self.stored_leading_zeros = TSFileConfig::VALUE_BITS_LENGTH_64BIT + 1;
        } else {
            let leading_zeros = LEADING_ROUND_ENC[xor.leading_zeros() as usize];
            if trailing_zeros > LONG_THRESHOLD {
                let sig_bits =
                    TSFileConfig::VALUE_BITS_LENGTH_64BIT - leading_zeros - trailing_zeros;
                let meta = 512u64 * ((LONG_PREVIOUS_VALUES + previous_index) as u64)
                    + 64u64 * LEADING_REPRESENTATION_ENC[leading_zeros as usize]
                    + (sig_bits as u64);
                self.writer
                    .write_bits(meta, LONG_CASE_ONE_METADATA_LEN, out);
                self.writer.write_bits(xor >> trailing_zeros, sig_bits, out);
                self.stored_leading_zeros = TSFileConfig::VALUE_BITS_LENGTH_64BIT + 1;
            } else if leading_zeros == self.stored_leading_zeros {
                self.writer.write_bit(out);
                self.writer.skip_bit(out);
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_64BIT - leading_zeros;
                self.writer.write_bits(xor, sig_bits, out);
            } else {
                self.stored_leading_zeros = leading_zeros;
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_64BIT - leading_zeros;
                self.writer.write_bits(
                    24u64 + LEADING_REPRESENTATION_ENC[leading_zeros as usize],
                    5,
                    out,
                );
                self.writer.write_bits(xor, sig_bits, out);
            }
        }

        self.current = (self.current + 1) % LONG_PREVIOUS_VALUES;
        self.stored_values[self.current] = value;
        self.index += 1;
        self.indices[key] = self.index;
    }

    pub(crate) fn finish_with_sentinel(&mut self, sentinel: i64, out: &mut Vec<u8>) {
        self.encode_raw_i64(sentinel, out);
        self.writer.flush_ending_byte(out);
        self.reset();
    }
}

impl Encoder for LongChimpEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn encode_i64(&mut self, value: i64, out: &mut Vec<u8>) -> Result<()> {
        self.encode_raw_i64(value, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.finish_with_sentinel(i64::MIN, out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        ((2 + TSFileConfig::LEADING_ZERO_BITS_LENGTH_64BIT
            + TSFileConfig::MEANINGFUL_XOR_BITS_LENGTH_64BIT
            + TSFileConfig::VALUE_BITS_LENGTH_64BIT)
            / 8
            + 1) as usize
    }
}

/// Chimp encoder for `FLOAT` (`org.apache.tsfile.encoding.encoder.SinglePrecisionChimpEncoder`).
#[derive(Debug, Clone, Default)]
pub struct SinglePrecisionChimpEncoder {
    inner: IntChimpEncoder,
}

impl SinglePrecisionChimpEncoder {
    pub fn new() -> Self {
        Self {
            inner: IntChimpEncoder::new(),
        }
    }
}

impl Encoder for SinglePrecisionChimpEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn encode_f32(&mut self, value: f32, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            CHIMP_ENDING_FLOAT_BITS
        } else {
            value.to_bits() as i32
        };
        self.inner.encode_raw_i32(bits, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner
            .finish_with_sentinel(CHIMP_ENDING_FLOAT_BITS, out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }
}

/// Chimp encoder for `DOUBLE` (`org.apache.tsfile.encoding.encoder.DoublePrecisionChimpEncoder`).
#[derive(Debug, Clone, Default)]
pub struct DoublePrecisionChimpEncoder {
    inner: LongChimpEncoder,
}

impl DoublePrecisionChimpEncoder {
    pub fn new() -> Self {
        Self {
            inner: LongChimpEncoder::new(),
        }
    }
}

impl Encoder for DoublePrecisionChimpEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn encode_f64(&mut self, value: f64, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            CHIMP_ENDING_DOUBLE_BITS
        } else {
            value.to_bits() as i64
        };
        self.inner.encode_raw_i64(bits, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner
            .finish_with_sentinel(CHIMP_ENDING_DOUBLE_BITS, out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }
}

/// Chimp-64 ring-buffer decoder for `INT32` and `DATE`
/// (`org.apache.tsfile.encoding.decoder.IntChimpDecoder`).
#[derive(Debug, Clone)]
pub struct IntChimpDecoder {
    first_value_was_read: bool,
    stored_leading_zeros: u32,
    stored_trailing_zeros: u32,
    has_next: bool,
    stored_value: i32,
    stored_values: [i32; INT_PREVIOUS_VALUES],
    current: usize,
    ending_sentinel: i32,
    reader: GorillaBitReaderV2,
}

impl Default for IntChimpDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntChimpDecoder {
    pub const fn new() -> Self {
        Self::with_sentinel(i32::MIN)
    }

    const fn with_sentinel(ending_sentinel: i32) -> Self {
        Self {
            first_value_was_read: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_trailing_zeros: 0,
            has_next: true,
            stored_value: 0,
            stored_values: [0; INT_PREVIOUS_VALUES],
            current: 0,
            ending_sentinel,
            reader: GorillaBitReaderV2::new(),
        }
    }

    fn read_next_n_bits(&mut self, n: usize, buf: &mut &[u8]) -> Result<u8> {
        let mut value = 0u8;
        for _ in 0..n {
            value <<= 1;
            if self.reader.read_bit(buf)? {
                value |= 0x01;
            }
        }
        Ok(value)
    }

    fn read_next(&mut self, buf: &mut &[u8]) -> Result<i32> {
        let control = self.read_next_n_bits(2, buf)?;
        match control {
            3 => {
                let rep = self.reader.read_long(3, buf)? as usize;
                self.stored_leading_zeros = LEADING_REPRESENTATION_DEC[rep & 7];
                let val = self.reader.read_long(
                    TSFileConfig::VALUE_BITS_LENGTH_32BIT - self.stored_leading_zeros,
                    buf,
                )? as i32;
                self.stored_value ^= val;
            }
            2 => {
                let val = self.reader.read_long(
                    TSFileConfig::VALUE_BITS_LENGTH_32BIT.saturating_sub(self.stored_leading_zeros),
                    buf,
                )? as i32;
                self.stored_value ^= val;
            }
            1 => {
                let mut fill = INT_DEC_CASE_ONE_METADATA_LEN;
                let temp = self.reader.read_long(fill, buf)? as u32;
                fill -= INT_PREVIOUS_VALUES_LOG2;
                let idx = ((temp >> fill) & ((1u32 << INT_PREVIOUS_VALUES_LOG2) - 1)) as usize;
                fill -= 3;
                let rep = ((temp >> fill) & 0x7) as usize;
                self.stored_leading_zeros = LEADING_REPRESENTATION_DEC[rep];
                fill -= 5;
                let mut sig_bits = (temp >> fill) & 0x1F;
                self.stored_value = self.stored_values[idx];
                if sig_bits == 0 {
                    sig_bits = TSFileConfig::VALUE_BITS_LENGTH_32BIT;
                }
                self.stored_trailing_zeros = TSFileConfig::VALUE_BITS_LENGTH_32BIT
                    .saturating_sub(sig_bits + self.stored_leading_zeros);
                let read_len = TSFileConfig::VALUE_BITS_LENGTH_32BIT
                    .saturating_sub(self.stored_leading_zeros + self.stored_trailing_zeros);
                let val = (self.reader.read_long(read_len, buf)? as u32)
                    .wrapping_shl(self.stored_trailing_zeros) as i32;
                self.stored_value ^= val;
            }
            _ => {
                let prev_idx = self.reader.read_long(INT_PREVIOUS_VALUES_LOG2, buf)? as usize;
                self.stored_value = self.stored_values[prev_idx];
            }
        }
        self.current = (self.current + 1) % INT_PREVIOUS_VALUES;
        self.stored_values[self.current] = self.stored_value;
        Ok(self.stored_value)
    }

    pub(crate) fn read_raw_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        let mut return_value = self.stored_value;
        if !self.first_value_was_read {
            self.reader.flip_byte(buf)?;
            self.stored_value =
                self.reader
                    .read_long(TSFileConfig::VALUE_BITS_LENGTH_32BIT, buf)? as i32;
            self.stored_values[self.current] = self.stored_value;
            self.first_value_was_read = true;
            return_value = self.stored_value;
        }
        self.read_next(buf)?;
        if self.stored_values[self.current] == self.ending_sentinel {
            self.has_next = false;
        }
        Ok(return_value)
    }
}

impl Decoder for IntChimpDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        if !self.first_value_was_read && buf.is_empty() {
            return Ok(false);
        }
        Ok(self.has_next)
    }

    #[inline]
    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        self.read_raw_i32(buf)
    }

    fn reset(&mut self) {
        self.first_value_was_read = false;
        self.stored_leading_zeros = i32::MAX as u32;
        self.stored_trailing_zeros = 0;
        self.has_next = true;
        self.stored_value = 0;
        self.stored_values = [0; INT_PREVIOUS_VALUES];
        self.current = 0;
        self.reader.reset();
    }
}

/// Chimp-128 ring-buffer decoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.decoder.LongChimpDecoder`).
#[derive(Debug, Clone)]
pub struct LongChimpDecoder {
    first_value_was_read: bool,
    stored_leading_zeros: u32,
    stored_trailing_zeros: u32,
    has_next: bool,
    stored_value: i64,
    stored_values: [i64; LONG_PREVIOUS_VALUES],
    current: usize,
    ending_sentinel: i64,
    reader: GorillaBitReaderV2,
}

impl Default for LongChimpDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongChimpDecoder {
    pub const fn new() -> Self {
        Self::with_sentinel(i64::MIN)
    }

    const fn with_sentinel(ending_sentinel: i64) -> Self {
        Self {
            first_value_was_read: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_trailing_zeros: 0,
            has_next: true,
            stored_value: 0,
            stored_values: [0; LONG_PREVIOUS_VALUES],
            current: 0,
            ending_sentinel,
            reader: GorillaBitReaderV2::new(),
        }
    }

    fn read_next_n_bits(&mut self, n: usize, buf: &mut &[u8]) -> Result<u8> {
        let mut value = 0u8;
        for _ in 0..n {
            value <<= 1;
            if self.reader.read_bit(buf)? {
                value |= 0x01;
            }
        }
        Ok(value)
    }

    fn read_next(&mut self, buf: &mut &[u8]) -> Result<i64> {
        let control = self.read_next_n_bits(2, buf)?;
        match control {
            3 => {
                let rep = self.reader.read_long(3, buf)? as usize;
                self.stored_leading_zeros = LEADING_REPRESENTATION_DEC[rep & 7];
                let val = self.reader.read_long(
                    TSFileConfig::VALUE_BITS_LENGTH_64BIT - self.stored_leading_zeros,
                    buf,
                )? as i64;
                self.stored_value ^= val;
            }
            2 => {
                let val = self.reader.read_long(
                    TSFileConfig::VALUE_BITS_LENGTH_64BIT.saturating_sub(self.stored_leading_zeros),
                    buf,
                )? as i64;
                self.stored_value ^= val;
            }
            1 => {
                let mut fill = LONG_DEC_CASE_ONE_METADATA_LEN;
                let temp = self.reader.read_long(fill, buf)? as u32;
                fill -= LONG_PREVIOUS_VALUES_LOG2;
                let idx = ((temp >> fill) & ((1u32 << LONG_PREVIOUS_VALUES_LOG2) - 1)) as usize;
                fill -= 3;
                let rep = ((temp >> fill) & 0x7) as usize;
                self.stored_leading_zeros = LEADING_REPRESENTATION_DEC[rep];
                fill -= 6;
                let mut sig_bits = (temp >> fill) & 0x3F;
                self.stored_value = self.stored_values[idx];
                if sig_bits == 0 {
                    sig_bits = TSFileConfig::VALUE_BITS_LENGTH_64BIT;
                }
                self.stored_trailing_zeros = TSFileConfig::VALUE_BITS_LENGTH_64BIT
                    .saturating_sub(sig_bits + self.stored_leading_zeros);
                let read_len = TSFileConfig::VALUE_BITS_LENGTH_64BIT
                    .saturating_sub(self.stored_leading_zeros + self.stored_trailing_zeros);
                let val = self
                    .reader
                    .read_long(read_len, buf)?
                    .wrapping_shl(self.stored_trailing_zeros) as i64;
                self.stored_value ^= val;
            }
            _ => {
                let prev_idx = self.reader.read_long(LONG_PREVIOUS_VALUES_LOG2, buf)? as usize;
                self.stored_value = self.stored_values[prev_idx];
            }
        }
        self.current = (self.current + 1) % LONG_PREVIOUS_VALUES;
        self.stored_values[self.current] = self.stored_value;
        Ok(self.stored_value)
    }

    pub(crate) fn read_raw_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        let mut return_value = self.stored_value;
        if !self.first_value_was_read {
            self.reader.flip_byte(buf)?;
            self.stored_value =
                self.reader
                    .read_long(TSFileConfig::VALUE_BITS_LENGTH_64BIT, buf)? as i64;
            self.stored_values[self.current] = self.stored_value;
            self.first_value_was_read = true;
            return_value = self.stored_value;
        }
        self.read_next(buf)?;
        if self.stored_values[self.current] == self.ending_sentinel {
            self.has_next = false;
        }
        Ok(return_value)
    }
}

impl Decoder for LongChimpDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        if !self.first_value_was_read && buf.is_empty() {
            return Ok(false);
        }
        Ok(self.has_next)
    }

    #[inline]
    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        self.read_raw_i64(buf)
    }

    fn reset(&mut self) {
        self.first_value_was_read = false;
        self.stored_leading_zeros = i32::MAX as u32;
        self.stored_trailing_zeros = 0;
        self.has_next = true;
        self.stored_value = 0;
        self.stored_values = [0; LONG_PREVIOUS_VALUES];
        self.current = 0;
        self.reader.reset();
    }
}

/// Chimp decoder for `FLOAT` (`org.apache.tsfile.encoding.decoder.SinglePrecisionChimpDecoder`).
#[derive(Debug, Clone)]
pub struct SinglePrecisionChimpDecoder {
    inner: IntChimpDecoder,
}

impl Default for SinglePrecisionChimpDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl SinglePrecisionChimpDecoder {
    pub const fn new() -> Self {
        Self {
            inner: IntChimpDecoder::with_sentinel(CHIMP_ENDING_FLOAT_BITS),
        }
    }
}

impl Decoder for SinglePrecisionChimpDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        self.inner.has_next(buf)
    }

    #[inline]
    fn read_f32(&mut self, buf: &mut &[u8]) -> Result<f32> {
        Ok(f32::from_bits(self.inner.read_raw_i32(buf)? as u32))
    }

    #[inline]
    fn reset(&mut self) {
        self.inner.reset();
    }
}

/// Chimp decoder for `DOUBLE` (`org.apache.tsfile.encoding.decoder.DoublePrecisionChimpDecoder`).
#[derive(Debug, Clone)]
pub struct DoublePrecisionChimpDecoder {
    inner: LongChimpDecoder,
}

impl Default for DoublePrecisionChimpDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl DoublePrecisionChimpDecoder {
    pub const fn new() -> Self {
        Self {
            inner: LongChimpDecoder::with_sentinel(CHIMP_ENDING_DOUBLE_BITS),
        }
    }
}

impl Decoder for DoublePrecisionChimpDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Chimp
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        self.inner.has_next(buf)
    }

    #[inline]
    fn read_f64(&mut self, buf: &mut &[u8]) -> Result<f64> {
        Ok(f64::from_bits(self.inner.read_raw_i64(buf)? as u64))
    }

    #[inline]
    fn reset(&mut self) {
        self.inner.reset();
    }
}
