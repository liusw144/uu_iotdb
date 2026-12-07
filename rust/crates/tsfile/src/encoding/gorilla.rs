// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/GorillaEncoderV2.java#GorillaEncoderV2
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/IntGorillaEncoder.java#IntGorillaEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/LongGorillaEncoder.java#LongGorillaEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/SinglePrecisionEncoderV2.java#SinglePrecisionEncoderV2
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DoublePrecisionEncoderV2.java#DoublePrecisionEncoderV2
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/GorillaDecoderV2.java#GorillaDecoderV2
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/IntGorillaDecoder.java#IntGorillaDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/LongGorillaDecoder.java#LongGorillaDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/SinglePrecisionDecoderV2.java#SinglePrecisionDecoderV2
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DoublePrecisionDecoderV2.java#DoublePrecisionDecoderV2
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/GorillaEncoderV1.java#GorillaEncoderV1
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/SinglePrecisionEncoderV1.java#SinglePrecisionEncoderV1
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DoublePrecisionEncoderV1.java#DoublePrecisionEncoderV1
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/GorillaDecoderV1.java#GorillaDecoderV1
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/SinglePrecisionDecoderV1.java#SinglePrecisionDecoderV1
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DoublePrecisionDecoderV1.java#DoublePrecisionDecoderV1

use crate::config::TSFileConfig;
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::io::read_u8_slice;

const ENDING_FLOAT_BITS_V2: i32 = 0x7fc0_0000u32 as i32;
const ENDING_DOUBLE_BITS_V2: i64 = 0x7ff8_0000_0000_0000u64 as i64;

#[derive(Debug, Clone)]
pub(crate) struct GorillaBitWriterV2 {
    buffer: u8,
    bits_left: u32,
}

impl Default for GorillaBitWriterV2 {
    fn default() -> Self {
        Self::new()
    }
}

impl GorillaBitWriterV2 {
    pub(crate) const fn new() -> Self {
        Self {
            buffer: 0,
            bits_left: 8,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.buffer = 0;
        self.bits_left = 8;
    }

    #[inline]
    pub(crate) fn flip_byte(&mut self, out: &mut Vec<u8>) {
        if self.bits_left == 0 {
            out.push(self.buffer);
            self.buffer = 0;
            self.bits_left = 8;
        }
    }

    #[inline]
    pub(crate) fn skip_bit(&mut self, out: &mut Vec<u8>) {
        self.bits_left -= 1;
        self.flip_byte(out);
    }

    #[inline]
    pub(crate) fn write_bit(&mut self, out: &mut Vec<u8>) {
        self.buffer |= 1u8 << (self.bits_left - 1);
        self.bits_left -= 1;
        self.flip_byte(out);
    }

    pub(crate) fn write_bits(&mut self, value: u64, mut bits: u32, out: &mut Vec<u8>) {
        while bits > 0 {
            if bits >= self.bits_left {
                let shift = bits - self.bits_left;
                let mask = (1u64 << self.bits_left) - 1;
                self.buffer |= ((value >> shift) & mask) as u8;
                bits -= self.bits_left;
                self.bits_left = 0;
            } else {
                let shift = self.bits_left - bits;
                let mask = (1u64 << bits) - 1;
                self.buffer |= ((value & mask) << shift) as u8;
                self.bits_left -= bits;
                bits = 0;
            }
            self.flip_byte(out);
        }
    }

    #[inline]
    pub(crate) fn flush_ending_byte(&mut self, out: &mut Vec<u8>) {
        // Force-flush current byte even when empty (necessary for GorillaDecoderV2 eager flipByte)
        self.bits_left = 0;
        self.flip_byte(out);
    }
}

#[derive(Debug, Clone)]
pub(crate) struct GorillaBitReaderV2 {
    buffer: u8,
    bits_left: u32,
}

impl Default for GorillaBitReaderV2 {
    fn default() -> Self {
        Self::new()
    }
}

impl GorillaBitReaderV2 {
    pub(crate) const fn new() -> Self {
        Self {
            buffer: 0,
            bits_left: 0,
        }
    }

    pub(crate) fn reset(&mut self) {
        self.buffer = 0;
        self.bits_left = 0;
    }

    #[inline]
    pub(crate) fn flip_byte(&mut self, buf: &mut &[u8]) -> Result<()> {
        if self.bits_left == 0 {
            self.buffer = read_u8_slice(buf)?;
            self.bits_left = 8;
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn read_bit(&mut self, buf: &mut &[u8]) -> Result<bool> {
        let bit = ((self.buffer >> (self.bits_left - 1)) & 1) == 1;
        self.bits_left -= 1;
        self.flip_byte(buf)?;
        Ok(bit)
    }

    pub(crate) fn read_long(&mut self, mut bits: u32, buf: &mut &[u8]) -> Result<u64> {
        let mut value: u64 = 0;
        while bits > 0 {
            if bits > self.bits_left || bits == 8 {
                let mask = (1u32 << self.bits_left) - 1;
                let d = (self.buffer as u32) & mask;
                value = (value << self.bits_left) + (d as u64);
                bits -= self.bits_left;
                self.bits_left = 0;
            } else {
                let shift = self.bits_left - bits;
                // Note: Java `buffer >>> shift` sign-extends `byte` to `int` before `>>>`,
                // then masks `& ((1 << bits) - 1)`; since `bits < bitsLeft <= 8`, `bits <= 7`,
                // so the mask keeps only `bits` bits from `self.buffer >> shift`.
                let mask = (1u32 << bits) - 1;
                let d = ((self.buffer as u32) >> shift) & mask;
                value = (value << bits) + (d as u64);
                self.bits_left -= bits;
                bits = 0;
            }
            self.flip_byte(buf)?;
        }
        Ok(value)
    }

    fn read_next_clear_bit(&mut self, max_bits: usize, buf: &mut &[u8]) -> Result<u8> {
        let mut value = 0u8;
        for _ in 0..max_bits {
            value <<= 1;
            if self.read_bit(buf)? {
                value |= 0x01;
            } else {
                break;
            }
        }
        Ok(value)
    }
}

/// Gorilla V2 encoder for 32-bit integers (`INT32`, `DATE`)
/// (`org.apache.tsfile.encoding.encoder.IntGorillaEncoder`).
#[derive(Debug, Clone, Default)]
pub struct IntGorillaEncoder {
    first_value_was_written: bool,
    stored_leading_zeros: u32,
    stored_trailing_zeros: u32,
    stored_value: i32,
    writer: GorillaBitWriterV2,
}

impl IntGorillaEncoder {
    pub const fn new() -> Self {
        Self {
            first_value_was_written: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_trailing_zeros: 0,
            stored_value: 0,
            writer: GorillaBitWriterV2::new(),
        }
    }

    fn reset(&mut self) {
        self.first_value_was_written = false;
        self.stored_leading_zeros = i32::MAX as u32;
        self.stored_trailing_zeros = 0;
        self.stored_value = 0;
        self.writer.reset();
    }

    pub(crate) fn encode_raw_i32(&mut self, value: i32, out: &mut Vec<u8>) {
        if !self.first_value_was_written {
            self.stored_value = value;
            self.writer.write_bits(
                value as u32 as u64,
                TSFileConfig::VALUE_BITS_LENGTH_32BIT,
                out,
            );
            self.first_value_was_written = true;
            return;
        }
        let xor = (self.stored_value ^ value) as u32;
        self.stored_value = value;
        if xor == 0 {
            self.writer.skip_bit(out);
        } else {
            self.writer.write_bit(out);
            let leading_zeros = xor.leading_zeros();
            let trailing_zeros = xor.trailing_zeros();
            if leading_zeros >= self.stored_leading_zeros
                && trailing_zeros >= self.stored_trailing_zeros
            {
                self.writer.skip_bit(out);
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_32BIT
                    - self.stored_leading_zeros
                    - self.stored_trailing_zeros;
                self.writer
                    .write_bits((xor >> self.stored_trailing_zeros) as u64, sig_bits, out);
            } else {
                self.writer.write_bit(out);
                let sig_bits =
                    TSFileConfig::VALUE_BITS_LENGTH_32BIT - leading_zeros - trailing_zeros;
                self.writer.write_bits(
                    leading_zeros as u64,
                    TSFileConfig::LEADING_ZERO_BITS_LENGTH_32BIT,
                    out,
                );
                self.writer.write_bits(
                    (sig_bits - 1) as u64,
                    TSFileConfig::MEANINGFUL_XOR_BITS_LENGTH_32BIT,
                    out,
                );
                self.writer
                    .write_bits((xor >> trailing_zeros) as u64, sig_bits, out);
                self.stored_leading_zeros = leading_zeros;
                self.stored_trailing_zeros = trailing_zeros;
            }
        }
    }

    pub(crate) fn finish_with_sentinel(&mut self, sentinel: i32, out: &mut Vec<u8>) {
        self.encode_raw_i32(sentinel, out);
        self.writer.flush_ending_byte(out);
        self.reset();
    }
}

impl Encoder for IntGorillaEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
    }

    #[inline]
    fn encode_i32(&mut self, value: i32, out: &mut Vec<u8>) -> Result<()> {
        self.encode_raw_i32(value, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.finish_with_sentinel(TSFileConfig::GORILLA_ENCODING_ENDING_INTEGER, out);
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

/// Gorilla V2 encoder for 64-bit integers (`INT64`, `TIMESTAMP`)
/// (`org.apache.tsfile.encoding.encoder.LongGorillaEncoder`).
#[derive(Debug, Clone, Default)]
pub struct LongGorillaEncoder {
    first_value_was_written: bool,
    stored_leading_zeros: u32,
    stored_trailing_zeros: u32,
    stored_value: i64,
    writer: GorillaBitWriterV2,
}

impl LongGorillaEncoder {
    pub const fn new() -> Self {
        Self {
            first_value_was_written: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_trailing_zeros: 0,
            stored_value: 0,
            writer: GorillaBitWriterV2::new(),
        }
    }

    fn reset(&mut self) {
        self.first_value_was_written = false;
        self.stored_leading_zeros = i32::MAX as u32;
        self.stored_trailing_zeros = 0;
        self.stored_value = 0;
        self.writer.reset();
    }

    pub(crate) fn encode_raw_i64(&mut self, value: i64, out: &mut Vec<u8>) {
        if !self.first_value_was_written {
            self.stored_value = value;
            self.writer
                .write_bits(value as u64, TSFileConfig::VALUE_BITS_LENGTH_64BIT, out);
            self.first_value_was_written = true;
            return;
        }
        let xor = (self.stored_value ^ value) as u64;
        self.stored_value = value;
        if xor == 0 {
            self.writer.skip_bit(out);
        } else {
            self.writer.write_bit(out);
            let leading_zeros = xor.leading_zeros();
            let trailing_zeros = xor.trailing_zeros();
            if leading_zeros >= self.stored_leading_zeros
                && trailing_zeros >= self.stored_trailing_zeros
            {
                self.writer.skip_bit(out);
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_64BIT
                    - self.stored_leading_zeros
                    - self.stored_trailing_zeros;
                self.writer
                    .write_bits(xor >> self.stored_trailing_zeros, sig_bits, out);
            } else {
                self.writer.write_bit(out);
                let sig_bits =
                    TSFileConfig::VALUE_BITS_LENGTH_64BIT - leading_zeros - trailing_zeros;
                self.writer.write_bits(
                    leading_zeros as u64,
                    TSFileConfig::LEADING_ZERO_BITS_LENGTH_64BIT,
                    out,
                );
                self.writer.write_bits(
                    (sig_bits - 1) as u64,
                    TSFileConfig::MEANINGFUL_XOR_BITS_LENGTH_64BIT,
                    out,
                );
                self.writer.write_bits(xor >> trailing_zeros, sig_bits, out);
                self.stored_leading_zeros = leading_zeros;
                self.stored_trailing_zeros = trailing_zeros;
            }
        }
    }

    pub(crate) fn finish_with_sentinel(&mut self, sentinel: i64, out: &mut Vec<u8>) {
        self.encode_raw_i64(sentinel, out);
        self.writer.flush_ending_byte(out);
        self.reset();
    }
}

impl Encoder for LongGorillaEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
    }

    #[inline]
    fn encode_i64(&mut self, value: i64, out: &mut Vec<u8>) -> Result<()> {
        self.encode_raw_i64(value, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.finish_with_sentinel(TSFileConfig::GORILLA_ENCODING_ENDING_LONG, out);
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

/// Gorilla V2 encoder for `FLOAT` (`org.apache.tsfile.encoding.encoder.SinglePrecisionEncoderV2`).
#[derive(Debug, Clone, Default)]
pub struct SinglePrecisionEncoderV2 {
    inner: IntGorillaEncoder,
}

impl SinglePrecisionEncoderV2 {
    pub const fn new() -> Self {
        Self {
            inner: IntGorillaEncoder::new(),
        }
    }
}

impl Encoder for SinglePrecisionEncoderV2 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
    }

    #[inline]
    fn encode_f32(&mut self, value: f32, out: &mut Vec<u8>) -> Result<()> {
        // Matches Java `Float.floatToRawIntBits(value)` (canonicalizing NaN to 0x7fc00000 if needed so NaN matches Java)
        let bits = if value.is_nan() {
            ENDING_FLOAT_BITS_V2
        } else {
            value.to_bits() as i32
        };
        self.inner.encode_raw_i32(bits, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner.finish_with_sentinel(ENDING_FLOAT_BITS_V2, out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }
}

/// Gorilla V2 encoder for `DOUBLE` (`org.apache.tsfile.encoding.encoder.DoublePrecisionEncoderV2`).
#[derive(Debug, Clone, Default)]
pub struct DoublePrecisionEncoderV2 {
    inner: LongGorillaEncoder,
}

impl DoublePrecisionEncoderV2 {
    pub const fn new() -> Self {
        Self {
            inner: LongGorillaEncoder::new(),
        }
    }
}

impl Encoder for DoublePrecisionEncoderV2 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
    }

    #[inline]
    fn encode_f64(&mut self, value: f64, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            ENDING_DOUBLE_BITS_V2
        } else {
            value.to_bits() as i64
        };
        self.inner.encode_raw_i64(bits, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner.finish_with_sentinel(ENDING_DOUBLE_BITS_V2, out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }
}

/// Gorilla V2 decoder for 32-bit integers (`INT32`, `DATE`)
/// (`org.apache.tsfile.encoding.decoder.IntGorillaDecoder`).
#[derive(Debug, Clone)]
pub struct IntGorillaDecoder {
    first_value_was_read: bool,
    stored_leading_zeros: u32,
    stored_trailing_zeros: u32,
    has_next: bool,
    stored_value: i32,
    ending_sentinel: i32,
    reader: GorillaBitReaderV2,
}

impl Default for IntGorillaDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntGorillaDecoder {
    pub const fn new() -> Self {
        Self::with_sentinel(TSFileConfig::GORILLA_ENCODING_ENDING_INTEGER)
    }

    const fn with_sentinel(ending_sentinel: i32) -> Self {
        Self {
            first_value_was_read: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_trailing_zeros: 0,
            has_next: true,
            stored_value: 0,
            ending_sentinel,
            reader: GorillaBitReaderV2::new(),
        }
    }

    fn read_next_xor(&mut self, buf: &mut &[u8]) -> Result<i32> {
        let control_bits = self.reader.read_next_clear_bit(2, buf)?;
        match control_bits {
            3 => {
                self.stored_leading_zeros = self
                    .reader
                    .read_long(TSFileConfig::LEADING_ZERO_BITS_LENGTH_32BIT, buf)?
                    as u32;
                let sig_bits = self
                    .reader
                    .read_long(TSFileConfig::MEANINGFUL_XOR_BITS_LENGTH_32BIT, buf)?
                    as u32
                    + 1;
                if self.stored_leading_zeros + sig_bits > TSFileConfig::VALUE_BITS_LENGTH_32BIT {
                    return Err(TsFileError::Corrupted(format!(
                        "invalid IntGorilla bit window: leading={}, sig={sig_bits}",
                        self.stored_leading_zeros
                    )));
                }
                self.stored_trailing_zeros =
                    TSFileConfig::VALUE_BITS_LENGTH_32BIT - sig_bits - self.stored_leading_zeros;
                let xor = self.reader.read_long(sig_bits, buf)? as u32;
                self.stored_value ^= (xor << self.stored_trailing_zeros) as i32;
            }
            2 => {
                if self.stored_leading_zeros + self.stored_trailing_zeros
                    > TSFileConfig::VALUE_BITS_LENGTH_32BIT
                {
                    return Err(TsFileError::Corrupted(
                        "IntGorilla control '10' before '11' initialized window".to_string(),
                    ));
                }
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_32BIT
                    - self.stored_leading_zeros
                    - self.stored_trailing_zeros;
                let xor = self.reader.read_long(sig_bits, buf)? as u32;
                self.stored_value ^= (xor << self.stored_trailing_zeros) as i32;
            }
            _ => {}
        }
        Ok(self.stored_value)
    }

    pub(crate) fn read_raw_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        let mut return_value = self.stored_value;
        if !self.first_value_was_read {
            self.reader.flip_byte(buf)?;
            self.stored_value =
                self.reader
                    .read_long(TSFileConfig::VALUE_BITS_LENGTH_32BIT, buf)? as i32;
            self.first_value_was_read = true;
            return_value = self.stored_value;
        }
        self.read_next_xor(buf)?;
        if self.stored_value == self.ending_sentinel {
            self.has_next = false;
        }
        Ok(return_value)
    }
}

impl Decoder for IntGorillaDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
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
        self.reader.reset();
    }
}

/// Gorilla V2 decoder for 64-bit integers (`INT64`, `TIMESTAMP`)
/// (`org.apache.tsfile.encoding.decoder.LongGorillaDecoder`).
#[derive(Debug, Clone)]
pub struct LongGorillaDecoder {
    first_value_was_read: bool,
    stored_leading_zeros: u32,
    stored_trailing_zeros: u32,
    has_next: bool,
    stored_value: i64,
    ending_sentinel: i64,
    reader: GorillaBitReaderV2,
}

impl Default for LongGorillaDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongGorillaDecoder {
    pub const fn new() -> Self {
        Self::with_sentinel(TSFileConfig::GORILLA_ENCODING_ENDING_LONG)
    }

    const fn with_sentinel(ending_sentinel: i64) -> Self {
        Self {
            first_value_was_read: false,
            stored_leading_zeros: i32::MAX as u32,
            stored_trailing_zeros: 0,
            has_next: true,
            stored_value: 0,
            ending_sentinel,
            reader: GorillaBitReaderV2::new(),
        }
    }

    fn read_next_xor(&mut self, buf: &mut &[u8]) -> Result<i64> {
        let control_bits = self.reader.read_next_clear_bit(2, buf)?;
        match control_bits {
            3 => {
                self.stored_leading_zeros = self
                    .reader
                    .read_long(TSFileConfig::LEADING_ZERO_BITS_LENGTH_64BIT, buf)?
                    as u32;
                let sig_bits = self
                    .reader
                    .read_long(TSFileConfig::MEANINGFUL_XOR_BITS_LENGTH_64BIT, buf)?
                    as u32
                    + 1;
                if self.stored_leading_zeros + sig_bits > TSFileConfig::VALUE_BITS_LENGTH_64BIT {
                    return Err(TsFileError::Corrupted(format!(
                        "invalid LongGorilla bit window: leading={}, sig={sig_bits}",
                        self.stored_leading_zeros
                    )));
                }
                self.stored_trailing_zeros =
                    TSFileConfig::VALUE_BITS_LENGTH_64BIT - sig_bits - self.stored_leading_zeros;
                let xor = self.reader.read_long(sig_bits, buf)?;
                self.stored_value ^= (xor << self.stored_trailing_zeros) as i64;
            }
            2 => {
                if self.stored_leading_zeros + self.stored_trailing_zeros
                    > TSFileConfig::VALUE_BITS_LENGTH_64BIT
                {
                    return Err(TsFileError::Corrupted(
                        "LongGorilla control '10' before '11' initialized window".to_string(),
                    ));
                }
                let sig_bits = TSFileConfig::VALUE_BITS_LENGTH_64BIT
                    - self.stored_leading_zeros
                    - self.stored_trailing_zeros;
                let xor = self.reader.read_long(sig_bits, buf)?;
                self.stored_value ^= (xor << self.stored_trailing_zeros) as i64;
            }
            _ => {}
        }
        Ok(self.stored_value)
    }

    pub(crate) fn read_raw_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        let mut return_value = self.stored_value;
        if !self.first_value_was_read {
            self.reader.flip_byte(buf)?;
            self.stored_value =
                self.reader
                    .read_long(TSFileConfig::VALUE_BITS_LENGTH_64BIT, buf)? as i64;
            self.first_value_was_read = true;
            return_value = self.stored_value;
        }
        self.read_next_xor(buf)?;
        if self.stored_value == self.ending_sentinel {
            self.has_next = false;
        }
        Ok(return_value)
    }
}

impl Decoder for LongGorillaDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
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
        self.reader.reset();
    }
}

/// Gorilla V2 decoder for `FLOAT` (`org.apache.tsfile.encoding.decoder.SinglePrecisionDecoderV2`).
#[derive(Debug, Clone)]
pub struct SinglePrecisionDecoderV2 {
    inner: IntGorillaDecoder,
}

impl Default for SinglePrecisionDecoderV2 {
    fn default() -> Self {
        Self::new()
    }
}

impl SinglePrecisionDecoderV2 {
    pub const fn new() -> Self {
        Self {
            inner: IntGorillaDecoder::with_sentinel(ENDING_FLOAT_BITS_V2),
        }
    }
}

impl Decoder for SinglePrecisionDecoderV2 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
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

/// Gorilla V2 decoder for `DOUBLE` (`org.apache.tsfile.encoding.decoder.DoublePrecisionDecoderV2`).
#[derive(Debug, Clone)]
pub struct DoublePrecisionDecoderV2 {
    inner: LongGorillaDecoder,
}

impl Default for DoublePrecisionDecoderV2 {
    fn default() -> Self {
        Self::new()
    }
}

impl DoublePrecisionDecoderV2 {
    pub const fn new() -> Self {
        Self {
            inner: LongGorillaDecoder::with_sentinel(ENDING_DOUBLE_BITS_V2),
        }
    }
}

impl Decoder for DoublePrecisionDecoderV2 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Gorilla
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

// ============================================================================
// Legacy Gorilla V1 (TSEncoding::GorillaV1 — FLOAT & DOUBLE)
// ============================================================================

#[derive(Debug, Clone, Default)]
struct GorillaBitWriterV1 {
    buffer: u8,
    number_left_in_buffer: u32,
}

impl GorillaBitWriterV1 {
    const fn new() -> Self {
        Self {
            buffer: 0,
            number_left_in_buffer: 0,
        }
    }

    #[inline]
    fn write_bit(&mut self, b: bool, out: &mut Vec<u8>) {
        self.buffer <<= 1;
        if b {
            self.buffer |= 1;
        }
        self.number_left_in_buffer += 1;
        if self.number_left_in_buffer == 8 {
            self.clear_buffer(out);
        }
    }

    #[inline]
    fn clear_buffer(&mut self, out: &mut Vec<u8>) {
        if self.number_left_in_buffer == 0 {
            return;
        }
        self.buffer <<= 8 - self.number_left_in_buffer;
        out.push(self.buffer);
        self.number_left_in_buffer = 0;
        self.buffer = 0;
    }

    fn reset(&mut self) {
        self.buffer = 0;
        self.number_left_in_buffer = 0;
    }
}

/// Legacy Gorilla V1 encoder for `FLOAT` (`org.apache.tsfile.encoding.encoder.SinglePrecisionEncoderV1`).
///
/// Replicates TsFile V1's exact layout: little-endian first 4-byte value, `leadingZeroNum` /
/// `tailingZeroNum` tracked on `preValue` (not `xor`), and 6-bit length field (`FLOAT_VALUE_LENGTH`).
#[derive(Debug, Clone, Default)]
pub struct SinglePrecisionEncoderV1 {
    flag: bool,
    leading_zero_num: u32,
    tailing_zero_num: u32,
    pre_value: u32,
    writer: GorillaBitWriterV1,
}

impl SinglePrecisionEncoderV1 {
    pub const fn new() -> Self {
        Self {
            flag: false,
            leading_zero_num: 0,
            tailing_zero_num: 0,
            pre_value: 0,
            writer: GorillaBitWriterV1::new(),
        }
    }

    fn write_bits_range(&mut self, num: u32, out: &mut Vec<u8>, start: i32, end: i32) {
        let mut i = start;
        while i >= end {
            let bit = (num & (1u32 << (i as u32))) != 0;
            self.writer.write_bit(bit, out);
            i -= 1;
        }
    }

    fn reset(&mut self) {
        self.flag = false;
        self.leading_zero_num = 0;
        self.tailing_zero_num = 0;
        self.pre_value = 0;
        self.writer.reset();
    }
}

impl Encoder for SinglePrecisionEncoderV1 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::GorillaV1
    }

    fn encode_f32(&mut self, value: f32, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            0x7fc0_0000
        } else {
            value.to_bits()
        };
        if !self.flag {
            self.flag = true;
            self.pre_value = bits;
            self.leading_zero_num = self.pre_value.leading_zeros();
            self.tailing_zero_num = self.pre_value.trailing_zeros();
            out.extend_from_slice(&self.pre_value.to_le_bytes());
        } else {
            let next_value = bits;
            let tmp = next_value ^ self.pre_value;
            if tmp == 0 {
                self.writer.write_bit(false, out);
            } else {
                let leading_tmp = tmp.leading_zeros();
                let tailing_tmp = tmp.trailing_zeros();
                if leading_tmp >= self.leading_zero_num && tailing_tmp >= self.tailing_zero_num {
                    self.writer.write_bit(true, out);
                    self.writer.write_bit(false, out);
                    self.write_bits_range(
                        tmp,
                        out,
                        (TSFileConfig::VALUE_BITS_LENGTH_32BIT as i32)
                            - 1
                            - (self.leading_zero_num as i32),
                        self.tailing_zero_num as i32,
                    );
                } else {
                    self.writer.write_bit(true, out);
                    self.writer.write_bit(true, out);
                    self.write_bits_range(
                        leading_tmp,
                        out,
                        (TSFileConfig::LEADING_ZERO_BITS_LENGTH_32BIT as i32) - 1,
                        0,
                    );
                    self.write_bits_range(
                        TSFileConfig::VALUE_BITS_LENGTH_32BIT - leading_tmp - tailing_tmp,
                        out,
                        (TSFileConfig::FLOAT_VALUE_LENGTH as i32) - 1,
                        0,
                    );
                    self.write_bits_range(
                        tmp,
                        out,
                        (TSFileConfig::VALUE_BITS_LENGTH_32BIT as i32) - 1 - (leading_tmp as i32),
                        tailing_tmp as i32,
                    );
                }
            }
            self.pre_value = next_value;
            self.leading_zero_num = self.pre_value.leading_zeros();
            self.tailing_zero_num = self.pre_value.trailing_zeros();
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.encode_f32(f32::NAN, out)?;
        self.writer.clear_buffer(out);
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        6
    }

    fn max_byte_size(&self) -> usize {
        12
    }
}

/// Legacy Gorilla V1 encoder for `DOUBLE` (`org.apache.tsfile.encoding.encoder.DoublePrecisionEncoderV1`).
#[derive(Debug, Clone, Default)]
pub struct DoublePrecisionEncoderV1 {
    flag: bool,
    leading_zero_num: u32,
    tailing_zero_num: u32,
    pre_value: u64,
    writer: GorillaBitWriterV1,
}

impl DoublePrecisionEncoderV1 {
    pub const fn new() -> Self {
        Self {
            flag: false,
            leading_zero_num: 0,
            tailing_zero_num: 0,
            pre_value: 0,
            writer: GorillaBitWriterV1::new(),
        }
    }

    fn write_bits_range(&mut self, num: u64, out: &mut Vec<u8>, start: i32, end: i32) {
        let mut i = start;
        while i >= end {
            let bit = (num & (1u64 << (i as u32))) != 0;
            self.writer.write_bit(bit, out);
            i -= 1;
        }
    }

    fn reset(&mut self) {
        self.flag = false;
        self.leading_zero_num = 0;
        self.tailing_zero_num = 0;
        self.pre_value = 0;
        self.writer.reset();
    }
}

impl Encoder for DoublePrecisionEncoderV1 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::GorillaV1
    }

    fn encode_f64(&mut self, value: f64, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            0x7ff8_0000_0000_0000
        } else {
            value.to_bits()
        };
        if !self.flag {
            self.flag = true;
            self.pre_value = bits;
            self.leading_zero_num = self.pre_value.leading_zeros();
            self.tailing_zero_num = self.pre_value.trailing_zeros();
            out.extend_from_slice(&self.pre_value.to_le_bytes());
        } else {
            let next_value = bits;
            let tmp = next_value ^ self.pre_value;
            if tmp == 0 {
                self.writer.write_bit(false, out);
            } else {
                let leading_tmp = tmp.leading_zeros();
                let tailing_tmp = tmp.trailing_zeros();
                if leading_tmp >= self.leading_zero_num && tailing_tmp >= self.tailing_zero_num {
                    self.writer.write_bit(true, out);
                    self.writer.write_bit(false, out);
                    self.write_bits_range(
                        tmp,
                        out,
                        (TSFileConfig::VALUE_BITS_LENGTH_64BIT as i32)
                            - 1
                            - (self.leading_zero_num as i32),
                        self.tailing_zero_num as i32,
                    );
                } else {
                    self.writer.write_bit(true, out);
                    self.writer.write_bit(true, out);
                    self.write_bits_range(
                        leading_tmp as u64,
                        out,
                        (TSFileConfig::LEADING_ZERO_BITS_LENGTH_64BIT as i32) - 1,
                        0,
                    );
                    self.write_bits_range(
                        (TSFileConfig::VALUE_BITS_LENGTH_64BIT - leading_tmp - tailing_tmp) as u64,
                        out,
                        (TSFileConfig::DOUBLE_VALUE_LENGTH as i32) - 1,
                        0,
                    );
                    self.write_bits_range(
                        tmp,
                        out,
                        (TSFileConfig::VALUE_BITS_LENGTH_64BIT as i32) - 1 - (leading_tmp as i32),
                        tailing_tmp as i32,
                    );
                }
            }
            self.pre_value = next_value;
            self.leading_zero_num = self.pre_value.leading_zeros();
            self.tailing_zero_num = self.pre_value.trailing_zeros();
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.encode_f64(f64::NAN, out)?;
        self.writer.clear_buffer(out);
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        10
    }

    fn max_byte_size(&self) -> usize {
        20
    }
}

#[derive(Debug, Clone, Default)]
struct GorillaBitReaderV1 {
    is_end: bool,
    buffer: i32,
    number_left_in_buffer: i32,
}

impl GorillaBitReaderV1 {
    const fn new() -> Self {
        Self {
            is_end: false,
            buffer: 0,
            number_left_in_buffer: 0,
        }
    }

    fn reset(&mut self) {
        self.is_end = false;
        self.buffer = 0;
        self.number_left_in_buffer = 0;
    }

    fn fill_buffer(&mut self, buf: &mut &[u8]) {
        if !buf.is_empty() {
            self.buffer = buf[0] as i32;
            *buf = &buf[1..];
            self.number_left_in_buffer = 8;
        } else {
            self.buffer = -1;
            self.number_left_in_buffer = -1;
        }
    }

    fn read_bit(&mut self, buf: &mut &[u8]) -> Result<bool> {
        if self.number_left_in_buffer == 0 && !self.is_end {
            self.fill_buffer(buf);
        }
        if self.buffer == -1 {
            return Err(TsFileError::UnexpectedEof {
                needed: 1,
                remaining: 0,
            });
        }
        self.number_left_in_buffer -= 1;
        let shift = (self.number_left_in_buffer as u32) & 31;
        Ok(((self.buffer >> shift) & 1) == 1)
    }

    fn read_u32_bits(&mut self, buf: &mut &[u8], len: u32) -> Result<u32> {
        let mut num = 0u32;
        for i in 0..len {
            if self.read_bit(buf)? {
                num |= 1u32 << (len - 1 - i);
            }
        }
        Ok(num)
    }

    fn read_u64_bits(&mut self, buf: &mut &[u8], len: u32) -> Result<u64> {
        let mut num = 0u64;
        for i in 0..len {
            if self.read_bit(buf)? {
                num |= 1u64 << (len - 1 - i);
            }
        }
        Ok(num)
    }
}

/// Legacy Gorilla V1 decoder for `FLOAT` (`org.apache.tsfile.encoding.decoder.SinglePrecisionDecoderV1`).
#[derive(Debug, Clone, Default)]
pub struct SinglePrecisionDecoderV1 {
    flag: bool,
    leading_zero_num: u32,
    tailing_zero_num: u32,
    pre_value: u32,
    reader: GorillaBitReaderV1,
}

impl SinglePrecisionDecoderV1 {
    pub const fn new() -> Self {
        Self {
            flag: false,
            leading_zero_num: 0,
            tailing_zero_num: 0,
            pre_value: 0,
            reader: GorillaBitReaderV1::new(),
        }
    }

    fn get_next_value(&mut self, buf: &mut &[u8]) -> Result<()> {
        let flag1 = self.reader.read_bit(buf)?;
        if !flag1 {
            return Ok(());
        }
        let flag2 = self.reader.read_bit(buf)?;
        if !flag2 {
            let mut tmp = 0u32;
            let count = TSFileConfig::VALUE_BITS_LENGTH_32BIT
                .saturating_sub(self.leading_zero_num + self.tailing_zero_num);
            for i in 0..count {
                if self.reader.read_bit(buf)? {
                    tmp |= 1u32
                        << (TSFileConfig::VALUE_BITS_LENGTH_32BIT - 1 - self.leading_zero_num - i);
                }
            }
            self.pre_value ^= tmp;
        } else {
            let leading_tmp = self
                .reader
                .read_u32_bits(buf, TSFileConfig::LEADING_ZERO_BITS_LENGTH_32BIT)?;
            let len_tmp = self
                .reader
                .read_u32_bits(buf, TSFileConfig::FLOAT_VALUE_LENGTH as u32)?;
            let tmp = self.reader.read_u32_bits(buf, len_tmp)?;
            let shift = (TSFileConfig::VALUE_BITS_LENGTH_32BIT
                .wrapping_sub(leading_tmp)
                .wrapping_sub(len_tmp))
                & 31;
            self.pre_value ^= tmp << shift;
        }
        self.leading_zero_num = self.pre_value.leading_zeros();
        self.tailing_zero_num = self.pre_value.trailing_zeros();
        if f32::from_bits(self.pre_value).is_nan() {
            self.reader.is_end = true;
        }
        Ok(())
    }
}

impl Decoder for SinglePrecisionDecoderV1 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::GorillaV1
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        if !self.flag && buf.is_empty() {
            return Ok(false);
        }
        Ok(!buf.is_empty() || !self.reader.is_end)
    }

    fn read_f32(&mut self, buf: &mut &[u8]) -> Result<f32> {
        if !self.flag {
            if buf.len() < 4 {
                return Err(TsFileError::UnexpectedEof {
                    needed: 4,
                    remaining: buf.len(),
                });
            }
            self.flag = true;
            self.pre_value = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
            *buf = &buf[4..];
            self.leading_zero_num = self.pre_value.leading_zeros();
            self.tailing_zero_num = self.pre_value.trailing_zeros();
            let tmp = f32::from_bits(self.pre_value);
            self.reader.fill_buffer(buf);
            let _ = self.get_next_value(buf);
            Ok(tmp)
        } else {
            let tmp = f32::from_bits(self.pre_value);
            let _ = self.get_next_value(buf);
            Ok(tmp)
        }
    }

    fn reset(&mut self) {
        self.flag = false;
        self.leading_zero_num = 0;
        self.tailing_zero_num = 0;
        self.pre_value = 0;
        self.reader.reset();
    }
}

/// Legacy Gorilla V1 decoder for `DOUBLE` (`org.apache.tsfile.encoding.decoder.DoublePrecisionDecoderV1`).
#[derive(Debug, Clone, Default)]
pub struct DoublePrecisionDecoderV1 {
    flag: bool,
    leading_zero_num: u32,
    tailing_zero_num: u32,
    pre_value: u64,
    reader: GorillaBitReaderV1,
}

impl DoublePrecisionDecoderV1 {
    pub const fn new() -> Self {
        Self {
            flag: false,
            leading_zero_num: 0,
            tailing_zero_num: 0,
            pre_value: 0,
            reader: GorillaBitReaderV1::new(),
        }
    }

    fn get_next_value(&mut self, buf: &mut &[u8]) -> Result<()> {
        let flag1 = self.reader.read_bit(buf)?;
        if !flag1 {
            return Ok(());
        }
        let flag2 = self.reader.read_bit(buf)?;
        if !flag2 {
            let mut tmp = 0u64;
            let count = TSFileConfig::VALUE_BITS_LENGTH_64BIT
                .saturating_sub(self.leading_zero_num + self.tailing_zero_num);
            for i in 0..count {
                if self.reader.read_bit(buf)? {
                    tmp |= 1u64
                        << (TSFileConfig::VALUE_BITS_LENGTH_64BIT - 1 - self.leading_zero_num - i);
                }
            }
            self.pre_value ^= tmp;
        } else {
            let leading_tmp = self
                .reader
                .read_u32_bits(buf, TSFileConfig::LEADING_ZERO_BITS_LENGTH_64BIT)?;
            let len_tmp = self
                .reader
                .read_u32_bits(buf, TSFileConfig::DOUBLE_VALUE_LENGTH as u32)?;
            let tmp = self.reader.read_u64_bits(buf, len_tmp)?;
            let shift = (TSFileConfig::VALUE_BITS_LENGTH_64BIT
                .wrapping_sub(leading_tmp)
                .wrapping_sub(len_tmp))
                & 63;
            self.pre_value ^= tmp << shift;
        }
        self.leading_zero_num = self.pre_value.leading_zeros();
        self.tailing_zero_num = self.pre_value.trailing_zeros();
        if f64::from_bits(self.pre_value).is_nan() {
            self.reader.is_end = true;
        }
        Ok(())
    }
}

impl Decoder for DoublePrecisionDecoderV1 {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::GorillaV1
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        if !self.flag && buf.is_empty() {
            return Ok(false);
        }
        Ok(!buf.is_empty() || !self.reader.is_end)
    }

    fn read_f64(&mut self, buf: &mut &[u8]) -> Result<f64> {
        if !self.flag {
            if buf.len() < 8 {
                return Err(TsFileError::UnexpectedEof {
                    needed: 8,
                    remaining: buf.len(),
                });
            }
            self.flag = true;
            self.pre_value = u64::from_le_bytes([
                buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
            ]);
            *buf = &buf[8..];
            self.leading_zero_num = self.pre_value.leading_zeros();
            self.tailing_zero_num = self.pre_value.trailing_zeros();
            let tmp = f64::from_bits(self.pre_value);
            self.reader.fill_buffer(buf);
            let _ = self.get_next_value(buf);
            Ok(tmp)
        } else {
            let tmp = f64::from_bits(self.pre_value);
            let _ = self.get_next_value(buf);
            Ok(tmp)
        }
    }

    fn reset(&mut self) {
        self.flag = false;
        self.leading_zero_num = 0;
        self.tailing_zero_num = 0;
        self.pre_value = 0;
        self.reader.reset();
    }
}
