// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DeltaBinaryEncoder.java#DeltaBinaryEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DeltaBinaryDecoder.java#DeltaBinaryDecoder

use crate::encoding::float::{QuantizedFloatDecoder, QuantizedFloatEncoder};
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::bytes::{
    bytes_to_int_bit_width, bytes_to_long_bit_width, int_to_bytes_bit_width,
    long_to_bytes_bit_width,
};
use crate::utils::io::{read_i32_slice, read_i64_slice};

/// Default number of delta values per block in `DeltaBinaryEncoder` (1 `firstValue` + 128 deltas = 129 items/block).
pub const DELTA_BLOCK_DEFAULT_SIZE: usize = 128;

/// Second-order delta (`TS_2DIFF`) encoder for `INT32` and `DATE`
/// (`org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder.IntDeltaEncoder`).
#[derive(Debug, Clone)]
pub struct IntDeltaEncoder {
    block_size: usize,
    delta_block_buffer: Vec<i32>,
    encoding_block_buffer: Vec<u8>,
    write_index: isize,
    write_width: u32,
    first_value: i32,
    previous_value: i32,
    min_delta_base: i32,
}

impl Default for IntDeltaEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntDeltaEncoder {
    pub fn new() -> Self {
        Self::with_block_size(DELTA_BLOCK_DEFAULT_SIZE)
    }

    pub fn with_block_size(block_size: usize) -> Self {
        Self {
            block_size,
            delta_block_buffer: vec![0i32; block_size],
            encoding_block_buffer: vec![0u8; block_size * 4],
            write_index: -1,
            write_width: 0,
            first_value: 0,
            previous_value: 0,
            min_delta_base: i32::MAX,
        }
    }

    #[inline]
    fn value_width(v: i32) -> u32 {
        32 - (v as u32).leading_zeros()
    }

    fn reset_block_state(&mut self) {
        self.first_value = 0;
        self.previous_value = 0;
        self.min_delta_base = i32::MAX;
    }

    fn flush_block_buffer(&mut self, out: &mut Vec<u8>) {
        if self.write_index == -1 {
            return;
        }
        let count = self.write_index as usize;
        let mut width = 0u32;
        for i in 0..count {
            let two_diff = self.delta_block_buffer[i].wrapping_sub(self.min_delta_base);
            self.delta_block_buffer[i] = two_diff;
            let w = Self::value_width(two_diff);
            if w > width {
                width = w;
            }
        }
        self.write_width = width;

        // Header: writeIndex (4B BE), writeWidth (4B BE), minDeltaBase (4B BE), firstValue (4B BE)
        out.extend_from_slice(&(count as i32).to_be_bytes());
        out.extend_from_slice(&(width as i32).to_be_bytes());
        out.extend_from_slice(&self.min_delta_base.to_be_bytes());
        out.extend_from_slice(&self.first_value.to_be_bytes());

        let w_usize = width as usize;
        for i in 0..count {
            int_to_bytes_bit_width(
                self.delta_block_buffer[i],
                &mut self.encoding_block_buffer,
                w_usize * i,
                width,
            );
        }
        let encoding_length = (count * w_usize).div_ceil(8);
        out.extend_from_slice(&self.encoding_block_buffer[..encoding_length]);

        self.reset_block_state();
        self.write_index = -1;
    }
}

impl Encoder for IntDeltaEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Ts2Diff
    }

    fn encode_i32(&mut self, value: i32, out: &mut Vec<u8>) -> Result<()> {
        if self.write_index == -1 {
            self.write_index = 0;
            self.first_value = value;
            self.previous_value = value;
            return Ok(());
        }
        let delta = value.wrapping_sub(self.previous_value);
        if delta < self.min_delta_base {
            self.min_delta_base = delta;
        }
        let idx = self.write_index as usize;
        self.delta_block_buffer[idx] = delta;
        self.write_index += 1;
        self.previous_value = value;
        if (self.write_index as usize) == self.block_size {
            self.flush_block_buffer(out);
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.flush_block_buffer(out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        4
    }

    fn max_byte_size(&self) -> usize {
        let n = self.write_index.max(0) as usize;
        24 + n * 4
    }
}

/// Second-order delta (`TS_2DIFF`) encoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.encoder.DeltaBinaryEncoder.LongDeltaEncoder`).
#[derive(Debug, Clone)]
pub struct LongDeltaEncoder {
    block_size: usize,
    delta_block_buffer: Vec<i64>,
    encoding_block_buffer: Vec<u8>,
    write_index: isize,
    write_width: u32,
    first_value: i64,
    previous_value: i64,
    min_delta_base: i64,
}

impl Default for LongDeltaEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongDeltaEncoder {
    pub fn new() -> Self {
        Self::with_block_size(DELTA_BLOCK_DEFAULT_SIZE)
    }

    pub fn with_block_size(block_size: usize) -> Self {
        Self {
            block_size,
            delta_block_buffer: vec![0i64; block_size],
            encoding_block_buffer: vec![0u8; block_size * 8],
            write_index: -1,
            write_width: 0,
            first_value: 0,
            previous_value: 0,
            min_delta_base: i64::MAX,
        }
    }

    #[inline]
    fn value_width(v: i64) -> u32 {
        64 - (v as u64).leading_zeros()
    }

    fn reset_block_state(&mut self) {
        self.first_value = 0;
        self.previous_value = 0;
        self.min_delta_base = i64::MAX;
    }

    fn flush_block_buffer(&mut self, out: &mut Vec<u8>) {
        if self.write_index == -1 {
            return;
        }
        let count = self.write_index as usize;
        let mut width = 0u32;
        for i in 0..count {
            let two_diff = self.delta_block_buffer[i].wrapping_sub(self.min_delta_base);
            self.delta_block_buffer[i] = two_diff;
            let w = Self::value_width(two_diff);
            if w > width {
                width = w;
            }
        }
        self.write_width = width;

        // Header: writeIndex (4B BE), writeWidth (4B BE), minDeltaBase (8B BE), firstValue (8B BE)
        out.extend_from_slice(&(count as i32).to_be_bytes());
        out.extend_from_slice(&(width as i32).to_be_bytes());
        out.extend_from_slice(&self.min_delta_base.to_be_bytes());
        out.extend_from_slice(&self.first_value.to_be_bytes());

        let w_usize = width as usize;
        for i in 0..count {
            long_to_bytes_bit_width(
                self.delta_block_buffer[i],
                &mut self.encoding_block_buffer,
                w_usize * i,
                width,
            );
        }
        let encoding_length = (count * w_usize).div_ceil(8);
        out.extend_from_slice(&self.encoding_block_buffer[..encoding_length]);

        self.reset_block_state();
        self.write_index = -1;
    }
}

impl Encoder for LongDeltaEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Ts2Diff
    }

    fn encode_i64(&mut self, value: i64, out: &mut Vec<u8>) -> Result<()> {
        if self.write_index == -1 {
            self.write_index = 0;
            self.first_value = value;
            self.previous_value = value;
            return Ok(());
        }
        let delta = value.wrapping_sub(self.previous_value);
        if delta < self.min_delta_base {
            self.min_delta_base = delta;
        }
        let idx = self.write_index as usize;
        self.delta_block_buffer[idx] = delta;
        self.write_index += 1;
        self.previous_value = value;
        if (self.write_index as usize) == self.block_size {
            self.flush_block_buffer(out);
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.flush_block_buffer(out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        8
    }

    fn max_byte_size(&self) -> usize {
        let n = self.write_index.max(0) as usize;
        24 + n * 8
    }
}

/// Second-order delta (`TS_2DIFF`) decoder for `INT32` and `DATE`
/// (`org.apache.tsfile.encoding.decoder.DeltaBinaryDecoder.IntDeltaDecoder`).
#[derive(Debug, Clone, Default)]
pub struct IntDeltaDecoder {
    data: Vec<i32>,
    next_read_index: usize,
    read_total_count: usize,
}

impl IntDeltaDecoder {
    pub const fn new() -> Self {
        Self {
            data: Vec::new(),
            next_read_index: 0,
            read_total_count: 0,
        }
    }

    fn load_batch(&mut self, buf: &mut &[u8]) -> Result<i32> {
        let pack_num_i32 = read_i32_slice(buf)?;
        let pack_width_i32 = read_i32_slice(buf)?;
        const MAX_DELTA_PACK_NUM: i32 = 1_048_576;
        if !(0..=MAX_DELTA_PACK_NUM).contains(&pack_num_i32) || !(0..=32).contains(&pack_width_i32)
        {
            return Err(TsFileError::Corrupted(format!(
                "invalid IntDeltaDecoder header: pack_num={pack_num_i32}, pack_width={pack_width_i32}"
            )));
        }
        let pack_num = pack_num_i32 as usize;
        let pack_width = pack_width_i32 as u32;
        let min_delta_base = read_i32_slice(buf)?;
        let first_value = read_i32_slice(buf)?;

        let encoding_length = (pack_num * (pack_width as usize)).div_ceil(8);
        if buf.len() < encoding_length {
            return Err(TsFileError::UnexpectedEof {
                needed: encoding_length,
                remaining: buf.len(),
            });
        }
        let delta_buf = &buf[..encoding_length];
        *buf = &buf[encoding_length..];

        self.data.clear();
        self.data.resize(pack_num, 0);
        let mut previous = first_value;
        let w_usize = pack_width as usize;
        for i in 0..pack_num {
            let v = bytes_to_int_bit_width(delta_buf, w_usize * i, pack_width);
            let curr = previous.wrapping_add(min_delta_base).wrapping_add(v);
            self.data[i] = curr;
            previous = curr;
        }
        self.read_total_count = pack_num;
        self.next_read_index = 0;
        Ok(first_value)
    }
}

impl Decoder for IntDeltaDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Ts2Diff
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.next_read_index < self.read_total_count || !buf.is_empty())
    }

    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        if self.next_read_index == self.read_total_count {
            return self.load_batch(buf);
        }
        let val = self.data[self.next_read_index];
        self.next_read_index += 1;
        Ok(val)
    }

    fn reset(&mut self) {
        self.data.clear();
        self.next_read_index = 0;
        self.read_total_count = 0;
    }
}

/// Second-order delta (`TS_2DIFF`) decoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.decoder.DeltaBinaryDecoder.LongDeltaDecoder`).
#[derive(Debug, Clone, Default)]
pub struct LongDeltaDecoder {
    data: Vec<i64>,
    next_read_index: usize,
    read_total_count: usize,
}

impl LongDeltaDecoder {
    pub const fn new() -> Self {
        Self {
            data: Vec::new(),
            next_read_index: 0,
            read_total_count: 0,
        }
    }

    fn load_batch(&mut self, buf: &mut &[u8]) -> Result<i64> {
        let pack_num_i32 = read_i32_slice(buf)?;
        let pack_width_i32 = read_i32_slice(buf)?;
        const MAX_DELTA_PACK_NUM: i32 = 1_048_576;
        if !(0..=MAX_DELTA_PACK_NUM).contains(&pack_num_i32) || !(0..=64).contains(&pack_width_i32)
        {
            return Err(TsFileError::Corrupted(format!(
                "invalid LongDeltaDecoder header: pack_num={pack_num_i32}, pack_width={pack_width_i32}"
            )));
        }
        let pack_num = pack_num_i32 as usize;
        let pack_width = pack_width_i32 as u32;
        let min_delta_base = read_i64_slice(buf)?;
        let first_value = read_i64_slice(buf)?;

        let encoding_length = (pack_num * (pack_width as usize)).div_ceil(8);
        if buf.len() < encoding_length {
            return Err(TsFileError::UnexpectedEof {
                needed: encoding_length,
                remaining: buf.len(),
            });
        }
        let delta_buf = &buf[..encoding_length];
        *buf = &buf[encoding_length..];

        self.data.clear();
        self.data.resize(pack_num, 0);
        let mut previous = first_value;
        let w_usize = pack_width as usize;
        for i in 0..pack_num {
            let v = bytes_to_long_bit_width(delta_buf, w_usize * i, pack_width);
            let curr = previous.wrapping_add(min_delta_base).wrapping_add(v);
            self.data[i] = curr;
            previous = curr;
        }
        self.read_total_count = pack_num;
        self.next_read_index = 0;
        Ok(first_value)
    }
}

impl Decoder for LongDeltaDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Ts2Diff
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.next_read_index < self.read_total_count || !buf.is_empty())
    }

    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        if self.next_read_index == self.read_total_count {
            return self.load_batch(buf);
        }
        let val = self.data[self.next_read_index];
        self.next_read_index += 1;
        Ok(val)
    }

    fn reset(&mut self) {
        self.data.clear();
        self.next_read_index = 0;
        self.read_total_count = 0;
    }
}

pub type FloatTs2DiffEncoder = QuantizedFloatEncoder<IntDeltaEncoder>;
pub type DoubleTs2DiffEncoder = QuantizedFloatEncoder<LongDeltaEncoder>;
pub type FloatTs2DiffDecoder = QuantizedFloatDecoder<IntDeltaDecoder>;
pub type DoubleTs2DiffDecoder = QuantizedFloatDecoder<LongDeltaDecoder>;

impl FloatTs2DiffEncoder {
    /// Matches `new TSEncodingBuilder.Ts2Diff().getEncoder(TSDataType.FLOAT)` (`maxPointNumber = 0` unless `initFromProps` is called).
    pub fn new_default() -> Self {
        Self::with_precision(0)
    }

    pub fn with_precision(max_point_number: i32) -> Self {
        Self::new(
            TSEncoding::Ts2Diff,
            IntDeltaEncoder::new(),
            max_point_number,
        )
    }
}

impl DoubleTs2DiffEncoder {
    /// Matches `new TSEncodingBuilder.Ts2Diff().getEncoder(TSDataType.DOUBLE)` (`maxPointNumber = 0` unless `initFromProps` is called).
    pub fn new_default() -> Self {
        Self::with_precision(0)
    }

    pub fn with_precision(max_point_number: i32) -> Self {
        Self::new(
            TSEncoding::Ts2Diff,
            LongDeltaEncoder::new(),
            max_point_number,
        )
    }
}

impl FloatTs2DiffDecoder {
    pub const fn new_ts2diff() -> Self {
        Self::new(TSEncoding::Ts2Diff, IntDeltaDecoder::new())
    }
}

impl DoubleTs2DiffDecoder {
    pub const fn new_ts2diff() -> Self {
        Self::new(TSEncoding::Ts2Diff, LongDeltaDecoder::new())
    }
}
