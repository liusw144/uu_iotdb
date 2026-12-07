// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/fire/Fire.java#Fire
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/fire/IntFire.java#IntFire
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/fire/LongFire.java#LongFire
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/SprintzEncoder.java#SprintzEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/IntSprintzEncoder.java#IntSprintzEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/LongSprintzEncoder.java#LongSprintzEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/FloatSprintzEncoder.java#FloatSprintzEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DoubleSprintzEncoder.java#DoubleSprintzEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/SprintzDecoder.java#SprintzDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/IntSprintzDecoder.java#IntSprintzDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/LongSprintzDecoder.java#LongSprintzDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/FloatSprintzDecoder.java#FloatSprintzDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DoubleSprintzDecoder.java#DoubleSprintzDecoder

use crate::encoding::bitpacking::{IntPacker, LongPacker};
use crate::encoding::gorilla::{
    DoublePrecisionDecoderV2, DoublePrecisionEncoderV2, SinglePrecisionDecoderV2,
    SinglePrecisionEncoderV2,
};
use crate::encoding::rle::{IntRleDecoder, IntRleEncoder, LongRleDecoder, LongRleEncoder};
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::io::{read_f32_slice, read_f64_slice, read_i64_slice, read_u8_slice};
use crate::utils::varint::{
    int_max_bit_width, long_max_bit_width, put_unsigned_var_int, read_unsigned_var_int_slice,
};

const SPRINTZ_BLOCK_SIZE: usize = 8;
const SPRINTZ_GROUP_MAX: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SprintzPredictScheme {
    #[default]
    Fire,
    Delta,
}

/// Fast Integer Regression (`IntFire`) predictor (`learn_shift = 2`, `bit_width = 8`).
#[derive(Debug, Clone)]
pub struct IntFire {
    learn_shift: u32,
    bit_width: u32,
    accumulator: i32,
    delta: i32,
}

impl IntFire {
    pub const fn new(learning_rate: u32) -> Self {
        Self {
            learn_shift: learning_rate,
            bit_width: 8,
            accumulator: 0,
            delta: 0,
        }
    }

    #[inline]
    pub fn reset(&mut self) {
        self.accumulator = 0;
        self.delta = 0;
    }

    #[inline]
    pub fn predict(&self, value: i32) -> i32 {
        let alpha = self.accumulator >> self.learn_shift;
        let diff = alpha.wrapping_mul(self.delta) >> self.bit_width;
        value.wrapping_add(diff)
    }

    #[inline]
    pub fn train(&mut self, pre: i32, val: i32, err: i32) {
        let gradient = if err > 0 {
            self.delta.wrapping_neg()
        } else {
            self.delta
        };
        self.accumulator = self.accumulator.wrapping_sub(gradient);
        self.delta = val.wrapping_sub(pre);
    }
}

/// Fast Integer Regression (`LongFire`) predictor (`learn_shift = 3`, `bit_width = 16`).
/// Note: `accumulator` in Java `Fire<Long>` is an `int` (`i32`), so `accumulator -= gradient`
/// wraps in 32-bit signed arithmetic (`(accumulator as i64 - gradient) as i32`).
#[derive(Debug, Clone)]
pub struct LongFire {
    learn_shift: u32,
    bit_width: u32,
    accumulator: i32,
    delta: i64,
}

impl LongFire {
    pub const fn new(learning_rate: u32) -> Self {
        Self {
            learn_shift: learning_rate,
            bit_width: 16,
            accumulator: 0,
            delta: 0,
        }
    }

    #[inline]
    pub fn reset(&mut self) {
        self.accumulator = 0;
        self.delta = 0;
    }

    #[inline]
    pub fn predict(&self, value: i64) -> i64 {
        let alpha = (self.accumulator >> self.learn_shift) as i64;
        let diff = alpha.wrapping_mul(self.delta) >> self.bit_width;
        value.wrapping_add(diff)
    }

    #[inline]
    pub fn train(&mut self, pre: i64, val: i64, err: i64) {
        let gradient = if err > 0 {
            self.delta.wrapping_neg()
        } else {
            self.delta
        };
        self.accumulator = (self.accumulator as i64).wrapping_sub(gradient) as i32;
        self.delta = val.wrapping_sub(pre);
    }
}

#[inline]
fn float_to_java_int_bits(v: f32) -> i32 {
    if v.is_nan() {
        0x7fc0_0000u32 as i32
    } else {
        v.to_bits() as i32
    }
}

#[inline]
fn double_to_java_long_bits(v: f64) -> i64 {
    if v.is_nan() {
        0x7ff8_0000_0000_0000u64 as i64
    } else {
        v.to_bits() as i64
    }
}

#[inline]
fn sprintz_zigzag_i32(pred: i32) -> i32 {
    if pred <= 0 {
        (-2i32).wrapping_mul(pred)
    } else {
        (2i32).wrapping_mul(pred).wrapping_sub(1)
    }
}

#[inline]
fn sprintz_unzigzag_i32(v: i32) -> i32 {
    if v % 2 == 0 {
        v.wrapping_neg() / 2
    } else {
        v.wrapping_add(1) / 2
    }
}

#[inline]
fn sprintz_zigzag_i64(pred: i64) -> i64 {
    if pred <= 0 {
        (-2i64).wrapping_mul(pred)
    } else {
        (2i64).wrapping_mul(pred).wrapping_sub(1)
    }
}

#[inline]
fn sprintz_unzigzag_i64(v: i64) -> i64 {
    if v % 2 == 0 {
        v.wrapping_neg() / 2
    } else {
        v.wrapping_add(1) / 2
    }
}

/// Sprintz encoder for `INT32` and `DATE` (`org.apache.tsfile.encoding.encoder.IntSprintzEncoder`).
#[derive(Debug, Clone)]
pub struct IntSprintzEncoder {
    scheme: SprintzPredictScheme,
    fire_pred: IntFire,
    values: Vec<i32>,
    byte_cache: Vec<u8>,
    group_num: usize,
    is_first_cached: bool,
}

impl Default for IntSprintzEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntSprintzEncoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: IntFire::new(2),
            values: Vec::new(),
            byte_cache: Vec::new(),
            group_num: 0,
            is_first_cached: false,
        }
    }

    fn reset(&mut self) {
        self.byte_cache.clear();
        self.is_first_cached = false;
        self.group_num = 0;
        self.values.clear();
    }

    fn predict(&mut self, value: i32, pre_value: i32) -> i32 {
        let pred = match self.scheme {
            SprintzPredictScheme::Delta => value.wrapping_sub(pre_value),
            SprintzPredictScheme::Fire => {
                let p = self.fire_pred.predict(pre_value);
                let err = value.wrapping_sub(p);
                self.fire_pred.train(pre_value, value, err);
                err
            }
        };
        sprintz_zigzag_i32(pred)
    }

    fn bit_pack(&mut self) {
        let pre_value = self.values[0];
        let residuals = &self.values[1..=SPRINTZ_BLOCK_SIZE];
        let bit_width = int_max_bit_width(residuals) as usize;
        let packer = IntPacker::new(bit_width);
        let mut packed = vec![0u8; bit_width];
        packer.pack_8_values(residuals, 0, &mut packed);

        self.byte_cache.push(bit_width as u8);
        put_unsigned_var_int(pre_value as u32, &mut self.byte_cache);
        self.byte_cache.extend_from_slice(&packed);
    }
}

impl Encoder for IntSprintzEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    fn encode_i32(&mut self, value: i32, out: &mut Vec<u8>) -> Result<()> {
        if !self.is_first_cached {
            self.values.push(value);
            self.is_first_cached = true;
            return Ok(());
        }
        self.values.push(value);
        if self.values.len() == SPRINTZ_BLOCK_SIZE + 1 {
            let mut pre = self.values[0];
            self.fire_pred.reset();
            for i in 1..=SPRINTZ_BLOCK_SIZE {
                let cur = self.values[i];
                self.values[i] = self.predict(cur, pre);
                pre = cur;
            }
            self.bit_pack();
            self.is_first_cached = false;
            self.values.clear();
            self.group_num += 1;
            if self.group_num == SPRINTZ_GROUP_MAX {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if !self.byte_cache.is_empty() {
            out.extend_from_slice(&self.byte_cache);
        }
        if !self.values.is_empty() {
            let size = (self.values.len() as u8) | (1u8 << 7);
            out.push(size);
            let mut rle = IntRleEncoder::new();
            for &val in &self.values {
                rle.encode_i32(val, out)?;
            }
            rle.flush(out)?;
        }
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        1 + (1 + SPRINTZ_BLOCK_SIZE) * 4
    }

    fn max_byte_size(&self) -> usize {
        1 + (self.values.len() + 1) * 4
    }
}

/// Sprintz encoder for `INT64` and `TIMESTAMP` (`org.apache.tsfile.encoding.encoder.LongSprintzEncoder`).
#[derive(Debug, Clone)]
pub struct LongSprintzEncoder {
    scheme: SprintzPredictScheme,
    fire_pred: LongFire,
    values: Vec<i64>,
    byte_cache: Vec<u8>,
    group_num: usize,
    is_first_cached: bool,
}

impl Default for LongSprintzEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongSprintzEncoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: LongFire::new(3),
            values: Vec::new(),
            byte_cache: Vec::new(),
            group_num: 0,
            is_first_cached: false,
        }
    }

    fn reset(&mut self) {
        self.byte_cache.clear();
        self.is_first_cached = false;
        self.group_num = 0;
        self.values.clear();
    }

    fn predict(&mut self, value: i64, pre_value: i64) -> i64 {
        let pred = match self.scheme {
            SprintzPredictScheme::Delta => value.wrapping_sub(pre_value),
            SprintzPredictScheme::Fire => {
                let p = self.fire_pred.predict(pre_value);
                let err = value.wrapping_sub(p);
                self.fire_pred.train(pre_value, value, err);
                err
            }
        };
        sprintz_zigzag_i64(pred)
    }

    fn bit_pack(&mut self) {
        let pre_value = self.values[0];
        let residuals = &self.values[1..=SPRINTZ_BLOCK_SIZE];
        let bit_width = long_max_bit_width(residuals) as usize;
        let packer = LongPacker::new(bit_width);
        let mut packed = vec![0u8; bit_width];
        packer.pack_8_values(residuals, 0, &mut packed);

        self.byte_cache.push(bit_width as u8);
        self.byte_cache.extend_from_slice(&pre_value.to_be_bytes());
        self.byte_cache.extend_from_slice(&packed);
    }
}

impl Encoder for LongSprintzEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    fn encode_i64(&mut self, value: i64, out: &mut Vec<u8>) -> Result<()> {
        if !self.is_first_cached {
            self.values.push(value);
            self.is_first_cached = true;
            return Ok(());
        }
        self.values.push(value);
        if self.values.len() == SPRINTZ_BLOCK_SIZE + 1 {
            let mut pre = self.values[0];
            self.fire_pred.reset();
            for i in 1..=SPRINTZ_BLOCK_SIZE {
                let cur = self.values[i];
                self.values[i] = self.predict(cur, pre);
                pre = cur;
            }
            self.bit_pack();
            self.is_first_cached = false;
            self.values.clear();
            self.group_num += 1;
            if self.group_num == SPRINTZ_GROUP_MAX {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if !self.byte_cache.is_empty() {
            out.extend_from_slice(&self.byte_cache);
        }
        if !self.values.is_empty() {
            let size = (self.values.len() as u8) | (1u8 << 7);
            out.push(size);
            let mut rle = LongRleEncoder::new();
            for &val in &self.values {
                rle.encode_i64(val, out)?;
            }
            rle.flush(out)?;
        }
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        1 + (1 + SPRINTZ_BLOCK_SIZE) * 8
    }

    fn max_byte_size(&self) -> usize {
        1 + (self.values.len() + 1) * 8
    }
}

/// Sprintz encoder for `FLOAT` (`org.apache.tsfile.encoding.encoder.FloatSprintzEncoder`).
#[derive(Debug, Clone)]
pub struct FloatSprintzEncoder {
    scheme: SprintzPredictScheme,
    fire_pred: IntFire,
    values: Vec<f32>,
    convert_buffer: [i32; SPRINTZ_BLOCK_SIZE],
    byte_cache: Vec<u8>,
    group_num: usize,
    is_first_cached: bool,
}

impl Default for FloatSprintzEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl FloatSprintzEncoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: IntFire::new(2),
            values: Vec::new(),
            convert_buffer: [0; SPRINTZ_BLOCK_SIZE],
            byte_cache: Vec::new(),
            group_num: 0,
            is_first_cached: false,
        }
    }

    fn reset(&mut self) {
        self.byte_cache.clear();
        self.is_first_cached = false;
        self.group_num = 0;
        self.values.clear();
    }

    fn predict(&mut self, value: f32, pre_value: f32) -> i32 {
        let prev_bits = float_to_java_int_bits(pre_value);
        let val_bits = float_to_java_int_bits(value);
        let pred = match self.scheme {
            SprintzPredictScheme::Delta => val_bits.wrapping_sub(prev_bits),
            SprintzPredictScheme::Fire => {
                let p = self.fire_pred.predict(prev_bits);
                let err = val_bits.wrapping_sub(p);
                self.fire_pred.train(prev_bits, val_bits, err);
                err
            }
        };
        sprintz_zigzag_i32(pred)
    }

    fn bit_pack(&mut self) {
        let pre_value = self.values[0];
        let bit_width = int_max_bit_width(&self.convert_buffer) as usize;
        let packer = IntPacker::new(bit_width);
        let mut packed = vec![0u8; bit_width];
        packer.pack_8_values(&self.convert_buffer, 0, &mut packed);

        self.byte_cache.push(bit_width as u8);
        // Matches `ByteBuffer.allocate(4).putFloat(preValue)` (`floatToIntBits` big-endian)
        self.byte_cache
            .extend_from_slice(&(float_to_java_int_bits(pre_value) as u32).to_be_bytes());
        self.byte_cache.extend_from_slice(&packed);
    }
}

impl Encoder for FloatSprintzEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    fn encode_f32(&mut self, value: f32, out: &mut Vec<u8>) -> Result<()> {
        if !self.is_first_cached {
            self.values.push(value);
            self.is_first_cached = true;
            return Ok(());
        }
        self.values.push(value);
        if self.values.len() == SPRINTZ_BLOCK_SIZE + 1 {
            self.fire_pred.reset();
            for i in 1..=SPRINTZ_BLOCK_SIZE {
                let v = self.values[i];
                let prev = self.values[i - 1];
                self.convert_buffer[i - 1] = self.predict(v, prev);
            }
            self.bit_pack();
            self.is_first_cached = false;
            self.values.clear();
            self.group_num += 1;
            if self.group_num == SPRINTZ_GROUP_MAX {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if !self.byte_cache.is_empty() {
            out.extend_from_slice(&self.byte_cache);
        }
        if !self.values.is_empty() {
            let size = (self.values.len() as u8) | (1u8 << 7);
            out.push(size);
            let mut gorilla = SinglePrecisionEncoderV2::new();
            for &val in &self.values {
                gorilla.encode_f32(val, out)?;
            }
            gorilla.flush(out)?;
        }
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        1 + (1 + SPRINTZ_BLOCK_SIZE) * 4
    }

    fn max_byte_size(&self) -> usize {
        1 + (self.values.len() + 1) * 4
    }
}

/// Sprintz encoder for `DOUBLE` (`org.apache.tsfile.encoding.encoder.DoubleSprintzEncoder`).
#[derive(Debug, Clone)]
pub struct DoubleSprintzEncoder {
    scheme: SprintzPredictScheme,
    fire_pred: LongFire,
    values: Vec<f64>,
    convert_buffer: [i64; SPRINTZ_BLOCK_SIZE],
    byte_cache: Vec<u8>,
    group_num: usize,
    is_first_cached: bool,
}

impl Default for DoubleSprintzEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl DoubleSprintzEncoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: LongFire::new(3),
            values: Vec::new(),
            convert_buffer: [0; SPRINTZ_BLOCK_SIZE],
            byte_cache: Vec::new(),
            group_num: 0,
            is_first_cached: false,
        }
    }

    fn reset(&mut self) {
        self.byte_cache.clear();
        self.is_first_cached = false;
        self.group_num = 0;
        self.values.clear();
    }

    fn predict(&mut self, value: f64, pre_value: f64) -> i64 {
        let prev_bits = double_to_java_long_bits(pre_value);
        let val_bits = double_to_java_long_bits(value);
        let pred = match self.scheme {
            SprintzPredictScheme::Delta => val_bits.wrapping_sub(prev_bits),
            SprintzPredictScheme::Fire => {
                let p = self.fire_pred.predict(prev_bits);
                let err = val_bits.wrapping_sub(p);
                self.fire_pred.train(prev_bits, val_bits, err);
                err
            }
        };
        sprintz_zigzag_i64(pred)
    }

    fn bit_pack(&mut self) {
        let pre_value = self.values[0];
        let bit_width = long_max_bit_width(&self.convert_buffer) as usize;
        let packer = LongPacker::new(bit_width);
        let mut packed = vec![0u8; bit_width];
        packer.pack_8_values(&self.convert_buffer, 0, &mut packed);

        self.byte_cache.push(bit_width as u8);
        self.byte_cache
            .extend_from_slice(&(double_to_java_long_bits(pre_value) as u64).to_be_bytes());
        self.byte_cache.extend_from_slice(&packed);
    }
}

impl Encoder for DoubleSprintzEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    fn encode_f64(&mut self, value: f64, out: &mut Vec<u8>) -> Result<()> {
        if !self.is_first_cached {
            self.values.push(value);
            self.is_first_cached = true;
            return Ok(());
        }
        self.values.push(value);
        if self.values.len() == SPRINTZ_BLOCK_SIZE + 1 {
            self.fire_pred.reset();
            for i in 1..=SPRINTZ_BLOCK_SIZE {
                let v = self.values[i];
                let prev = self.values[i - 1];
                self.convert_buffer[i - 1] = self.predict(v, prev);
            }
            self.bit_pack();
            self.is_first_cached = false;
            self.values.clear();
            self.group_num += 1;
            if self.group_num == SPRINTZ_GROUP_MAX {
                self.flush(out)?;
            }
        }
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        if !self.byte_cache.is_empty() {
            out.extend_from_slice(&self.byte_cache);
        }
        if !self.values.is_empty() {
            let size = (self.values.len() as u8) | (1u8 << 7);
            out.push(size);
            let mut gorilla = DoublePrecisionEncoderV2::new();
            for &val in &self.values {
                gorilla.encode_f64(val, out)?;
            }
            gorilla.flush(out)?;
        }
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        1 + (1 + SPRINTZ_BLOCK_SIZE) * 8
    }

    fn max_byte_size(&self) -> usize {
        1 + (self.values.len() + 1) * 8
    }
}

/// Sprintz decoder for `INT32` and `DATE` (`org.apache.tsfile.encoding.decoder.IntSprintzDecoder`).
#[derive(Debug, Clone)]
pub struct IntSprintzDecoder {
    scheme: SprintzPredictScheme,
    fire_pred: IntFire,
    current_buffer: [i32; SPRINTZ_BLOCK_SIZE + 1],
    is_block_read: bool,
    current_count: usize,
    decode_size: usize,
}

impl Default for IntSprintzDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntSprintzDecoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: IntFire::new(2),
            current_buffer: [0; SPRINTZ_BLOCK_SIZE + 1],
            is_block_read: false,
            current_count: 0,
            decode_size: 0,
        }
    }

    fn decode_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let header = read_u8_slice(buf)? as usize;
        if (header & 0x80) != 0 {
            self.decode_size = header & 0x7F;
            if self.decode_size > SPRINTZ_BLOCK_SIZE + 1 {
                return Err(TsFileError::Corrupted(format!(
                    "IntSprintzDecoder invalid tail size: {}",
                    self.decode_size
                )));
            }
            let mut dec = IntRleDecoder::new();
            for i in 0..self.decode_size {
                self.current_buffer[i] = dec.read_i32(buf)?;
            }
        } else {
            let bit_width = header;
            if bit_width > 32 {
                return Err(TsFileError::Corrupted(format!(
                    "IntSprintzDecoder invalid bit_width: {bit_width}"
                )));
            }
            self.decode_size = SPRINTZ_BLOCK_SIZE + 1;
            let pre_value = read_unsigned_var_int_slice(buf)? as i32;
            self.current_buffer[0] = pre_value;
            if buf.len() < bit_width {
                return Err(TsFileError::UnexpectedEof {
                    needed: bit_width,
                    remaining: buf.len(),
                });
            }
            let mut tmp = [0i32; SPRINTZ_BLOCK_SIZE];
            IntPacker::new(bit_width).unpack_8_values(&buf[..bit_width], 0, &mut tmp);
            *buf = &buf[bit_width..];
            self.current_buffer[1..=SPRINTZ_BLOCK_SIZE].copy_from_slice(&tmp);

            for i in 1..=SPRINTZ_BLOCK_SIZE {
                self.current_buffer[i] = sprintz_unzigzag_i32(self.current_buffer[i]);
            }
            match self.scheme {
                SprintzPredictScheme::Delta => {
                    for i in 1..=SPRINTZ_BLOCK_SIZE {
                        self.current_buffer[i] =
                            self.current_buffer[i].wrapping_add(self.current_buffer[i - 1]);
                    }
                }
                SprintzPredictScheme::Fire => {
                    self.fire_pred.reset();
                    for i in 1..=SPRINTZ_BLOCK_SIZE {
                        let pred = self.fire_pred.predict(self.current_buffer[i - 1]);
                        let err = self.current_buffer[i];
                        self.current_buffer[i] = pred.wrapping_add(err);
                        self.fire_pred.train(
                            self.current_buffer[i - 1],
                            self.current_buffer[i],
                            err,
                        );
                    }
                }
            }
        }
        self.is_block_read = true;
        Ok(())
    }
}

impl Decoder for IntSprintzDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok((self.is_block_read && self.current_count < self.decode_size) || !buf.is_empty())
    }

    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        if !self.is_block_read {
            self.decode_block(buf)?;
        }
        let val = self.current_buffer[self.current_count];
        self.current_count += 1;
        if self.current_count == self.decode_size {
            self.is_block_read = false;
            self.current_count = 0;
        }
        Ok(val)
    }

    fn reset(&mut self) {
        self.is_block_read = false;
        self.current_count = 0;
        self.decode_size = 0;
        self.current_buffer = [0; SPRINTZ_BLOCK_SIZE + 1];
    }
}

/// Sprintz decoder for `INT64` and `TIMESTAMP` (`org.apache.tsfile.encoding.decoder.LongSprintzDecoder`).
#[derive(Debug, Clone)]
pub struct LongSprintzDecoder {
    scheme: SprintzPredictScheme,
    fire_pred: LongFire,
    current_buffer: [i64; SPRINTZ_BLOCK_SIZE + 1],
    is_block_read: bool,
    current_count: usize,
    decode_size: usize,
}

impl Default for LongSprintzDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongSprintzDecoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: LongFire::new(3),
            current_buffer: [0; SPRINTZ_BLOCK_SIZE + 1],
            is_block_read: false,
            current_count: 0,
            decode_size: 0,
        }
    }

    fn decode_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let header = read_u8_slice(buf)? as usize;
        if (header & 0x80) != 0 {
            self.decode_size = header & 0x7F;
            if self.decode_size > SPRINTZ_BLOCK_SIZE + 1 {
                return Err(TsFileError::Corrupted(format!(
                    "LongSprintzDecoder invalid tail size: {}",
                    self.decode_size
                )));
            }
            let mut dec = LongRleDecoder::new();
            for i in 0..self.decode_size {
                self.current_buffer[i] = dec.read_i64(buf)?;
            }
        } else {
            let bit_width = header;
            if bit_width > 64 {
                return Err(TsFileError::Corrupted(format!(
                    "LongSprintzDecoder invalid bit_width: {bit_width}"
                )));
            }
            self.decode_size = SPRINTZ_BLOCK_SIZE + 1;
            let pre_value = read_i64_slice(buf)?;
            self.current_buffer[0] = pre_value;
            if buf.len() < bit_width {
                return Err(TsFileError::UnexpectedEof {
                    needed: bit_width,
                    remaining: buf.len(),
                });
            }
            let mut tmp = [0i64; SPRINTZ_BLOCK_SIZE];
            LongPacker::new(bit_width).unpack_8_values(&buf[..bit_width], 0, &mut tmp);
            *buf = &buf[bit_width..];
            self.current_buffer[1..=SPRINTZ_BLOCK_SIZE].copy_from_slice(&tmp);

            for i in 1..=SPRINTZ_BLOCK_SIZE {
                self.current_buffer[i] = sprintz_unzigzag_i64(self.current_buffer[i]);
            }
            match self.scheme {
                SprintzPredictScheme::Delta => {
                    for i in 1..=SPRINTZ_BLOCK_SIZE {
                        self.current_buffer[i] =
                            self.current_buffer[i].wrapping_add(self.current_buffer[i - 1]);
                    }
                }
                SprintzPredictScheme::Fire => {
                    self.fire_pred.reset();
                    for i in 1..=SPRINTZ_BLOCK_SIZE {
                        let pred = self.fire_pred.predict(self.current_buffer[i - 1]);
                        let err = self.current_buffer[i];
                        self.current_buffer[i] = pred.wrapping_add(err);
                        self.fire_pred.train(
                            self.current_buffer[i - 1],
                            self.current_buffer[i],
                            err,
                        );
                    }
                }
            }
        }
        self.is_block_read = true;
        Ok(())
    }
}

impl Decoder for LongSprintzDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok((self.is_block_read && self.current_count < self.decode_size) || !buf.is_empty())
    }

    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        if !self.is_block_read {
            self.decode_block(buf)?;
        }
        let val = self.current_buffer[self.current_count];
        self.current_count += 1;
        if self.current_count == self.decode_size {
            self.is_block_read = false;
            self.current_count = 0;
        }
        Ok(val)
    }

    fn reset(&mut self) {
        self.is_block_read = false;
        self.current_count = 0;
        self.decode_size = 0;
        self.current_buffer = [0; SPRINTZ_BLOCK_SIZE + 1];
    }
}

/// Sprintz decoder for `FLOAT` (`org.apache.tsfile.encoding.decoder.FloatSprintzDecoder`).
#[derive(Debug, Clone)]
pub struct FloatSprintzDecoder {
    scheme: SprintzPredictScheme,
    fire_pred: IntFire,
    current_buffer: [f32; SPRINTZ_BLOCK_SIZE + 1],
    convert_buffer: [i32; SPRINTZ_BLOCK_SIZE],
    is_block_read: bool,
    current_count: usize,
    decode_size: usize,
}

impl Default for FloatSprintzDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl FloatSprintzDecoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: IntFire::new(2),
            current_buffer: [0.0; SPRINTZ_BLOCK_SIZE + 1],
            convert_buffer: [0; SPRINTZ_BLOCK_SIZE],
            is_block_read: false,
            current_count: 0,
            decode_size: 0,
        }
    }

    fn decode_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let header = read_u8_slice(buf)? as usize;
        if (header & 0x80) != 0 {
            self.decode_size = header & 0x7F;
            if self.decode_size > SPRINTZ_BLOCK_SIZE + 1 {
                return Err(TsFileError::Corrupted(format!(
                    "FloatSprintzDecoder invalid tail size: {}",
                    self.decode_size
                )));
            }
            let mut dec = SinglePrecisionDecoderV2::new();
            for i in 0..self.decode_size {
                self.current_buffer[i] = dec.read_f32(buf)?;
            }
        } else {
            let bit_width = header;
            if bit_width > 32 {
                return Err(TsFileError::Corrupted(format!(
                    "FloatSprintzDecoder invalid bit_width: {bit_width}"
                )));
            }
            self.decode_size = SPRINTZ_BLOCK_SIZE + 1;
            let pre_value = read_f32_slice(buf)?;
            self.current_buffer[0] = pre_value;
            if buf.len() < bit_width {
                return Err(TsFileError::UnexpectedEof {
                    needed: bit_width,
                    remaining: buf.len(),
                });
            }
            IntPacker::new(bit_width).unpack_8_values(
                &buf[..bit_width],
                0,
                &mut self.convert_buffer,
            );
            *buf = &buf[bit_width..];

            for slot in &mut self.convert_buffer {
                *slot = sprintz_unzigzag_i32(*slot);
            }
            let pre_bits = float_to_java_int_bits(pre_value);
            match self.scheme {
                SprintzPredictScheme::Delta => {
                    self.convert_buffer[0] = self.convert_buffer[0].wrapping_add(pre_bits);
                    self.current_buffer[1] = f32::from_bits(self.convert_buffer[0] as u32);
                    for i in 1..SPRINTZ_BLOCK_SIZE {
                        self.convert_buffer[i] =
                            self.convert_buffer[i].wrapping_add(self.convert_buffer[i - 1]);
                        self.current_buffer[i + 1] = f32::from_bits(self.convert_buffer[i] as u32);
                    }
                }
                SprintzPredictScheme::Fire => {
                    self.fire_pred.reset();
                    let p = self.fire_pred.predict(pre_bits);
                    let e = self.convert_buffer[0];
                    self.convert_buffer[0] = self.convert_buffer[0].wrapping_add(p);
                    self.current_buffer[1] = f32::from_bits(self.convert_buffer[0] as u32);
                    self.fire_pred.train(pre_bits, self.convert_buffer[0], e);
                    for i in 1..SPRINTZ_BLOCK_SIZE {
                        let pred = self.fire_pred.predict(self.convert_buffer[i - 1]);
                        let err = self.convert_buffer[i];
                        self.convert_buffer[i] = self.convert_buffer[i].wrapping_add(pred);
                        self.current_buffer[i + 1] = f32::from_bits(self.convert_buffer[i] as u32);
                        self.fire_pred.train(
                            self.convert_buffer[i - 1],
                            self.convert_buffer[i],
                            err,
                        );
                    }
                }
            }
        }
        self.is_block_read = true;
        Ok(())
    }
}

impl Decoder for FloatSprintzDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok((self.is_block_read && self.current_count < self.decode_size) || !buf.is_empty())
    }

    fn read_f32(&mut self, buf: &mut &[u8]) -> Result<f32> {
        if !self.is_block_read {
            self.decode_block(buf)?;
        }
        let val = self.current_buffer[self.current_count];
        self.current_count += 1;
        if self.current_count == self.decode_size {
            self.is_block_read = false;
            self.current_count = 0;
        }
        Ok(val)
    }

    fn reset(&mut self) {
        self.is_block_read = false;
        self.current_count = 0;
        self.decode_size = 0;
        self.current_buffer = [0.0; SPRINTZ_BLOCK_SIZE + 1];
        self.convert_buffer = [0; SPRINTZ_BLOCK_SIZE];
    }
}

/// Sprintz decoder for `DOUBLE` (`org.apache.tsfile.encoding.decoder.DoubleSprintzDecoder`).
#[derive(Debug, Clone)]
pub struct DoubleSprintzDecoder {
    scheme: SprintzPredictScheme,
    fire_pred: LongFire,
    current_buffer: [f64; SPRINTZ_BLOCK_SIZE + 1],
    convert_buffer: [i64; SPRINTZ_BLOCK_SIZE],
    is_block_read: bool,
    current_count: usize,
    decode_size: usize,
}

impl Default for DoubleSprintzDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl DoubleSprintzDecoder {
    pub const fn new() -> Self {
        Self::with_scheme(SprintzPredictScheme::Fire)
    }

    pub const fn with_scheme(scheme: SprintzPredictScheme) -> Self {
        Self {
            scheme,
            fire_pred: LongFire::new(3),
            current_buffer: [0.0; SPRINTZ_BLOCK_SIZE + 1],
            convert_buffer: [0; SPRINTZ_BLOCK_SIZE],
            is_block_read: false,
            current_count: 0,
            decode_size: 0,
        }
    }

    fn decode_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        let header = read_u8_slice(buf)? as usize;
        if (header & 0x80) != 0 {
            self.decode_size = header & 0x7F;
            if self.decode_size > SPRINTZ_BLOCK_SIZE + 1 {
                return Err(TsFileError::Corrupted(format!(
                    "DoubleSprintzDecoder invalid tail size: {}",
                    self.decode_size
                )));
            }
            let mut dec = DoublePrecisionDecoderV2::new();
            for i in 0..self.decode_size {
                self.current_buffer[i] = dec.read_f64(buf)?;
            }
        } else {
            let bit_width = header;
            if bit_width > 64 {
                return Err(TsFileError::Corrupted(format!(
                    "DoubleSprintzDecoder invalid bit_width: {bit_width}"
                )));
            }
            self.decode_size = SPRINTZ_BLOCK_SIZE + 1;
            let pre_value = read_f64_slice(buf)?;
            self.current_buffer[0] = pre_value;
            if buf.len() < bit_width {
                return Err(TsFileError::UnexpectedEof {
                    needed: bit_width,
                    remaining: buf.len(),
                });
            }
            LongPacker::new(bit_width).unpack_8_values(
                &buf[..bit_width],
                0,
                &mut self.convert_buffer,
            );
            *buf = &buf[bit_width..];

            for slot in &mut self.convert_buffer {
                *slot = sprintz_unzigzag_i64(*slot);
            }
            let pre_bits = double_to_java_long_bits(pre_value);
            match self.scheme {
                SprintzPredictScheme::Delta => {
                    self.convert_buffer[0] = self.convert_buffer[0].wrapping_add(pre_bits);
                    self.current_buffer[1] = f64::from_bits(self.convert_buffer[0] as u64);
                    for i in 1..SPRINTZ_BLOCK_SIZE {
                        self.convert_buffer[i] =
                            self.convert_buffer[i].wrapping_add(self.convert_buffer[i - 1]);
                        self.current_buffer[i + 1] = f64::from_bits(self.convert_buffer[i] as u64);
                    }
                }
                SprintzPredictScheme::Fire => {
                    self.fire_pred.reset();
                    let p = self.fire_pred.predict(pre_bits);
                    let e = self.convert_buffer[0];
                    self.convert_buffer[0] = self.convert_buffer[0].wrapping_add(p);
                    self.current_buffer[1] = f64::from_bits(self.convert_buffer[0] as u64);
                    self.fire_pred.train(pre_bits, self.convert_buffer[0], e);
                    for i in 1..SPRINTZ_BLOCK_SIZE {
                        let pred = self.fire_pred.predict(self.convert_buffer[i - 1]);
                        let err = self.convert_buffer[i];
                        self.convert_buffer[i] = self.convert_buffer[i].wrapping_add(pred);
                        self.current_buffer[i + 1] = f64::from_bits(self.convert_buffer[i] as u64);
                        self.fire_pred.train(
                            self.convert_buffer[i - 1],
                            self.convert_buffer[i],
                            err,
                        );
                    }
                }
            }
        }
        self.is_block_read = true;
        Ok(())
    }
}

impl Decoder for DoubleSprintzDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Sprintz
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok((self.is_block_read && self.current_count < self.decode_size) || !buf.is_empty())
    }

    fn read_f64(&mut self, buf: &mut &[u8]) -> Result<f64> {
        if !self.is_block_read {
            self.decode_block(buf)?;
        }
        let val = self.current_buffer[self.current_count];
        self.current_count += 1;
        if self.current_count == self.decode_size {
            self.is_block_read = false;
            self.current_count = 0;
        }
        Ok(val)
    }

    fn reset(&mut self) {
        self.is_block_read = false;
        self.current_count = 0;
        self.decode_size = 0;
        self.current_buffer = [0.0; SPRINTZ_BLOCK_SIZE + 1];
        self.convert_buffer = [0; SPRINTZ_BLOCK_SIZE];
    }
}
