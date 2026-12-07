// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/FloatEncoder.java#FloatEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/FloatDecoder.java#FloatDecoder

use crate::config::TSFileConfig;
use crate::encoding::rle::{IntRleDecoder, IntRleEncoder, LongRleDecoder, LongRleEncoder};
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::bitmap::BitMap;
use crate::utils::varint::{put_unsigned_var_int, read_unsigned_var_int_slice};

/// Exact port of OpenJDK `java.lang.Math.round(float) -> int`
/// (rounds ties toward `+Infinity`, avoiding float+0.5 double-rounding).
#[inline]
pub fn java_math_round_f32(a: f32) -> i32 {
    let bits = a.to_bits();
    let biased_exp = ((bits >> 23) & 0xff) as i32;
    let shift = (23 - 1 + 127) - biased_exp;
    if (shift & !31) == 0 {
        let mut r = ((bits & 0x007f_ffff) | 0x0080_0000) as i32;
        if (bits & 0x8000_0000) != 0 {
            r = -r;
        }
        ((r >> shift) + 1) >> 1
    } else {
        a as i32
    }
}

/// Exact port of OpenJDK `java.lang.Math.round(double) -> long`
/// (rounds ties toward `+Infinity`, avoiding double+0.5 double-rounding).
#[inline]
pub fn java_math_round_f64(a: f64) -> i64 {
    let bits = a.to_bits();
    let biased_exp = ((bits >> 52) & 0x7ff) as i32;
    let shift = (52 - 1 + 1023) - biased_exp;
    if (shift & !63) == 0 {
        let mut r = ((bits & 0x000f_ffff_ffff_ffff) | 0x0010_0000_0000_0000) as i64;
        if (bits & 0x8000_0000_0000_0000) != 0 {
            r = -r;
        }
        ((r >> shift) + 1) >> 1
    } else {
        a as i64
    }
}

#[inline]
fn float_to_canonical_int_bits(v: f32) -> i32 {
    if v.is_nan() {
        0x7fc0_0000u32 as i32
    } else {
        v.to_bits() as i32
    }
}

#[inline]
fn double_to_canonical_long_bits(v: f64) -> i64 {
    if v.is_nan() {
        0x7ff8_0000_0000_0000u64 as i64
    } else {
        v.to_bits() as i64
    }
}

/// Generic fixed-point quantizing float/double encoder wrapping an integer encoder `E`
/// (`IntRleEncoder` / `LongRleEncoder`, `IntDeltaEncoder` / `LongDeltaEncoder`, or `IntRLBE` / `LongRLBE`),
/// matching `org.apache.tsfile.encoding.encoder.FloatEncoder` including overflow/NaN/Inf bitmaps.
#[derive(Debug, Clone)]
pub struct QuantizedFloatEncoder<E> {
    encoding_type: TSEncoding,
    inner: E,
    max_point_number: i32,
    max_point_value: f64,
    is_max_point_number_saved: bool,
    inner_stream: Vec<u8>,
    /// `Some(true)` = scaled value did not overflow; `Some(false)` = `value * maxPointValue` overflowed;
    /// `None` = `value` itself overflowed integer range or is `NaN`/`±Infinity`.
    underflow_flags: Vec<Option<bool>>,
}

impl<E: Encoder> QuantizedFloatEncoder<E> {
    pub fn new(encoding_type: TSEncoding, inner: E, max_point_number: i32) -> Self {
        let (mpn, mpv) = if max_point_number <= 0 {
            (0, 1.0)
        } else {
            (max_point_number, 10f64.powi(max_point_number))
        };
        Self {
            encoding_type,
            inner,
            max_point_number: mpn,
            max_point_value: mpv,
            is_max_point_number_saved: false,
            inner_stream: Vec::new(),
            underflow_flags: Vec::new(),
        }
    }

    fn save_max_point_number(&mut self) {
        if !self.is_max_point_number_saved {
            put_unsigned_var_int(self.max_point_number as u32, &mut self.inner_stream);
            self.is_max_point_number_saved = true;
        }
    }

    fn convert_float_to_int(&mut self, value: f32) -> i32 {
        let scaled = (value as f64) * self.max_point_value;
        // Note: In Java, `value > Integer.MAX_VALUE` widens `Integer.MAX_VALUE` to `float` (2147483648.0f),
        // while `scaled > Integer.MAX_VALUE` widens `Integer.MAX_VALUE` to `double` (2147483647.0d).
        if scaled > (i32::MAX as f64) || scaled < (i32::MIN as f64) {
            if value > (i32::MAX as f32) || value < (i32::MIN as f32) {
                self.underflow_flags.push(None);
                float_to_canonical_int_bits(value)
            } else {
                self.underflow_flags.push(Some(false));
                java_math_round_f32(value)
            }
        } else if value.is_nan() {
            self.underflow_flags.push(None);
            float_to_canonical_int_bits(value)
        } else {
            self.underflow_flags.push(Some(true));
            java_math_round_f64(scaled) as i32
        }
    }

    fn convert_double_to_long(&mut self, value: f64) -> i64 {
        let scaled = value * self.max_point_value;
        if scaled > (i64::MAX as f64) || scaled < (i64::MIN as f64) {
            if value > (i64::MAX as f64) || value < (i64::MIN as f64) {
                self.underflow_flags.push(None);
                double_to_canonical_long_bits(value)
            } else {
                self.underflow_flags.push(Some(false));
                java_math_round_f64(value)
            }
        } else if value.is_nan() {
            self.underflow_flags.push(None);
            double_to_canonical_long_bits(value)
        } else {
            self.underflow_flags.push(Some(true));
            java_math_round_f64(scaled)
        }
    }

    fn has_overflow(&self) -> bool {
        self.underflow_flags.iter().any(|f| *f != Some(true))
    }

    fn reset(&mut self) {
        self.is_max_point_number_saved = false;
        self.inner_stream.clear();
        self.underflow_flags.clear();
    }
}

impl<E: Encoder> Encoder for QuantizedFloatEncoder<E> {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        self.encoding_type
    }

    fn encode_f32(&mut self, value: f32, _out: &mut Vec<u8>) -> Result<()> {
        self.save_max_point_number();
        let v_int = self.convert_float_to_int(value);
        self.inner.encode_i32(v_int, &mut self.inner_stream)
    }

    fn encode_f64(&mut self, value: f64, _out: &mut Vec<u8>) -> Result<()> {
        self.save_max_point_number();
        let v_long = self.convert_double_to_long(value);
        self.inner.encode_i64(v_long, &mut self.inner_stream)
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner.flush(&mut self.inner_stream)?;
        if self.has_overflow() {
            let n = self.underflow_flags.len();
            let mut bm_underflow = BitMap::new(n);
            let mut bm_itself: Option<BitMap> = None;
            for (i, flag) in self.underflow_flags.iter().enumerate() {
                match flag {
                    None => {
                        bm_itself.get_or_insert_with(|| BitMap::new(n)).mark(i);
                    }
                    Some(true) => {
                        bm_underflow.mark(i);
                    }
                    Some(false) => {}
                }
            }
            if bm_itself.is_some() {
                put_unsigned_var_int((i32::MAX - 1) as u32, out);
            } else {
                put_unsigned_var_int(i32::MAX as u32, out);
            }
            put_unsigned_var_int(n as u32, out);
            out.extend_from_slice(bm_underflow.byte_array());
            if let Some(bm) = &bm_itself {
                out.extend_from_slice(bm.byte_array());
            }
            out.extend_from_slice(&self.inner_stream);
        } else {
            out.extend_from_slice(&self.inner_stream);
        }
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }

    fn max_byte_size(&self) -> usize {
        self.inner.max_byte_size()
    }
}

/// Generic fixed-point quantizing float/double decoder wrapping an integer decoder `D`,
/// matching `org.apache.tsfile.encoding.decoder.FloatDecoder`.
#[derive(Debug, Clone)]
pub struct QuantizedFloatDecoder<D> {
    encoding_type: TSEncoding,
    inner: D,
    max_point_value: f64,
    is_max_point_number_read: bool,
    underflow_info: Option<BitMap>,
    value_itself_overflow_info: Option<BitMap>,
    position: usize,
}

impl<D: Decoder> QuantizedFloatDecoder<D> {
    pub const fn new(encoding_type: TSEncoding, inner: D) -> Self {
        Self {
            encoding_type,
            inner,
            max_point_value: 1.0,
            is_max_point_number_read: false,
            underflow_info: None,
            value_itself_overflow_info: None,
            position: 0,
        }
    }

    fn read_max_point_value(&mut self, buf: &mut &[u8]) -> Result<()> {
        if self.is_max_point_number_read {
            return Ok(());
        }
        let max_point_number = read_unsigned_var_int_slice(buf)? as i32;
        if max_point_number == i32::MAX {
            let size = read_unsigned_var_int_slice(buf)? as usize;
            let bm_bytes = BitMap::size_of_bytes(size);
            if buf.len() < bm_bytes {
                return Err(TsFileError::UnexpectedEof {
                    needed: bm_bytes,
                    remaining: buf.len(),
                });
            }
            self.underflow_info = Some(BitMap::from_bytes(size, buf[..bm_bytes].to_vec()));
            *buf = &buf[bm_bytes..];
            let actual_mpn = read_unsigned_var_int_slice(buf)? as i32;
            self.max_point_value = if actual_mpn <= 0 {
                1.0
            } else {
                10f64.powi(actual_mpn)
            };
        } else if max_point_number == i32::MAX - 1 {
            let size = read_unsigned_var_int_slice(buf)? as usize;
            let bm_bytes = BitMap::size_of_bytes(size);
            if buf.len() < bm_bytes * 2 {
                return Err(TsFileError::UnexpectedEof {
                    needed: bm_bytes * 2,
                    remaining: buf.len(),
                });
            }
            self.underflow_info = Some(BitMap::from_bytes(size, buf[..bm_bytes].to_vec()));
            *buf = &buf[bm_bytes..];
            self.value_itself_overflow_info =
                Some(BitMap::from_bytes(size, buf[..bm_bytes].to_vec()));
            *buf = &buf[bm_bytes..];
            let actual_mpn = read_unsigned_var_int_slice(buf)? as i32;
            self.max_point_value = if actual_mpn <= 0 {
                1.0
            } else {
                10f64.powi(actual_mpn)
            };
        } else if max_point_number <= 0 {
            self.max_point_value = 1.0;
        } else {
            self.max_point_value = 10f64.powi(max_point_number);
        }
        self.is_max_point_number_read = true;
        Ok(())
    }

    #[inline]
    fn current_divisor(&self) -> f64 {
        match &self.underflow_info {
            None => self.max_point_value,
            Some(bm) => {
                if self.position < bm.size() && bm.is_marked(self.position) {
                    self.max_point_value
                } else {
                    1.0
                }
            }
        }
    }

    #[inline]
    fn is_current_raw_bits(&self) -> bool {
        match &self.value_itself_overflow_info {
            None => false,
            Some(bm) => self.position < bm.size() && bm.is_marked(self.position),
        }
    }
}

impl<D: Decoder> Decoder for QuantizedFloatDecoder<D> {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        self.encoding_type
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        self.inner.has_next(buf)
    }

    fn read_f32(&mut self, buf: &mut &[u8]) -> Result<f32> {
        self.read_max_point_value(buf)?;
        let value = self.inner.read_i32(buf)?;
        if self.is_current_raw_bits() {
            self.position += 1;
            return Ok(f32::from_bits(value as u32));
        }
        let result = (value as f64) / self.current_divisor();
        self.position += 1;
        Ok(result as f32)
    }

    fn read_f64(&mut self, buf: &mut &[u8]) -> Result<f64> {
        self.read_max_point_value(buf)?;
        let value = self.inner.read_i64(buf)?;
        if self.is_current_raw_bits() {
            self.position += 1;
            return Ok(f64::from_bits(value as u64));
        }
        let result = (value as f64) / self.current_divisor();
        self.position += 1;
        Ok(result)
    }

    fn reset(&mut self) {
        self.inner.reset();
        self.is_max_point_number_read = false;
        self.underflow_info = None;
        self.value_itself_overflow_info = None;
        self.position = 0;
    }
}

pub type FloatRleEncoder = QuantizedFloatEncoder<IntRleEncoder>;
pub type DoubleRleEncoder = QuantizedFloatEncoder<LongRleEncoder>;
pub type FloatRleDecoder = QuantizedFloatDecoder<IntRleDecoder>;
pub type DoubleRleDecoder = QuantizedFloatDecoder<LongRleDecoder>;

impl FloatRleEncoder {
    pub fn with_default_precision() -> Self {
        Self::new(
            TSEncoding::Rle,
            IntRleEncoder::new(),
            TSFileConfig::default().float_precision,
        )
    }
}

impl DoubleRleEncoder {
    pub fn with_default_precision() -> Self {
        Self::new(
            TSEncoding::Rle,
            LongRleEncoder::new(),
            TSFileConfig::default().float_precision,
        )
    }
}

impl FloatRleDecoder {
    pub const fn new_rle() -> Self {
        Self::new(TSEncoding::Rle, IntRleDecoder::new())
    }
}

impl DoubleRleDecoder {
    pub const fn new_rle() -> Self {
        Self::new(TSEncoding::Rle, LongRleDecoder::new())
    }
}
