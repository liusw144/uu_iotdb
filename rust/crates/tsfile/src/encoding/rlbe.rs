// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/RLBE.java#RLBE
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/IntRLBE.java#IntRLBE
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/LongRLBE.java#LongRLBE
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/FloatRLBE.java#FloatRLBE
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/DoubleRLBE.java#DoubleRLBE
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/IntRLBEDecoder.java#IntRLBEDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/LongRLBEDecoder.java#LongRLBEDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/FloatRLBEDecoder.java#FloatRLBEDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/DoubleRLBEDecoder.java#DoubleRLBEDecoder

use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::io::read_u8_slice;

pub const RLBE_BLOCK_DEFAULT_SIZE: usize = 10_000;

#[derive(Debug, Clone, Default)]
struct RlbeBitWriter {
    byte_buffer: u8,
    number_left_in_buffer: u32,
}

impl RlbeBitWriter {
    const fn new() -> Self {
        Self {
            byte_buffer: 0,
            number_left_in_buffer: 0,
        }
    }

    #[inline]
    fn write_bit(&mut self, b: bool, out: &mut Vec<u8>) {
        self.byte_buffer <<= 1;
        if b {
            self.byte_buffer |= 1;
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
        self.byte_buffer <<= 8 - self.number_left_in_buffer;
        out.push(self.byte_buffer);
        self.number_left_in_buffer = 0;
        self.byte_buffer = 0;
    }

    fn reset(&mut self) {
        self.byte_buffer = 0;
        self.number_left_in_buffer = 0;
    }
}

#[derive(Debug, Clone, Default)]
struct RlbeBitReader {
    byte_buffer: u8,
    number_left_in_buffer: u32,
}

impl RlbeBitReader {
    const fn new() -> Self {
        Self {
            byte_buffer: 0,
            number_left_in_buffer: 0,
        }
    }

    #[inline]
    fn read_bit(&mut self, buf: &mut &[u8]) -> Result<u32> {
        if self.number_left_in_buffer == 0 {
            self.byte_buffer = read_u8_slice(buf)?;
            self.number_left_in_buffer = 8;
        }
        let top = ((self.byte_buffer >> 7) & 1) as u32;
        self.byte_buffer <<= 1;
        self.number_left_in_buffer -= 1;
        Ok(top)
    }

    #[inline]
    fn clear_buffer(&mut self) {
        self.number_left_in_buffer = 0;
        self.byte_buffer = 0;
    }
}

#[inline]
fn cal_binary_len_i32(val: i32) -> u32 {
    if val == 0 {
        1
    } else {
        32 - (val as u32).leading_zeros()
    }
}

#[inline]
fn cal_binary_len_i64(val: i64) -> u32 {
    if val == 0 {
        1
    } else {
        64 - (val as u64).leading_zeros()
    }
}

/// Computes the reversed Fibonacci codeword for positive `val` (`1 <= val <= 10000`),
/// matching `IntRLBE.calcFibonacci` / `LongRLBE.calcFibonacci`.
fn calc_fibonacci(mut val: usize) -> u32 {
    // fib[0]=1, fib[1]=1, ..., fib[21]=17711 (> RLBE_BLOCK_DEFAULT_SIZE = 10000)
    let mut fib = [0usize; 24];
    fib[0] = 1;
    fib[1] = 1;
    let mut i = 2usize;
    while fib[i - 1] <= val {
        fib[i] = fib[i - 1] + fib[i - 2];
        i += 1;
    }
    i -= 1;
    let mut val_fib = 0u32;
    while val > 0 {
        while i >= 1 && fib[i] > val {
            i -= 1;
        }
        val_fib |= 1u32 << (i - 1);
        val -= fib[i];
    }
    val_fib
}

/// Run-Length-Binary-Encoding (`RLBE`) encoder for `INT32` and `DATE`
/// (`org.apache.tsfile.encoding.encoder.IntRLBE`).
#[derive(Debug, Clone)]
pub struct IntRlbeEncoder {
    block_size: usize,
    diff_value: Vec<i32>,
    length_code: Vec<u32>,
    leng_rle: Vec<usize>,
    previous_value: i32,
    write_index: isize,
    writer: RlbeBitWriter,
}

impl Default for IntRlbeEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntRlbeEncoder {
    pub const fn new() -> Self {
        Self {
            block_size: RLBE_BLOCK_DEFAULT_SIZE,
            diff_value: Vec::new(),
            length_code: Vec::new(),
            leng_rle: Vec::new(),
            previous_value: 0,
            write_index: -1,
            writer: RlbeBitWriter::new(),
        }
    }

    fn reset(&mut self) {
        self.write_index = -1;
        self.diff_value.clear();
        self.length_code.clear();
        self.leng_rle.clear();
        self.writer.reset();
    }

    pub(crate) fn encode_raw_i32(&mut self, value: i32, out: &mut Vec<u8>) {
        if self.write_index == -1 {
            self.write_index = 0;
            self.diff_value.push(value);
            self.length_code.push(cal_binary_len_i32(value));
            self.previous_value = value;
            return;
        }
        let diff = value.wrapping_sub(self.previous_value);
        self.write_index += 1;
        self.diff_value.push(diff);
        self.length_code.push(cal_binary_len_i32(diff));
        self.previous_value = value;
        if (self.write_index as usize) == self.block_size - 1 {
            self.flush_block(out);
        }
    }

    pub(crate) fn flush_block(&mut self, out: &mut Vec<u8>) {
        if self.write_index == -1 {
            return;
        }
        let count = (self.write_index + 1) as usize;

        // 1. Write 32-bit block count (`writewriteIndex`)
        for bit_idx in (0..32).rev() {
            let bit = ((count as i32) & (1i32 << bit_idx)) > 0;
            self.writer.write_bit(bit, out);
        }

        // 2. Compute RLE over `length_code`
        self.leng_rle.clear();
        self.leng_rle.resize(count, 0);
        let mut i = 0usize;
        while i < count {
            let mut j = i;
            let mut run = 0usize;
            while j < count && self.length_code[j] == self.length_code[i] {
                j += 1;
                run += 1;
            }
            self.leng_rle[i] = run;
            i = j;
        }

        // 3. Flush each run segment
        for seg_start in 0..count {
            let run = self.leng_rle[seg_start];
            if run == 0 {
                continue;
            }
            let lc = self.length_code[seg_start];
            for b in (0..6).rev() {
                self.writer.write_bit((lc & (1u32 << b)) != 0, out);
            }
            let fib = calc_fibonacci(run);
            let fib_len = cal_binary_len_i32(fib as i32);
            for b in 0..fib_len {
                self.writer.write_bit((fib & (1u32 << b)) != 0, out);
            }
            self.writer.write_bit(true, out);

            for idx in seg_start..(seg_start + run) {
                let d = self.diff_value[idx];
                let d_len = cal_binary_len_i32(d);
                for k in (0..d_len).rev() {
                    // Crucial Java compatibility (`IntRLBE.java:211`):
                    // `(d & (1i32 << k)) > 0` evaluates to `false` when `k == 31` (`1i32 << 31 == i32::MIN < 0`),
                    // paired with `IntRLBEDecoder.java:132` (`if (seglength == 32) readinttemp -= (1 << 31)`).
                    let bit = (d & (1i32 << k)) > 0;
                    self.writer.write_bit(bit, out);
                }
            }
        }

        self.writer.clear_buffer(out);
        self.reset();
    }
}

impl Encoder for IntRlbeEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
    }

    #[inline]
    fn encode_i32(&mut self, value: i32, out: &mut Vec<u8>) -> Result<()> {
        self.encode_raw_i32(value, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.flush_block(out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        16
    }

    fn max_byte_size(&self) -> usize {
        20 * self.block_size
    }
}

/// Run-Length-Binary-Encoding (`RLBE`) encoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.encoder.LongRLBE`).
#[derive(Debug, Clone)]
pub struct LongRlbeEncoder {
    block_size: usize,
    diff_value: Vec<i64>,
    length_code: Vec<u32>,
    leng_rle: Vec<usize>,
    previous_value: i64,
    write_index: isize,
    writer: RlbeBitWriter,
}

impl Default for LongRlbeEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongRlbeEncoder {
    pub const fn new() -> Self {
        Self {
            block_size: RLBE_BLOCK_DEFAULT_SIZE,
            diff_value: Vec::new(),
            length_code: Vec::new(),
            leng_rle: Vec::new(),
            previous_value: 0,
            write_index: -1,
            writer: RlbeBitWriter::new(),
        }
    }

    fn reset(&mut self) {
        self.write_index = -1;
        self.diff_value.clear();
        self.length_code.clear();
        self.leng_rle.clear();
        self.writer.reset();
    }

    pub(crate) fn encode_raw_i64(&mut self, value: i64, out: &mut Vec<u8>) {
        if self.write_index == -1 {
            self.write_index = 0;
            self.diff_value.push(value);
            self.length_code.push(cal_binary_len_i64(value));
            self.previous_value = value;
            return;
        }
        let diff = value.wrapping_sub(self.previous_value);
        self.write_index += 1;
        self.diff_value.push(diff);
        self.length_code.push(cal_binary_len_i64(diff));
        self.previous_value = value;
        if (self.write_index as usize) == self.block_size - 1 {
            self.flush_block(out);
        }
    }

    pub(crate) fn flush_block(&mut self, out: &mut Vec<u8>) {
        if self.write_index == -1 {
            return;
        }
        let count = (self.write_index + 1) as usize;

        for bit_idx in (0..32).rev() {
            let bit = ((count as i32) & (1i32 << bit_idx)) > 0;
            self.writer.write_bit(bit, out);
        }

        self.leng_rle.clear();
        self.leng_rle.resize(count, 0);
        let mut i = 0usize;
        while i < count {
            let mut j = i;
            let mut run = 0usize;
            while j < count && self.length_code[j] == self.length_code[i] {
                j += 1;
                run += 1;
            }
            self.leng_rle[i] = run;
            i = j;
        }

        for seg_start in 0..count {
            let run = self.leng_rle[seg_start];
            if run == 0 {
                continue;
            }
            let lc = self.length_code[seg_start];
            for b in (0..7).rev() {
                self.writer.write_bit((lc & (1u32 << b)) != 0, out);
            }
            let fib = calc_fibonacci(run);
            let fib_len = cal_binary_len_i32(fib as i32);
            for b in 0..fib_len {
                self.writer.write_bit((fib & (1u32 << b)) != 0, out);
            }
            self.writer.write_bit(true, out);

            for idx in seg_start..(seg_start + run) {
                let d = self.diff_value[idx];
                let d_len = cal_binary_len_i64(d);
                for k in (0..d_len).rev() {
                    // Crucial Java compatibility (`LongRLBE.java:207`):
                    // `(d & (1i64 << k)) > 0` evaluates to `false` when `k == 63` (`1i64 << 63 == i64::MIN < 0`),
                    // paired with `LongRLBEDecoder.java:133` (`if (seglength == 64) readlongtemp -= (1L << 63)`).
                    let bit = (d & (1i64 << k)) > 0;
                    self.writer.write_bit(bit, out);
                }
            }
        }

        self.writer.clear_buffer(out);
        self.reset();
    }
}

impl Encoder for LongRlbeEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
    }

    #[inline]
    fn encode_i64(&mut self, value: i64, out: &mut Vec<u8>) -> Result<()> {
        self.encode_raw_i64(value, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.flush_block(out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        32
    }

    fn max_byte_size(&self) -> usize {
        40 * self.block_size
    }
}

/// `RLBE` encoder for `FLOAT` (`org.apache.tsfile.encoding.encoder.FloatRLBE`).
#[derive(Debug, Clone, Default)]
pub struct FloatRlbeEncoder {
    inner: IntRlbeEncoder,
}

impl FloatRlbeEncoder {
    pub const fn new() -> Self {
        Self {
            inner: IntRlbeEncoder::new(),
        }
    }
}

impl Encoder for FloatRlbeEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
    }

    #[inline]
    fn encode_f32(&mut self, value: f32, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            0x7fc0_0000u32 as i32
        } else {
            value.to_bits() as i32
        };
        self.inner.encode_raw_i32(bits, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner.flush_block(out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }
}

/// `RLBE` encoder for `DOUBLE` (`org.apache.tsfile.encoding.encoder.DoubleRLBE`).
#[derive(Debug, Clone, Default)]
pub struct DoubleRlbeEncoder {
    inner: LongRlbeEncoder,
}

impl DoubleRlbeEncoder {
    pub const fn new() -> Self {
        Self {
            inner: LongRlbeEncoder::new(),
        }
    }
}

impl Encoder for DoubleRlbeEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
    }

    #[inline]
    fn encode_f64(&mut self, value: f64, out: &mut Vec<u8>) -> Result<()> {
        let bits = if value.is_nan() {
            0x7ff8_0000_0000_0000u64 as i64
        } else {
            value.to_bits() as i64
        };
        self.inner.encode_raw_i64(bits, out);
        Ok(())
    }

    #[inline]
    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.inner.flush_block(out);
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        self.inner.one_item_max_size()
    }
}

/// `RLBE` decoder for `INT32` and `DATE` (`org.apache.tsfile.encoding.decoder.IntRLBEDecoder`).
#[derive(Debug, Clone, Default)]
pub struct IntRlbeDecoder {
    data: Vec<i32>,
    read_index: usize,
    reader: RlbeBitReader,
}

impl IntRlbeDecoder {
    pub const fn new() -> Self {
        Self {
            data: Vec::new(),
            read_index: 0,
            reader: RlbeBitReader::new(),
        }
    }

    fn read_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.data.clear();
        self.read_index = 0;
        self.reader.clear_buffer();

        let mut block_size_i32 = 0i32;
        for i in (0..32).rev() {
            if self.reader.read_bit(buf)? == 1 {
                block_size_i32 |= 1i32 << i;
            }
        }
        if block_size_i32 <= 0 || (block_size_i32 as usize) > RLBE_BLOCK_DEFAULT_SIZE {
            return Err(TsFileError::Corrupted(format!(
                "Invalid RLBE block size: {block_size_i32}"
            )));
        }
        let block_size = block_size_i32 as usize;
        self.data.reserve(block_size);

        let mut fib = [0usize; 28];
        fib[0] = 1;
        fib[1] = 1;

        while self.data.len() < block_size {
            let mut seg_len = 0u32;
            for j in (0..6).rev() {
                seg_len |= self.reader.read_bit(buf)? << j;
            }
            if !(1..=32).contains(&seg_len) {
                return Err(TsFileError::Corrupted(format!(
                    "Invalid RLBE segment length: {seg_len}"
                )));
            }

            let mut run_len = 0usize;
            let mut now = self.reader.read_bit(buf)?;
            let mut next = self.reader.read_bit(buf)?;
            let mut j = 1usize;
            loop {
                if j >= fib.len() {
                    return Err(TsFileError::Corrupted(
                        "Invalid RLBE Fibonacci run length".to_string(),
                    ));
                }
                if j > 1 {
                    fib[j] = fib[j - 1].saturating_add(fib[j - 2]);
                }
                if now == 1 {
                    let candidate = run_len.saturating_add(fib[j]);
                    if candidate == 0 || candidate > block_size - self.data.len() {
                        return Err(TsFileError::Corrupted(format!(
                            "Invalid RLBE run length: {candidate}"
                        )));
                    }
                    run_len = candidate;
                }
                if now == 1 && next == 1 {
                    break;
                }
                j += 1;
                now = next;
                next = self.reader.read_bit(buf)?;
            }

            for _ in 0..run_len {
                let mut temp: i32 = 0;
                for k in (0..seg_len).rev() {
                    let b = self.reader.read_bit(buf)? as i32;
                    temp = temp.wrapping_add(b << k);
                }
                if seg_len == 32 {
                    temp = temp.wrapping_sub(1i32 << 31);
                }
                if let Some(&prev) = self.data.last() {
                    self.data.push(prev.wrapping_add(temp));
                } else {
                    self.data.push(temp);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn read_raw_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        if self.read_index >= self.data.len() {
            self.read_block(buf)?;
        }
        let val = self.data[self.read_index];
        self.read_index += 1;
        Ok(val)
    }
}

impl Decoder for IntRlbeDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(!buf.is_empty() || self.read_index < self.data.len())
    }

    #[inline]
    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        self.read_raw_i32(buf)
    }

    fn reset(&mut self) {
        self.data.clear();
        self.read_index = 0;
        self.reader.clear_buffer();
    }
}

/// `RLBE` decoder for `INT64` and `TIMESTAMP` (`org.apache.tsfile.encoding.decoder.LongRLBEDecoder`).
#[derive(Debug, Clone, Default)]
pub struct LongRlbeDecoder {
    data: Vec<i64>,
    read_index: usize,
    reader: RlbeBitReader,
}

impl LongRlbeDecoder {
    pub const fn new() -> Self {
        Self {
            data: Vec::new(),
            read_index: 0,
            reader: RlbeBitReader::new(),
        }
    }

    fn read_block(&mut self, buf: &mut &[u8]) -> Result<()> {
        self.data.clear();
        self.read_index = 0;
        self.reader.clear_buffer();

        let mut block_size_i32 = 0i32;
        for i in (0..32).rev() {
            if self.reader.read_bit(buf)? == 1 {
                block_size_i32 |= 1i32 << i;
            }
        }
        if block_size_i32 <= 0 || (block_size_i32 as usize) > RLBE_BLOCK_DEFAULT_SIZE {
            return Err(TsFileError::Corrupted(format!(
                "Invalid RLBE block size: {block_size_i32}"
            )));
        }
        let block_size = block_size_i32 as usize;
        self.data.reserve(block_size);

        let mut fib = [0usize; 28];
        fib[0] = 1;
        fib[1] = 1;

        while self.data.len() < block_size {
            let mut seg_len = 0u32;
            for j in (0..7).rev() {
                seg_len |= self.reader.read_bit(buf)? << j;
            }
            if !(1..=64).contains(&seg_len) {
                return Err(TsFileError::Corrupted(format!(
                    "Invalid RLBE segment length: {seg_len}"
                )));
            }

            let mut run_len = 0usize;
            let mut now = self.reader.read_bit(buf)?;
            let mut next = self.reader.read_bit(buf)?;
            let mut j = 1usize;
            loop {
                if j >= fib.len() {
                    return Err(TsFileError::Corrupted(
                        "Invalid RLBE Fibonacci run length".to_string(),
                    ));
                }
                if j > 1 {
                    fib[j] = fib[j - 1].saturating_add(fib[j - 2]);
                }
                if now == 1 {
                    let candidate = run_len.saturating_add(fib[j]);
                    if candidate == 0 || candidate > block_size - self.data.len() {
                        return Err(TsFileError::Corrupted(format!(
                            "Invalid RLBE run length: {candidate}"
                        )));
                    }
                    run_len = candidate;
                }
                if now == 1 && next == 1 {
                    break;
                }
                j += 1;
                now = next;
                next = self.reader.read_bit(buf)?;
            }

            for _ in 0..run_len {
                let mut temp: i64 = 0;
                for k in (0..seg_len).rev() {
                    let b = self.reader.read_bit(buf)? as i64;
                    temp = temp.wrapping_add(b << k);
                }
                if seg_len == 64 {
                    temp = temp.wrapping_sub(1i64 << 63);
                }
                if let Some(&prev) = self.data.last() {
                    self.data.push(prev.wrapping_add(temp));
                } else {
                    self.data.push(temp);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn read_raw_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        if self.read_index >= self.data.len() {
            self.read_block(buf)?;
        }
        let val = self.data[self.read_index];
        self.read_index += 1;
        Ok(val)
    }
}

impl Decoder for LongRlbeDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(!buf.is_empty() || self.read_index < self.data.len())
    }

    #[inline]
    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        self.read_raw_i64(buf)
    }

    fn reset(&mut self) {
        self.data.clear();
        self.read_index = 0;
        self.reader.clear_buffer();
    }
}

/// `RLBE` decoder for `FLOAT` (`org.apache.tsfile.encoding.decoder.FloatRLBEDecoder`).
#[derive(Debug, Clone, Default)]
pub struct FloatRlbeDecoder {
    inner: IntRlbeDecoder,
}

impl FloatRlbeDecoder {
    pub const fn new() -> Self {
        Self {
            inner: IntRlbeDecoder::new(),
        }
    }
}

impl Decoder for FloatRlbeDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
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

/// `RLBE` decoder for `DOUBLE` (`org.apache.tsfile.encoding.decoder.DoubleRLBEDecoder`).
#[derive(Debug, Clone, Default)]
pub struct DoubleRlbeDecoder {
    inner: LongRlbeDecoder,
}

impl DoubleRlbeDecoder {
    pub const fn new() -> Self {
        Self {
            inner: LongRlbeDecoder::new(),
        }
    }
}

impl Decoder for DoubleRlbeDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rlbe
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
