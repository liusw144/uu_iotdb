// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/RleEncoder.java#RleEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/IntRleEncoder.java#IntRleEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/LongRleEncoder.java#LongRleEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/RleDecoder.java#RleDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/IntRleDecoder.java#IntRleDecoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/LongRleDecoder.java#LongRleDecoder

use crate::config::TSFileConfig;
use crate::encoding::bitpacking::{IntPacker, LongPacker};
use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::io::read_u8_slice;
use crate::utils::varint::{
    int_max_bit_width, long_max_bit_width, put_unsigned_var_int,
    read_int_little_endian_padded_on_bit_width, read_long_little_endian_padded_on_bit_width,
    read_unsigned_var_int_slice, write_int_little_endian_padded_on_bit_width,
    write_long_little_endian_padded_on_bit_width,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RleMode {
    Rle,
    BitPacked,
}

/// Hybrid RLE + bit-packing encoder for `INT32`, `DATE`, and `BOOLEAN`
/// (`org.apache.tsfile.encoding.encoder.IntRleEncoder`).
#[derive(Debug, Clone)]
pub struct IntRleEncoder {
    values: Vec<i32>,
    bit_width: usize,
    repeat_count: usize,
    bit_packed_group_count: usize,
    num_buffered_values: usize,
    bytes_buffer: Vec<Vec<u8>>,
    is_bit_pack_run: bool,
    pre_value: i32,
    buffered_values: [i32; TSFileConfig::RLE_MIN_REPEATED_NUM],
    is_bit_width_saved: bool,
    byte_cache: Vec<u8>,
    packer: IntPacker,
}

impl Default for IntRleEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntRleEncoder {
    pub const fn new() -> Self {
        Self {
            values: Vec::new(),
            bit_width: 0,
            repeat_count: 0,
            bit_packed_group_count: 0,
            num_buffered_values: 0,
            bytes_buffer: Vec::new(),
            is_bit_pack_run: false,
            pre_value: 0,
            buffered_values: [0; TSFileConfig::RLE_MIN_REPEATED_NUM],
            is_bit_width_saved: false,
            byte_cache: Vec::new(),
            packer: IntPacker::new(0),
        }
    }

    fn reset(&mut self) {
        self.num_buffered_values = 0;
        self.repeat_count = 0;
        self.bit_packed_group_count = 0;
        self.bytes_buffer.clear();
        self.is_bit_pack_run = false;
        self.is_bit_width_saved = false;
        self.byte_cache.clear();
        self.values.clear();
        self.pre_value = 0;
        self.buffered_values = [0; TSFileConfig::RLE_MIN_REPEATED_NUM];
    }

    fn encode_value(&mut self, value: i32) -> Result<()> {
        if !self.is_bit_width_saved {
            self.byte_cache.push(self.bit_width as u8);
            self.is_bit_width_saved = true;
        }
        if value == self.pre_value {
            self.repeat_count += 1;
            if self.repeat_count >= TSFileConfig::RLE_MIN_REPEATED_NUM
                && self.repeat_count <= TSFileConfig::RLE_MAX_REPEATED_NUM
            {
                return Ok(());
            } else if self.repeat_count == TSFileConfig::RLE_MAX_REPEATED_NUM + 1 {
                self.repeat_count = TSFileConfig::RLE_MAX_REPEATED_NUM;
                self.write_rle_run()?;
                self.repeat_count = 1;
                self.pre_value = value;
            }
        } else {
            if self.repeat_count >= TSFileConfig::RLE_MIN_REPEATED_NUM {
                self.write_rle_run()?;
            }
            self.repeat_count = 1;
            self.pre_value = value;
        }
        self.buffered_values[self.num_buffered_values] = value;
        self.num_buffered_values += 1;
        if self.num_buffered_values == TSFileConfig::RLE_MIN_REPEATED_NUM {
            self.write_or_append_bit_packed_run();
        }
        Ok(())
    }

    fn write_rle_run(&mut self) -> Result<()> {
        self.end_previous_bit_packed_run(TSFileConfig::RLE_MIN_REPEATED_NUM);
        put_unsigned_var_int((self.repeat_count << 1) as u32, &mut self.byte_cache);
        write_int_little_endian_padded_on_bit_width(
            self.pre_value,
            &mut self.byte_cache,
            self.bit_width as u32,
        )?;
        self.repeat_count = 0;
        self.num_buffered_values = 0;
        Ok(())
    }

    fn clear_buffer(&mut self) {
        for i in self.num_buffered_values..TSFileConfig::RLE_MIN_REPEATED_NUM {
            self.buffered_values[i] = 0;
        }
    }

    fn convert_buffer(&mut self) {
        let mut bytes = vec![0u8; self.bit_width];
        self.packer
            .pack_8_values(&self.buffered_values, 0, &mut bytes);
        self.bytes_buffer.push(bytes);
    }

    fn write_or_append_bit_packed_run(&mut self) {
        if self.bit_packed_group_count >= TSFileConfig::RLE_MAX_BIT_PACKED_NUM {
            self.end_previous_bit_packed_run(TSFileConfig::RLE_MIN_REPEATED_NUM);
        }
        if !self.is_bit_pack_run {
            self.is_bit_pack_run = true;
        }
        self.convert_buffer();
        self.num_buffered_values = 0;
        self.repeat_count = 0;
        self.bit_packed_group_count += 1;
    }

    fn end_previous_bit_packed_run(&mut self, last_bit_packed_num: usize) {
        if !self.is_bit_pack_run {
            return;
        }
        let bit_pack_header = ((self.bit_packed_group_count << 1) | 1) as u8;
        self.byte_cache.push(bit_pack_header);
        self.byte_cache.push(last_bit_packed_num as u8);
        for bytes in &self.bytes_buffer {
            self.byte_cache.extend_from_slice(bytes);
        }
        self.bytes_buffer.clear();
        self.is_bit_pack_run = false;
        self.bit_packed_group_count = 0;
    }
}

impl Encoder for IntRleEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rle
    }

    #[inline]
    fn encode_bool(&mut self, value: bool, _out: &mut Vec<u8>) -> Result<()> {
        self.values.push(if value { 1 } else { 0 });
        Ok(())
    }

    #[inline]
    fn encode_i32(&mut self, value: i32, _out: &mut Vec<u8>) -> Result<()> {
        self.values.push(value);
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.bit_width = int_max_bit_width(&self.values) as usize;
        self.packer = IntPacker::new(self.bit_width);
        let vals = std::mem::take(&mut self.values);
        for v in vals {
            self.encode_value(v)?;
        }

        let last_bit_packed_num = self.num_buffered_values;
        if self.repeat_count >= TSFileConfig::RLE_MIN_REPEATED_NUM {
            self.write_rle_run()?;
        } else if self.num_buffered_values > 0 {
            self.clear_buffer();
            self.write_or_append_bit_packed_run();
            self.end_previous_bit_packed_run(last_bit_packed_num);
        } else {
            self.end_previous_bit_packed_run(TSFileConfig::RLE_MIN_REPEATED_NUM);
        }
        put_unsigned_var_int(self.byte_cache.len() as u32, out);
        out.extend_from_slice(&self.byte_cache);
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        45
    }

    fn max_byte_size(&self) -> usize {
        let group_num = (self.values.len() / 8 + 1) / 63 + 1;
        8 + group_num * 5 + self.values.len() * 4
    }
}

/// Hybrid RLE + bit-packing encoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.encoder.LongRleEncoder`).
#[derive(Debug, Clone)]
pub struct LongRleEncoder {
    values: Vec<i64>,
    bit_width: usize,
    repeat_count: usize,
    bit_packed_group_count: usize,
    num_buffered_values: usize,
    bytes_buffer: Vec<Vec<u8>>,
    is_bit_pack_run: bool,
    pre_value: i64,
    buffered_values: [i64; TSFileConfig::RLE_MIN_REPEATED_NUM],
    is_bit_width_saved: bool,
    byte_cache: Vec<u8>,
    packer: LongPacker,
}

impl Default for LongRleEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongRleEncoder {
    pub const fn new() -> Self {
        Self {
            values: Vec::new(),
            bit_width: 0,
            repeat_count: 0,
            bit_packed_group_count: 0,
            num_buffered_values: 0,
            bytes_buffer: Vec::new(),
            is_bit_pack_run: false,
            pre_value: 0,
            buffered_values: [0; TSFileConfig::RLE_MIN_REPEATED_NUM],
            is_bit_width_saved: false,
            byte_cache: Vec::new(),
            packer: LongPacker::new(0),
        }
    }

    fn reset(&mut self) {
        self.num_buffered_values = 0;
        self.repeat_count = 0;
        self.bit_packed_group_count = 0;
        self.bytes_buffer.clear();
        self.is_bit_pack_run = false;
        self.is_bit_width_saved = false;
        self.byte_cache.clear();
        self.values.clear();
        self.pre_value = 0;
        self.buffered_values = [0; TSFileConfig::RLE_MIN_REPEATED_NUM];
    }

    fn encode_value(&mut self, value: i64) -> Result<()> {
        if !self.is_bit_width_saved {
            self.byte_cache.push(self.bit_width as u8);
            self.is_bit_width_saved = true;
        }
        if value == self.pre_value {
            self.repeat_count += 1;
            if self.repeat_count >= TSFileConfig::RLE_MIN_REPEATED_NUM
                && self.repeat_count <= TSFileConfig::RLE_MAX_REPEATED_NUM
            {
                return Ok(());
            } else if self.repeat_count == TSFileConfig::RLE_MAX_REPEATED_NUM + 1 {
                self.repeat_count = TSFileConfig::RLE_MAX_REPEATED_NUM;
                self.write_rle_run()?;
                self.repeat_count = 1;
                self.pre_value = value;
            }
        } else {
            if self.repeat_count >= TSFileConfig::RLE_MIN_REPEATED_NUM {
                self.write_rle_run()?;
            }
            self.repeat_count = 1;
            self.pre_value = value;
        }
        self.buffered_values[self.num_buffered_values] = value;
        self.num_buffered_values += 1;
        if self.num_buffered_values == TSFileConfig::RLE_MIN_REPEATED_NUM {
            self.write_or_append_bit_packed_run();
        }
        Ok(())
    }

    fn write_rle_run(&mut self) -> Result<()> {
        self.end_previous_bit_packed_run(TSFileConfig::RLE_MIN_REPEATED_NUM);
        put_unsigned_var_int((self.repeat_count << 1) as u32, &mut self.byte_cache);
        write_long_little_endian_padded_on_bit_width(
            self.pre_value,
            &mut self.byte_cache,
            self.bit_width as u32,
        )?;
        self.repeat_count = 0;
        self.num_buffered_values = 0;
        Ok(())
    }

    fn clear_buffer(&mut self) {
        for i in self.num_buffered_values..TSFileConfig::RLE_MIN_REPEATED_NUM {
            self.buffered_values[i] = 0;
        }
    }

    fn convert_buffer(&mut self) {
        let mut bytes = vec![0u8; self.bit_width];
        self.packer
            .pack_8_values(&self.buffered_values, 0, &mut bytes);
        self.bytes_buffer.push(bytes);
    }

    fn write_or_append_bit_packed_run(&mut self) {
        if self.bit_packed_group_count >= TSFileConfig::RLE_MAX_BIT_PACKED_NUM {
            self.end_previous_bit_packed_run(TSFileConfig::RLE_MIN_REPEATED_NUM);
        }
        if !self.is_bit_pack_run {
            self.is_bit_pack_run = true;
        }
        self.convert_buffer();
        self.num_buffered_values = 0;
        self.repeat_count = 0;
        self.bit_packed_group_count += 1;
    }

    fn end_previous_bit_packed_run(&mut self, last_bit_packed_num: usize) {
        if !self.is_bit_pack_run {
            return;
        }
        let bit_pack_header = ((self.bit_packed_group_count << 1) | 1) as u8;
        self.byte_cache.push(bit_pack_header);
        self.byte_cache.push(last_bit_packed_num as u8);
        for bytes in &self.bytes_buffer {
            self.byte_cache.extend_from_slice(bytes);
        }
        self.bytes_buffer.clear();
        self.is_bit_pack_run = false;
        self.bit_packed_group_count = 0;
    }
}

impl Encoder for LongRleEncoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rle
    }

    #[inline]
    fn encode_i64(&mut self, value: i64, _out: &mut Vec<u8>) -> Result<()> {
        self.values.push(value);
        Ok(())
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
        self.bit_width = long_max_bit_width(&self.values) as usize;
        self.packer = LongPacker::new(self.bit_width);
        let vals = std::mem::take(&mut self.values);
        for v in vals {
            self.encode_value(v)?;
        }

        let last_bit_packed_num = self.num_buffered_values;
        if self.repeat_count >= TSFileConfig::RLE_MIN_REPEATED_NUM {
            self.write_rle_run()?;
        } else if self.num_buffered_values > 0 {
            self.clear_buffer();
            self.write_or_append_bit_packed_run();
            self.end_previous_bit_packed_run(last_bit_packed_num);
        } else {
            self.end_previous_bit_packed_run(TSFileConfig::RLE_MIN_REPEATED_NUM);
        }
        put_unsigned_var_int(self.byte_cache.len() as u32, out);
        out.extend_from_slice(&self.byte_cache);
        self.reset();
        Ok(())
    }

    fn one_item_max_size(&self) -> usize {
        77
    }

    fn max_byte_size(&self) -> usize {
        let group_num = (self.values.len() / 8 + 1) / 63 + 1;
        8 + group_num * 5 + self.values.len() * 8
    }
}

/// Hybrid RLE + bit-packing decoder for `INT32`, `DATE`, and `BOOLEAN`
/// (`org.apache.tsfile.encoding.decoder.IntRleDecoder`).
#[derive(Debug, Clone)]
pub struct IntRleDecoder {
    mode: RleMode,
    bit_width: usize,
    current_count: usize,
    is_length_and_bit_width_read: bool,
    byte_cache: Vec<u8>,
    cache_pos: usize,
    bit_packing_num: usize,
    current_value: i32,
    current_buffer: Vec<i32>,
    packer: IntPacker,
}

impl Default for IntRleDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl IntRleDecoder {
    pub const fn new() -> Self {
        Self {
            mode: RleMode::Rle,
            bit_width: 0,
            current_count: 0,
            is_length_and_bit_width_read: false,
            byte_cache: Vec::new(),
            cache_pos: 0,
            bit_packing_num: 0,
            current_value: 0,
            current_buffer: Vec::new(),
            packer: IntPacker::new(0),
        }
    }

    fn has_next_package(&self) -> bool {
        self.current_count > 0 || self.cache_pos < self.byte_cache.len()
    }

    fn read_length_and_bit_width(&mut self, buf: &mut &[u8]) -> Result<()> {
        let length = read_unsigned_var_int_slice(buf)? as usize;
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
        self.is_length_and_bit_width_read = true;

        let mut cache_slice = &self.byte_cache[self.cache_pos..];
        let bw = read_u8_slice(&mut cache_slice)? as usize;
        self.cache_pos = self.byte_cache.len() - cache_slice.len();
        if bw > 32 {
            return Err(TsFileError::Corrupted(format!(
                "invalid IntRleDecoder bit_width: {bw}"
            )));
        }
        self.bit_width = bw;
        self.packer = IntPacker::new(bw);
        Ok(())
    }

    fn read_next(&mut self) -> Result<()> {
        let mut cache_slice = &self.byte_cache[self.cache_pos..];
        let header = read_unsigned_var_int_slice(&mut cache_slice)?;
        self.mode = if (header & 1) == 0 {
            RleMode::Rle
        } else {
            RleMode::BitPacked
        };
        match self.mode {
            RleMode::Rle => {
                self.current_count = (header >> 1) as usize;
                self.current_value = read_int_little_endian_padded_on_bit_width(
                    &mut cache_slice,
                    self.bit_width as u32,
                )?;
                self.cache_pos = self.byte_cache.len() - cache_slice.len();
            }
            RleMode::BitPacked => {
                let bit_packed_group_count = (header >> 1) as usize;
                let last_bit_packed_num = read_u8_slice(&mut cache_slice)? as usize;
                if bit_packed_group_count == 0 {
                    return Err(TsFileError::Corrupted(
                        "IntRleDecoder bit_packed_group_count == 0".to_string(),
                    ));
                }
                self.current_count = (bit_packed_group_count - 1)
                    * TSFileConfig::RLE_MIN_REPEATED_NUM
                    + last_bit_packed_num;
                self.bit_packing_num = self.current_count;

                let total_slots = bit_packed_group_count * TSFileConfig::RLE_MIN_REPEATED_NUM;
                self.current_buffer.clear();
                self.current_buffer.resize(total_slots, 0);
                let bytes_to_read =
                    (bit_packed_group_count * self.bit_width).min(cache_slice.len());
                self.packer.unpack_all_values(
                    &cache_slice[..bytes_to_read],
                    bytes_to_read,
                    &mut self.current_buffer,
                );
                cache_slice = &cache_slice[bytes_to_read..];
                self.cache_pos = self.byte_cache.len() - cache_slice.len();
            }
        }
        Ok(())
    }
}

impl Decoder for IntRleDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rle
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.current_count > 0 || !buf.is_empty() || self.has_next_package())
    }

    #[inline]
    fn read_bool(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.read_i32(buf)? != 0)
    }

    fn read_i32(&mut self, buf: &mut &[u8]) -> Result<i32> {
        if !self.is_length_and_bit_width_read {
            self.read_length_and_bit_width(buf)?;
        }
        if self.current_count == 0 {
            self.read_next()?;
        }
        if self.current_count == 0 {
            return Err(TsFileError::Corrupted(
                "IntRleDecoder encountered empty run (count == 0)".to_string(),
            ));
        }
        self.current_count -= 1;
        let result = match self.mode {
            RleMode::Rle => self.current_value,
            RleMode::BitPacked => {
                let idx = self.bit_packing_num - self.current_count - 1;
                *self.current_buffer.get(idx).ok_or_else(|| {
                    TsFileError::Corrupted(format!(
                        "IntRleDecoder bit-pack index {idx} out of bounds ({})",
                        self.current_buffer.len()
                    ))
                })?
            }
        };
        if !self.has_next_package() {
            self.is_length_and_bit_width_read = false;
        }
        Ok(result)
    }

    fn reset(&mut self) {
        self.current_count = 0;
        self.is_length_and_bit_width_read = false;
        self.bit_packing_num = 0;
        self.byte_cache.clear();
        self.cache_pos = 0;
    }
}

/// Hybrid RLE + bit-packing decoder for `INT64` and `TIMESTAMP`
/// (`org.apache.tsfile.encoding.decoder.LongRleDecoder`).
#[derive(Debug, Clone)]
pub struct LongRleDecoder {
    mode: RleMode,
    bit_width: usize,
    current_count: usize,
    is_length_and_bit_width_read: bool,
    byte_cache: Vec<u8>,
    cache_pos: usize,
    bit_packing_num: usize,
    current_value: i64,
    current_buffer: Vec<i64>,
    packer: LongPacker,
}

impl Default for LongRleDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl LongRleDecoder {
    pub const fn new() -> Self {
        Self {
            mode: RleMode::Rle,
            bit_width: 0,
            current_count: 0,
            is_length_and_bit_width_read: false,
            byte_cache: Vec::new(),
            cache_pos: 0,
            bit_packing_num: 0,
            current_value: 0,
            current_buffer: Vec::new(),
            packer: LongPacker::new(0),
        }
    }

    fn has_next_package(&self) -> bool {
        self.current_count > 0 || self.cache_pos < self.byte_cache.len()
    }

    fn read_length_and_bit_width(&mut self, buf: &mut &[u8]) -> Result<()> {
        let length = read_unsigned_var_int_slice(buf)? as usize;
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
        self.is_length_and_bit_width_read = true;

        let mut cache_slice = &self.byte_cache[self.cache_pos..];
        let bw = read_u8_slice(&mut cache_slice)? as usize;
        self.cache_pos = self.byte_cache.len() - cache_slice.len();
        if bw > 64 {
            return Err(TsFileError::Corrupted(format!(
                "invalid LongRleDecoder bit_width: {bw}"
            )));
        }
        self.bit_width = bw;
        self.packer = LongPacker::new(bw);
        Ok(())
    }

    fn read_next(&mut self) -> Result<()> {
        let mut cache_slice = &self.byte_cache[self.cache_pos..];
        let header = read_unsigned_var_int_slice(&mut cache_slice)?;
        self.mode = if (header & 1) == 0 {
            RleMode::Rle
        } else {
            RleMode::BitPacked
        };
        match self.mode {
            RleMode::Rle => {
                self.current_count = (header >> 1) as usize;
                self.current_value = read_long_little_endian_padded_on_bit_width(
                    &mut cache_slice,
                    self.bit_width as u32,
                )?;
                self.cache_pos = self.byte_cache.len() - cache_slice.len();
            }
            RleMode::BitPacked => {
                let bit_packed_group_count = (header >> 1) as usize;
                let last_bit_packed_num = read_u8_slice(&mut cache_slice)? as usize;
                if bit_packed_group_count == 0 {
                    return Err(TsFileError::Corrupted(
                        "LongRleDecoder bit_packed_group_count == 0".to_string(),
                    ));
                }
                self.current_count = (bit_packed_group_count - 1)
                    * TSFileConfig::RLE_MIN_REPEATED_NUM
                    + last_bit_packed_num;
                self.bit_packing_num = self.current_count;

                let total_slots = bit_packed_group_count * TSFileConfig::RLE_MIN_REPEATED_NUM;
                self.current_buffer.clear();
                self.current_buffer.resize(total_slots, 0);
                let bytes_to_read =
                    (bit_packed_group_count * self.bit_width).min(cache_slice.len());
                self.packer.unpack_all_values(
                    &cache_slice[..bytes_to_read],
                    bytes_to_read,
                    &mut self.current_buffer,
                );
                cache_slice = &cache_slice[bytes_to_read..];
                self.cache_pos = self.byte_cache.len() - cache_slice.len();
            }
        }
        Ok(())
    }
}

impl Decoder for LongRleDecoder {
    #[inline]
    fn encoding_type(&self) -> TSEncoding {
        TSEncoding::Rle
    }

    #[inline]
    fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
        Ok(self.current_count > 0 || !buf.is_empty() || self.has_next_package())
    }

    fn read_i64(&mut self, buf: &mut &[u8]) -> Result<i64> {
        if !self.is_length_and_bit_width_read {
            self.read_length_and_bit_width(buf)?;
        }
        if self.current_count == 0 {
            self.read_next()?;
        }
        if self.current_count == 0 {
            return Err(TsFileError::Corrupted(
                "LongRleDecoder encountered empty run (count == 0)".to_string(),
            ));
        }
        self.current_count -= 1;
        let result = match self.mode {
            RleMode::Rle => self.current_value,
            RleMode::BitPacked => {
                let idx = self.bit_packing_num - self.current_count - 1;
                *self.current_buffer.get(idx).ok_or_else(|| {
                    TsFileError::Corrupted(format!(
                        "LongRleDecoder bit-pack index {idx} out of bounds ({})",
                        self.current_buffer.len()
                    ))
                })?
            }
        };
        if !self.has_next_package() {
            self.is_length_and_bit_width_read = false;
        }
        Ok(result)
    }

    fn reset(&mut self) {
        self.current_count = 0;
        self.is_length_and_bit_width_read = false;
        self.bit_packing_num = 0;
        self.byte_cache.clear();
        self.cache_pos = 0;
    }
}
