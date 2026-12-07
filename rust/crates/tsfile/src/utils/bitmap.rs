// Ported from:
// - rust/third_party/tsfile/java/common/src/main/java/org/apache/tsfile/utils/BitMap.java#BitMap
// - rust/third_party/tsfile/java/common/src/main/java/org/apache/tsfile/utils/BitMapArrayImpl.java#BitMapArrayImpl

use std::fmt;

use crate::error::{Result, TsFileError};

const BIT_UTIL: [u8; 8] = [1, 2, 4, 8, 16, 32, 64, 128];
const UNMARK_BIT_UTIL: [u8; 8] = [0xFE, 0xFD, 0xFB, 0xF7, 0xEF, 0xDF, 0xBF, 0x7F];

/// BitMap tracking null/marked positions (LSB-first per byte).
/// Note `size_of_bytes(size) == size / 8 + 1` unconditionally in TsFile (`BitMap.getSizeOfBytes`).
#[derive(Clone, Debug)]
pub struct BitMap {
    size: usize,
    bits: Vec<u8>,
}

impl BitMap {
    /// Matches `BitMap.getSizeOfBytes(int size)`: always `size / 8 + 1` even when `size` is a multiple of 8.
    #[inline]
    pub const fn size_of_bytes(size: usize) -> usize {
        size / 8 + 1
    }

    pub fn new(size: usize) -> Self {
        Self {
            size,
            bits: vec![0u8; Self::size_of_bytes(size)],
        }
    }

    pub fn from_bytes(size: usize, mut bits: Vec<u8>) -> Self {
        let required = Self::size_of_bytes(size);
        if bits.len() < required {
            bits.resize(required, 0);
        }
        Self { size, bits }
    }

    #[inline]
    pub const fn size(&self) -> usize {
        self.size
    }

    #[inline]
    pub fn byte_array(&self) -> &[u8] {
        &self.bits
    }

    pub fn truncated_byte_array(&self, size: usize) -> Vec<u8> {
        let len = Self::size_of_bytes(size);
        let mut out = vec![0u8; len];
        let copy_len = len.min(self.bits.len());
        out[..copy_len].copy_from_slice(&self.bits[..copy_len]);
        out
    }

    #[inline]
    pub fn is_marked(&self, position: usize) -> bool {
        (self.bits[position / 8] & BIT_UTIL[position % 8]) != 0
    }

    #[inline]
    pub fn mark(&mut self, position: usize) {
        self.bits[position / 8] |= BIT_UTIL[position % 8];
    }

    #[inline]
    pub fn unmark(&mut self, position: usize) {
        self.bits[position / 8] &= UNMARK_BIT_UTIL[position % 8];
    }

    pub fn mark_all(&mut self) {
        self.bits.fill(0xFF);
    }

    pub fn reset(&mut self) {
        self.bits.fill(0);
    }

    fn check_range(&self, start: usize, length: usize) -> Result<()> {
        if start.saturating_add(length) > self.size {
            return Err(TsFileError::InvalidArgument(format!(
                "bitmap range [{start}, {}) exceeds size {}",
                start.saturating_add(length),
                self.size
            )));
        }
        Ok(())
    }

    pub fn mark_range(&mut self, start_position: usize, length: usize) -> Result<()> {
        if length == 0 {
            return Ok(());
        }
        self.check_range(start_position, length)?;
        let bit_end = start_position + length - 1;
        let mut byte0 = start_position >> 3;
        let byte1 = bit_end >> 3;
        if byte0 == byte1 {
            let mask = (((1u32 << length) - 1) << (start_position & 7)) as u8;
            self.bits[byte0] |= mask;
            return Ok(());
        }
        self.bits[byte0] |= 0xFFu8 << (start_position & 7);
        byte0 += 1;
        while byte0 < byte1 {
            self.bits[byte0] = 0xFF;
            byte0 += 1;
        }
        self.bits[byte1] |= 0xFFu8 >> (7 - (bit_end & 7));
        Ok(())
    }

    pub fn unmark_range(&mut self, start_position: usize, length: usize) -> Result<()> {
        if length == 0 {
            return Ok(());
        }
        self.check_range(start_position, length)?;
        let bit_end = start_position + length - 1;
        let mut byte0 = start_position >> 3;
        let byte1 = bit_end >> 3;
        if byte0 == byte1 {
            let mask = !((((1u32 << length) - 1) << (start_position & 7)) as u8);
            self.bits[byte0] &= mask;
            return Ok(());
        }
        self.bits[byte0] &= !(0xFFu8 << (start_position & 7));
        byte0 += 1;
        while byte0 < byte1 {
            self.bits[byte0] = 0;
            byte0 += 1;
        }
        self.bits[byte1] &= !(0xFFu8 >> (7 - (bit_end & 7)));
        Ok(())
    }

    pub fn is_all_unmarked(&self) -> bool {
        self.is_all_unmarked_in_range(self.size)
    }

    pub fn is_all_unmarked_in_range(&self, range_size: usize) -> bool {
        if range_size == 0 {
            return true;
        }
        let full_bytes = range_size / 8;
        if self.bits[..full_bytes].iter().any(|&b| b != 0) {
            return false;
        }
        let rem = range_size % 8;
        if rem == 0 {
            return true;
        }
        let mask = (1u8 << rem) - 1;
        (self.bits[full_bytes] & mask) == 0
    }

    pub fn is_all_marked(&self) -> bool {
        if self.size == 0 {
            return true;
        }
        let full_bytes = self.size / 8;
        if self.bits[..full_bytes].iter().any(|&b| b != 0xFF) {
            return false;
        }
        let rem = self.size % 8;
        if rem == 0 {
            return true;
        }
        let mask = (1u8 << rem) - 1;
        (self.bits[full_bytes] & mask) == mask
    }

    pub fn is_range_any_marked(&self, start: usize, length: usize) -> Result<bool> {
        self.check_range(start, length)?;
        if length == 0 {
            return Ok(false);
        }
        let end = start + length;
        let first_byte = start >> 3;
        let last_byte = (end - 1) >> 3;
        if first_byte == last_byte {
            let mask = (((1u32 << length) - 1) << (start & 7)) as u8;
            return Ok((self.bits[first_byte] & mask) != 0);
        }
        let first_mask = 0xFFu8 << (start & 7);
        if (self.bits[first_byte] & first_mask) != 0 {
            return Ok(true);
        }
        if self.bits[(first_byte + 1)..last_byte]
            .iter()
            .any(|&b| b != 0)
        {
            return Ok(true);
        }
        let last_bit_count = end & 7;
        let last_mask = if last_bit_count == 0 {
            0xFF
        } else {
            (1u8 << last_bit_count) - 1
        };
        Ok((self.bits[last_byte] & last_mask) != 0)
    }

    pub fn is_range_all_marked(&self, start: usize, length: usize) -> Result<bool> {
        self.check_range(start, length)?;
        if length == 0 {
            return Ok(true);
        }
        let end = start + length;
        let first_byte = start >> 3;
        let last_byte = (end - 1) >> 3;
        if first_byte == last_byte {
            let mask = (((1u32 << length) - 1) << (start & 7)) as u8;
            return Ok((self.bits[first_byte] & mask) == mask);
        }
        let first_mask = 0xFFu8 << (start & 7);
        if (self.bits[first_byte] & first_mask) != first_mask {
            return Ok(false);
        }
        if self.bits[(first_byte + 1)..last_byte]
            .iter()
            .any(|&b| b != 0xFF)
        {
            return Ok(false);
        }
        let last_bit_count = end & 7;
        let last_mask = if last_bit_count == 0 {
            0xFF
        } else {
            (1u8 << last_bit_count) - 1
        };
        Ok((self.bits[last_byte] & last_mask) == last_mask)
    }

    pub fn is_range_none_marked(&self, start: usize, length: usize) -> Result<bool> {
        Ok(!self.is_range_any_marked(start, length)?)
    }

    pub fn copy_of_range(
        src: &Self,
        src_pos: usize,
        dest: &mut Self,
        dest_pos: usize,
        length: usize,
    ) -> Result<()> {
        src.check_range(src_pos, length)?;
        dest.check_range(dest_pos, length)?;
        for i in 0..length {
            if src.is_marked(src_pos + i) {
                dest.mark(dest_pos + i);
            } else {
                dest.unmark(dest_pos + i);
            }
        }
        Ok(())
    }

    pub fn region(&self, position_offset: usize, length: usize) -> Result<Self> {
        let mut out = Self::new(length);
        Self::copy_of_range(self, position_offset, &mut out, 0, length)?;
        Ok(out)
    }
}

impl PartialEq for BitMap {
    fn eq(&self, other: &Self) -> bool {
        if self.size != other.size {
            return false;
        }
        let full_bytes = self.size / 8;
        if self.bits[..full_bytes] != other.bits[..full_bytes] {
            return false;
        }
        let rem = self.size % 8;
        if rem == 0 {
            return true;
        }
        let mask = (1u8 << rem) - 1;
        (self.bits[full_bytes] & mask) == (other.bits[full_bytes] & mask)
    }
}

impl Eq for BitMap {}

impl fmt::Display for BitMap {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for i in 0..self.size {
            write!(f, "{}", if self.is_marked(i) { '1' } else { '0' })?;
        }
        Ok(())
    }
}
