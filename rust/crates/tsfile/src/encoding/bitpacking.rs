// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/bitpacking/IntPacker.java#IntPacker
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/bitpacking/LongPacker.java#LongPacker

/// Number of values packed/unpacked per group in TsFile bit-packing.
pub const PACK_GROUP_SIZE: usize = 8;

/// Bit-packer for 8 `i32` values with a specified `width` (`0..=32`),
/// matching `org.apache.tsfile.encoding.bitpacking.IntPacker`.
#[derive(Debug, Clone, Copy)]
pub struct IntPacker {
    width: usize,
}

impl IntPacker {
    pub const fn new(width: usize) -> Self {
        Self { width }
    }

    pub fn set_width(&mut self, width: usize) {
        self.width = width;
    }

    #[inline]
    pub const fn width(&self) -> usize {
        self.width
    }

    /// Packs 8 `i32` values starting at `values[offset..offset + 8]` into `buf[..self.width]`.
    pub fn pack_8_values(&self, values: &[i32], offset: usize, buf: &mut [u8]) {
        let width = self.width;
        if width == 0 {
            return;
        }
        let mut buf_idx = 0usize;
        let mut value_idx = offset;
        let end_idx = offset + PACK_GROUP_SIZE;
        let mut left_bit = 0usize;

        while value_idx < end_idx {
            let mut buffer: u32 = 0;
            let mut left_size = 32usize;

            if left_bit > 0 {
                buffer |= (values[value_idx] as u32).wrapping_shl((32 - left_bit) as u32);
                left_size -= left_bit;
                left_bit = 0;
                value_idx += 1;
            }

            while left_size >= width && value_idx < end_idx {
                buffer |= (values[value_idx] as u32).wrapping_shl((left_size - width) as u32);
                left_size -= width;
                value_idx += 1;
            }

            if left_size > 0 && value_idx < end_idx {
                buffer |= (values[value_idx] as u32).wrapping_shr((width - left_size) as u32);
                left_bit = width - left_size;
            }

            for j in 0..4 {
                buf[buf_idx] = ((buffer >> ((3 - j) * 8)) & 0xFF) as u8;
                buf_idx += 1;
                if buf_idx >= width {
                    return;
                }
            }
        }
    }

    /// Unpacks 8 `i32` values from `buf[offset..offset + self.width]` into `values[..8]`.
    pub fn unpack_8_values(&self, buf: &[u8], offset: usize, values: &mut [i32]) {
        let width = self.width;
        if width == 0 {
            values[..PACK_GROUP_SIZE].fill(0);
            return;
        }
        let mut byte_idx = offset;
        let mut buffer: u64 = 0;
        let mut total_bits = 0usize;
        let mut value_idx = 0usize;

        while value_idx < PACK_GROUP_SIZE {
            while total_bits < width {
                let b = buf.get(byte_idx).copied().unwrap_or(0) as u64;
                buffer = (buffer << 8) | b;
                byte_idx += 1;
                total_bits += 8;
            }

            while total_bits >= width && value_idx < PACK_GROUP_SIZE {
                values[value_idx] = (buffer >> (total_bits - width)) as i32;
                value_idx += 1;
                total_bits -= width;
                buffer &= (1u64 << total_bits) - 1;
            }
        }
    }

    /// Unpacks all groups of 8 `i32` values from `buf[..length]` into `values`.
    pub fn unpack_all_values(&self, buf: &[u8], length: usize, values: &mut [i32]) {
        if self.width == 0 {
            values.fill(0);
            return;
        }
        let mut idx = 0usize;
        let mut k = 0usize;
        let mut tv = [0i32; PACK_GROUP_SIZE];
        while idx < length && k + PACK_GROUP_SIZE <= values.len() {
            self.unpack_8_values(buf, idx, &mut tv);
            values[k..k + PACK_GROUP_SIZE].copy_from_slice(&tv);
            idx += self.width;
            k += PACK_GROUP_SIZE;
        }
    }
}

/// Bit-packer for 8 `i64` values with a specified `width` (`0..=64`),
/// matching `org.apache.tsfile.encoding.bitpacking.LongPacker`.
#[derive(Debug, Clone, Copy)]
pub struct LongPacker {
    width: usize,
}

impl LongPacker {
    pub const fn new(width: usize) -> Self {
        Self { width }
    }

    pub fn set_width(&mut self, width: usize) {
        self.width = width;
    }

    #[inline]
    pub const fn width(&self) -> usize {
        self.width
    }

    /// Packs 8 `i64` values starting at `values[offset..offset + 8]` into `buf[..self.width]`.
    pub fn pack_8_values(&self, values: &[i64], offset: usize, buf: &mut [u8]) {
        let width = self.width;
        if width == 0 {
            return;
        }
        let mut buf_idx = 0usize;
        let mut value_idx = offset;
        let end_idx = offset + PACK_GROUP_SIZE;
        let mut left_bit = 0usize;

        while value_idx < end_idx {
            let mut buffer: u64 = 0;
            let mut left_size = 64usize;

            if left_bit > 0 {
                buffer |= (values[value_idx] as u64).wrapping_shl((64 - left_bit) as u32);
                left_size -= left_bit;
                left_bit = 0;
                value_idx += 1;
            }

            while left_size >= width && value_idx < end_idx {
                buffer |= (values[value_idx] as u64).wrapping_shl((left_size - width) as u32);
                left_size -= width;
                value_idx += 1;
            }

            if left_size > 0 && value_idx < end_idx {
                buffer |= (values[value_idx] as u64).wrapping_shr((width - left_size) as u32);
                left_bit = width - left_size;
            }

            for j in 0..8 {
                buf[buf_idx] = ((buffer >> ((7 - j) * 8)) & 0xFF) as u8;
                buf_idx += 1;
                if buf_idx >= width {
                    return;
                }
            }
        }
    }

    /// Unpacks 8 `i64` values from `buf[offset..offset + self.width]` into `values[..8]`.
    pub fn unpack_8_values(&self, buf: &[u8], offset: usize, values: &mut [i64]) {
        let width = self.width;
        if width == 0 {
            values[..PACK_GROUP_SIZE].fill(0);
            return;
        }
        let mut byte_idx = offset;
        let mut value_idx = 0usize;
        let mut left_bits = 8usize;
        let mut total_bits = 0usize;

        while value_idx < PACK_GROUP_SIZE {
            let mut acc: u64 = 0;
            while total_bits < width {
                let b = buf.get(byte_idx).copied().unwrap_or(0) as u64;
                let mask = (1u64 << left_bits) - 1;
                if width - total_bits >= left_bits {
                    acc = if left_bits == 64 { 0 } else { acc << left_bits };
                    acc |= mask & b;
                    total_bits += left_bits;
                    byte_idx += 1;
                    left_bits = 8;
                } else {
                    let t = width - total_bits;
                    acc = if t == 64 { 0 } else { acc << t };
                    acc |= (mask & b) >> (left_bits - t);
                    left_bits -= t;
                    total_bits += t;
                }
            }
            values[value_idx] = acc as i64;
            value_idx += 1;
            total_bits = 0;
        }
    }

    /// Unpacks all groups of 8 `i64` values from `buf[..length]` into `values`.
    pub fn unpack_all_values(&self, buf: &[u8], length: usize, values: &mut [i64]) {
        if self.width == 0 {
            values.fill(0);
            return;
        }
        let mut idx = 0usize;
        let mut k = 0usize;
        let mut tv = [0i64; PACK_GROUP_SIZE];
        while idx < length && k + PACK_GROUP_SIZE <= values.len() {
            self.unpack_8_values(buf, idx, &mut tv);
            values[k..k + PACK_GROUP_SIZE].copy_from_slice(&tv);
            idx += self.width;
            k += PACK_GROUP_SIZE;
        }
    }
}
