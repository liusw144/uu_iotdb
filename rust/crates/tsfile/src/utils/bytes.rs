// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/BytesUtils.java#BytesUtils

use crate::error::{Result, TsFileError};

#[inline]
pub const fn int_to_bytes(v: i32) -> [u8; 4] {
    v.to_be_bytes()
}

#[inline]
pub fn bytes_to_int(bytes: &[u8]) -> Result<i32> {
    if bytes.len() > 4 {
        return Err(TsFileError::InvalidArgument(format!(
            "bytes_to_int expects <= 4 bytes, got {}",
            bytes.len()
        )));
    }
    let mut r: i64 = 0;
    for (i, &b) in bytes.iter().rev().enumerate() {
        r += ((b as i64) & 0xFF) << (i * 8);
    }
    if r > i32::MAX as i64 && bytes.len() < 4 {
        return Err(TsFileError::InvalidArgument(
            "bytes_to_int overflow".to_string(),
        ));
    }
    Ok(r as i32)
}

#[inline]
pub fn bytes_to_int_at(bytes: &[u8], offset: usize) -> Result<i32> {
    if bytes.len().saturating_sub(offset) < 4 {
        return Err(TsFileError::UnexpectedEof {
            needed: 4,
            remaining: bytes.len().saturating_sub(offset),
        });
    }
    Ok(i32::from_be_bytes([
        bytes[offset],
        bytes[offset + 1],
        bytes[offset + 2],
        bytes[offset + 3],
    ]))
}

#[inline]
pub const fn short_to_bytes(v: i16) -> [u8; 2] {
    v.to_be_bytes()
}

#[inline]
pub fn bytes_to_short(bytes: &[u8]) -> Result<i16> {
    if bytes.len() < 2 {
        return Err(TsFileError::UnexpectedEof {
            needed: 2,
            remaining: bytes.len(),
        });
    }
    Ok(i16::from_be_bytes([bytes[0], bytes[1]]))
}

#[inline]
pub const fn long_to_bytes(v: i64) -> [u8; 8] {
    v.to_be_bytes()
}

/// Converts the lowest `len` bytes of `num` into big-endian byte vector (`BytesUtils.longToBytes(long, int)`).
#[inline]
pub fn long_to_bytes_len(num: i64, len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    for ix in 0..len {
        out[len - ix - 1] = ((num >> (ix * 8)) & 0xFF) as u8;
    }
    out
}

#[inline]
pub fn bytes_to_long(bytes: &[u8]) -> Result<i64> {
    bytes_to_long_len(bytes, bytes.len())
}

#[inline]
pub fn bytes_to_long_len(bytes: &[u8], len: usize) -> Result<i64> {
    if bytes.len() < len || len > 8 {
        return Err(TsFileError::InvalidArgument(format!(
            "invalid bytes_to_long_len: slice={}, len={}",
            bytes.len(),
            len
        )));
    }
    let mut num: i64 = 0;
    for &b in &bytes[..len] {
        num <<= 8;
        num |= (b as i64) & 0xFF;
    }
    Ok(num)
}

#[inline]
pub fn float_to_bytes(x: f32) -> [u8; 4] {
    // Java Float.floatToIntBits canonicalizes all NaNs to 0x7fc00000;
    // preserve exact raw bits if needed via to_bits() when reading/writing pages,
    // note Java Float.floatToIntBits collapses NaN payloads to canonical quiet NaN.
    let bits = if x.is_nan() { 0x7fc0_0000 } else { x.to_bits() };
    bits.to_be_bytes()
}

#[inline]
pub fn bytes_to_float(bytes: &[u8]) -> Result<f32> {
    if bytes.len() < 4 {
        return Err(TsFileError::UnexpectedEof {
            needed: 4,
            remaining: bytes.len(),
        });
    }
    Ok(f32::from_bits(u32::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3],
    ])))
}

#[inline]
pub fn double_to_bytes(x: f64) -> [u8; 8] {
    let bits = if x.is_nan() {
        0x7ff8_0000_0000_0000
    } else {
        x.to_bits()
    };
    bits.to_be_bytes()
}

#[inline]
pub fn bytes_to_double(bytes: &[u8]) -> Result<f64> {
    if bytes.len() < 8 {
        return Err(TsFileError::UnexpectedEof {
            needed: 8,
            remaining: bytes.len(),
        });
    }
    Ok(f64::from_bits(u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ])))
}

#[inline]
pub const fn bool_to_byte(x: bool) -> u8 {
    if x {
        1
    } else {
        0
    }
}

#[inline]
pub const fn byte_to_bool(b: u8) -> bool {
    b == 1
}

/// Packs the lowest `width` bits of `src_num` into `result` starting at bit offset `pos` (MSB-first within bytes).
/// Ported from `BytesUtils.intToBytes(int srcNum, byte[] result, int pos, int width)`.
pub fn int_to_bytes_bit_width(mut src_num: i32, result: &mut [u8], pos: usize, mut width: u32) {
    let mut cnt = (pos & 0x07) as u32;
    let mut index = pos >> 3;
    while width > 0 {
        let m = if width + cnt >= 8 { 8 - cnt } else { width };
        width -= m;
        let mask_hi = 1i32 << (8 - cnt);
        cnt += m;
        let y = (((src_num as u32) >> width) as u8) << (8 - cnt);
        let mask = !(mask_hi - (1i32 << (8 - cnt))) as u8;
        result[index] = (result[index] & mask) | y;
        if width == 0 {
            src_num = 0;
        } else {
            src_num &= !(-1i32 << width);
        }
        if cnt == 8 {
            index += 1;
            cnt = 0;
        }
    }
}

/// Reads `width` bits from `result` starting at bit offset `pos` into an `i32`.
/// Ported from `BytesUtils.bytesToInt(byte[] result, int pos, int width)`.
pub fn bytes_to_int_bit_width(result: &[u8], pos: usize, mut width: u32) -> i32 {
    let mut ret: i32 = 0;
    let mut cnt = (pos & 0x07) as u32;
    let mut index = pos >> 3;
    while width > 0 {
        let m = if width + cnt >= 8 { 8 - cnt } else { width };
        width -= m;
        ret = ret.wrapping_shl(m);
        let y = result[index] & (0xFFu8 >> cnt);
        let y = y >> (8 - cnt - m);
        ret |= y as i32;
        cnt += m;
        if cnt == 8 {
            cnt = 0;
            index += 1;
        }
    }
    ret
}

/// Packs the lowest `width` bits of `src_num` into `result` starting at bit offset `pos` (MSB-first within bytes).
/// Ported from `BytesUtils.longToBytes(long srcNum, byte[] result, int pos, int width)`.
pub fn long_to_bytes_bit_width(mut src_num: i64, result: &mut [u8], pos: usize, mut width: u32) {
    let mut cnt = (pos & 0x07) as u32;
    let mut index = pos >> 3;
    while width > 0 {
        let m = if width + cnt >= 8 { 8 - cnt } else { width };
        width -= m;
        let mask_hi = 1i32 << (8 - cnt);
        cnt += m;
        let y = (((src_num as u64) >> width) as u8) << (8 - cnt);
        let mask = !(mask_hi - (1i32 << (8 - cnt))) as u8;
        result[index] = (result[index] & mask) | y;
        if width == 0 {
            src_num = 0;
        } else {
            src_num &= !(-1i64 << width);
        }
        if cnt == 8 {
            index += 1;
            cnt = 0;
        }
    }
}

/// Reads `width` bits from `result` starting at bit offset `pos` into an `i64`.
/// Ported from `BytesUtils.bytesToLong(byte[] result, int pos, int width)`.
pub fn bytes_to_long_bit_width(result: &[u8], pos: usize, mut width: u32) -> i64 {
    let mut ret: i64 = 0;
    let mut cnt = (pos & 0x07) as u32;
    let mut index = pos >> 3;
    while width > 0 {
        let m = if width + cnt >= 8 { 8 - cnt } else { width };
        width -= m;
        ret = ret.wrapping_shl(m);
        let y = result[index] & (0xFFu8 >> cnt);
        let y = y >> (8 - cnt - m);
        ret |= y as i64;
        cnt += m;
        if cnt == 8 {
            cnt = 0;
            index += 1;
        }
    }
    ret
}

/// Reads 1 bit from `data` with MSB-to-LSB offset `0..8` (`BytesUtils.getByteN`).
#[inline]
pub const fn get_byte_n(data: u8, offset: u32) -> u8 {
    let off = offset % 8;
    if (data & (1u8 << (7 - off))) != 0 {
        1
    } else {
        0
    }
}

/// Sets 1 bit in `data` with MSB-to-LSB offset `0..8` (`BytesUtils.setByteN`).
#[inline]
pub const fn set_byte_n(data: u8, offset: u32, value: u8) -> u8 {
    let off = offset % 8;
    if value == 1 {
        data | (1u8 << (7 - off))
    } else {
        data & !(1u8 << (7 - off))
    }
}

/// Reads 1 bit from `data` with LSB-to-MSB offset `0..32` (`BytesUtils.getIntN`).
#[inline]
pub const fn get_int_n(data: i32, offset: u32) -> u8 {
    let off = offset % 32;
    if (data & (1i32 << off)) != 0 {
        1
    } else {
        0
    }
}

/// Sets 1 bit in `data` with LSB-to-MSB offset `0..32` (`BytesUtils.setIntN`).
#[inline]
pub const fn set_int_n(data: i32, offset: u32, value: u8) -> i32 {
    let off = offset % 32;
    if value == 1 {
        data | (1i32 << off)
    } else {
        data & !(1i32 << off)
    }
}

/// Reads 1 bit from `data` with LSB-to-MSB offset `0..64` (`BytesUtils.getLongN`).
#[inline]
pub const fn get_long_n(data: i64, offset: u32) -> u8 {
    let off = offset % 64;
    if (data & (1i64 << off)) != 0 {
        1
    } else {
        0
    }
}

/// Sets 1 bit in `data` with LSB-to-MSB offset `0..64` (`BytesUtils.setLongN`).
#[inline]
pub const fn set_long_n(data: i64, offset: u32, value: u8) -> i64 {
    let off = offset % 64;
    if value == 1 {
        data | (1i64 << off)
    } else {
        data & !(1i64 << off)
    }
}
