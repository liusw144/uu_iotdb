// Ported from: rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/ReadWriteForEncodingUtils.java#ReadWriteForEncodingUtils

use std::io::{Read, Write};

use bytes::BufMut;

use crate::error::{Result, TsFileError};
use crate::utils::bytes::{bytes_to_long_len, long_to_bytes_len};

#[inline]
pub fn int_max_bit_width(list: &[i32]) -> u32 {
    let mut max = 1u32;
    for &num in list {
        let bw = 32 - (num as u32).leading_zeros();
        if bw > max {
            max = bw;
        }
    }
    max
}

#[inline]
pub fn long_max_bit_width(list: &[i64]) -> u32 {
    let mut max = 1u32;
    for &num in list {
        let bw = 64 - (num as u64).leading_zeros();
        if bw > max {
            max = bw;
        }
    }
    max
}

#[inline]
pub const fn u_var_int_size(mut value: u32) -> usize {
    let mut pos = 1usize;
    while (value & 0xFFFF_FF80) != 0 {
        value >>= 7;
        pos += 1;
    }
    pos
}

#[inline]
pub const fn zigzag_encode_i32(value: i32) -> u32 {
    let u = (value as u32) << 1;
    if value < 0 {
        !u
    } else {
        u
    }
}

#[inline]
pub const fn zigzag_decode_i32(value: u32) -> i32 {
    let x = (value >> 1) as i32;
    if (value & 1) != 0 {
        !x
    } else {
        x
    }
}

#[inline]
pub const fn var_int_size(value: i32) -> usize {
    u_var_int_size(zigzag_encode_i32(value))
}

#[inline]
pub const fn var_int_string_size(s: &str) -> usize {
    let len = s.len();
    var_int_size(len as i32) + len
}

#[inline]
pub const fn int_string_size(s: &str) -> usize {
    4 + s.len()
}

#[inline]
pub fn put_unsigned_var_int(mut value: u32, buf: &mut impl BufMut) -> usize {
    let mut pos = 1usize;
    while (value & 0xFFFF_FF80) != 0 {
        buf.put_u8(((value & 0x7F) as u8) | 0x80);
        value >>= 7;
        pos += 1;
    }
    buf.put_u8((value & 0x7F) as u8);
    pos
}

#[inline]
pub fn write_unsigned_var_int(mut value: u32, out: &mut impl Write) -> Result<usize> {
    let mut tmp = [0u8; 5];
    let mut idx = 0usize;
    while (value & 0xFFFF_FF80) != 0 {
        tmp[idx] = ((value & 0x7F) as u8) | 0x80;
        value >>= 7;
        idx += 1;
    }
    tmp[idx] = (value & 0x7F) as u8;
    let len = idx + 1;
    out.write_all(&tmp[..len])?;
    Ok(len)
}

#[inline]
pub fn put_var_int(value: i32, buf: &mut impl BufMut) -> usize {
    put_unsigned_var_int(zigzag_encode_i32(value), buf)
}

#[inline]
pub fn write_var_int(value: i32, out: &mut impl Write) -> Result<usize> {
    write_unsigned_var_int(zigzag_encode_i32(value), out)
}

#[inline]
pub fn read_unsigned_var_int_slice(buf: &mut &[u8]) -> Result<u32> {
    if buf.is_empty() {
        return Err(TsFileError::UnexpectedEof {
            needed: 1,
            remaining: 0,
        });
    }
    let mut value: u32 = 0;
    let mut shift: u32 = 0;
    while !buf.is_empty() {
        let b = buf[0];
        *buf = &buf[1..];
        if (b & 0x80) == 0 {
            value |= ((b as i8 as i32 as u32) & 0x7F).wrapping_shl(shift);
            return Ok(value);
        }
        value |= ((b & 0x7F) as u32).wrapping_shl(shift);
        shift += 7;
        if shift >= 35 {
            return Err(TsFileError::Corrupted(
                "unsigned varint exceeds 5 bytes".to_string(),
            ));
        }
    }
    Err(TsFileError::UnexpectedEof {
        needed: 1,
        remaining: 0,
    })
}

#[inline]
pub fn read_unsigned_var_int_reader(reader: &mut impl Read) -> Result<u32> {
    let mut value: u32 = 0;
    let mut shift: u32 = 0;
    let mut byte = [0u8; 1];
    loop {
        let n = reader.read(&mut byte)?;
        if n == 0 {
            return Err(TsFileError::UnexpectedEof {
                needed: 1,
                remaining: 0,
            });
        }
        let b = byte[0];
        if (b & 0x80) == 0 {
            value |= ((b & 0x7F) as u32).wrapping_shl(shift);
            return Ok(value);
        }
        value |= ((b & 0x7F) as u32).wrapping_shl(shift);
        shift += 7;
        if shift >= 35 {
            return Err(TsFileError::Corrupted(
                "unsigned varint exceeds 5 bytes".to_string(),
            ));
        }
    }
}

#[inline]
pub fn read_var_int_slice(buf: &mut &[u8]) -> Result<i32> {
    Ok(zigzag_decode_i32(read_unsigned_var_int_slice(buf)?))
}

#[inline]
pub fn read_var_int_reader(reader: &mut impl Read) -> Result<i32> {
    Ok(zigzag_decode_i32(read_unsigned_var_int_reader(reader)?))
}

/// Writes `value` in `(bit_width + 7) / 8` **little-endian** bytes (`ReadWriteForEncodingUtils.writeIntLittleEndianPaddedOnBitWidth`).
pub fn write_int_little_endian_padded_on_bit_width(
    value: i32,
    out: &mut impl Write,
    bit_width: u32,
) -> Result<()> {
    let padded_byte_num = bit_width.div_ceil(8) as usize;
    if padded_byte_num > 4 {
        return Err(TsFileError::InvalidArgument(format!(
            "int bit_width too large: {bit_width}"
        )));
    }
    let bytes = (value as u32).to_le_bytes();
    out.write_all(&bytes[..padded_byte_num])?;
    Ok(())
}

pub fn read_int_little_endian_padded_on_bit_width(buf: &mut &[u8], bit_width: u32) -> Result<i32> {
    let padded_byte_num = bit_width.div_ceil(8) as usize;
    if padded_byte_num > 4 {
        return Err(TsFileError::InvalidArgument(format!(
            "int bit_width too large: {bit_width}"
        )));
    }
    if buf.len() < padded_byte_num {
        return Err(TsFileError::UnexpectedEof {
            needed: padded_byte_num,
            remaining: buf.len(),
        });
    }
    let mut result: i32 = 0;
    for (i, &b) in buf[..padded_byte_num].iter().enumerate() {
        result = result.wrapping_add((b as i32) << (i * 8));
    }
    *buf = &buf[padded_byte_num..];
    Ok(result)
}

/// Ported from `ReadWriteForEncodingUtils.writeLongLittleEndianPaddedOnBitWidth`.
/// NOTE: Despite the Java method name containing `LittleEndian`, Java's implementation delegates to
/// `BytesUtils.longToBytes(value, paddedByteNum)` which writes **big-endian** bytes!
pub fn write_long_little_endian_padded_on_bit_width(
    value: i64,
    out: &mut impl Write,
    bit_width: u32,
) -> Result<()> {
    let padded_byte_num = bit_width.div_ceil(8) as usize;
    if padded_byte_num > 8 {
        return Err(TsFileError::InvalidArgument(format!(
            "long bit_width too large: {bit_width}"
        )));
    }
    let bytes = long_to_bytes_len(value, padded_byte_num);
    out.write_all(&bytes)?;
    Ok(())
}

/// Ported from `ReadWriteForEncodingUtils.readLongLittleEndianPaddedOnBitWidth` (reads big-endian bytes to match Java).
pub fn read_long_little_endian_padded_on_bit_width(buf: &mut &[u8], bit_width: u32) -> Result<i64> {
    let padded_byte_num = bit_width.div_ceil(8) as usize;
    if padded_byte_num > 8 {
        return Err(TsFileError::InvalidArgument(format!(
            "long bit_width too large: {bit_width}"
        )));
    }
    if buf.len() < padded_byte_num {
        return Err(TsFileError::UnexpectedEof {
            needed: padded_byte_num,
            remaining: buf.len(),
        });
    }
    let val = bytes_to_long_len(&buf[..padded_byte_num], padded_byte_num)?;
    *buf = &buf[padded_byte_num..];
    Ok(val)
}
