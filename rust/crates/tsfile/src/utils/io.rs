// Ported from: rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/ReadWriteIOUtils.java#ReadWriteIOUtils

use std::collections::BTreeMap;
use std::io::{Read, Write};

use bytes::BufMut;

use crate::enums::{CompressionType, TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::utils::binary::Binary;
use crate::utils::bytes::{double_to_bytes, float_to_bytes};
use crate::utils::varint::{
    put_var_int, read_unsigned_var_int_slice, read_var_int_reader, read_var_int_slice,
    write_var_int,
};

pub const BOOLEAN_LEN: usize = 1;
pub const SHORT_LEN: usize = 2;
pub const INT_LEN: usize = 4;
pub const LONG_LEN: usize = 8;
pub const DOUBLE_LEN: usize = 8;
pub const FLOAT_LEN: usize = 4;
pub const NO_BYTE_TO_READ: i32 = -1;

#[inline]
fn ensure_len(buf: &[u8], needed: usize) -> Result<()> {
    if buf.len() < needed {
        return Err(TsFileError::UnexpectedEof {
            needed,
            remaining: buf.len(),
        });
    }
    Ok(())
}

#[inline]
pub fn write_bool(v: bool, out: &mut impl Write) -> Result<usize> {
    out.write_all(&[if v { 1 } else { 0 }])?;
    Ok(BOOLEAN_LEN)
}

#[inline]
pub fn put_bool(v: bool, buf: &mut impl BufMut) -> usize {
    buf.put_u8(if v { 1 } else { 0 });
    BOOLEAN_LEN
}

/// Writes `Option<bool>` matching `ReadWriteIOUtils.write(Boolean)`: `None -> -1 (0xFF)`, `Some(true) -> 1`, `Some(false) -> 0`.
#[inline]
pub fn write_opt_bool(v: Option<bool>, out: &mut impl Write) -> Result<usize> {
    let byte = match v {
        None => 0xFFu8,
        Some(true) => 1,
        Some(false) => 0,
    };
    out.write_all(&[byte])?;
    Ok(BOOLEAN_LEN)
}

#[inline]
pub fn read_bool_slice(buf: &mut &[u8]) -> Result<bool> {
    ensure_len(buf, 1)?;
    let b = buf[0];
    *buf = &buf[1..];
    Ok(b == 1)
}

#[inline]
pub fn read_bool_reader(reader: &mut impl Read) -> Result<bool> {
    let mut b = [0u8; 1];
    reader.read_exact(&mut b)?;
    Ok(b[0] == 1)
}

#[inline]
pub fn read_opt_bool_slice(buf: &mut &[u8]) -> Result<Option<bool>> {
    ensure_len(buf, 1)?;
    let b = buf[0] as i8;
    *buf = &buf[1..];
    Ok(match b {
        1 => Some(true),
        0 => Some(false),
        _ => None,
    })
}

#[inline]
pub fn write_u8(v: u8, out: &mut impl Write) -> Result<usize> {
    out.write_all(&[v])?;
    Ok(1)
}

#[inline]
pub fn read_u8_slice(buf: &mut &[u8]) -> Result<u8> {
    ensure_len(buf, 1)?;
    let b = buf[0];
    *buf = &buf[1..];
    Ok(b)
}

#[inline]
pub fn read_u8_reader(reader: &mut impl Read) -> Result<u8> {
    let mut b = [0u8; 1];
    reader.read_exact(&mut b)?;
    Ok(b[0])
}

#[inline]
pub fn write_i16(v: i16, out: &mut impl Write) -> Result<usize> {
    out.write_all(&v.to_be_bytes())?;
    Ok(SHORT_LEN)
}

#[inline]
pub fn read_i16_slice(buf: &mut &[u8]) -> Result<i16> {
    ensure_len(buf, SHORT_LEN)?;
    let v = i16::from_be_bytes([buf[0], buf[1]]);
    *buf = &buf[SHORT_LEN..];
    Ok(v)
}

#[inline]
pub fn write_i32(v: i32, out: &mut impl Write) -> Result<usize> {
    out.write_all(&v.to_be_bytes())?;
    Ok(INT_LEN)
}

#[inline]
pub fn put_i32(v: i32, buf: &mut impl BufMut) -> usize {
    buf.put_i32(v);
    INT_LEN
}

#[inline]
pub fn read_i32_slice(buf: &mut &[u8]) -> Result<i32> {
    ensure_len(buf, INT_LEN)?;
    let v = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    *buf = &buf[INT_LEN..];
    Ok(v)
}

#[inline]
pub fn read_i32_reader(reader: &mut impl Read) -> Result<i32> {
    let mut b = [0u8; INT_LEN];
    reader.read_exact(&mut b)?;
    Ok(i32::from_be_bytes(b))
}

#[inline]
pub fn write_i64(v: i64, out: &mut impl Write) -> Result<usize> {
    out.write_all(&v.to_be_bytes())?;
    Ok(LONG_LEN)
}

#[inline]
pub fn put_i64(v: i64, buf: &mut impl BufMut) -> usize {
    buf.put_i64(v);
    LONG_LEN
}

#[inline]
pub fn read_i64_slice(buf: &mut &[u8]) -> Result<i64> {
    ensure_len(buf, LONG_LEN)?;
    let v = i64::from_be_bytes([
        buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
    ]);
    *buf = &buf[LONG_LEN..];
    Ok(v)
}

#[inline]
pub fn read_i64_reader(reader: &mut impl Read) -> Result<i64> {
    let mut b = [0u8; LONG_LEN];
    reader.read_exact(&mut b)?;
    Ok(i64::from_be_bytes(b))
}

#[inline]
pub fn write_f32(v: f32, out: &mut impl Write) -> Result<usize> {
    out.write_all(&float_to_bytes(v))?;
    Ok(FLOAT_LEN)
}

#[inline]
pub fn read_f32_slice(buf: &mut &[u8]) -> Result<f32> {
    ensure_len(buf, FLOAT_LEN)?;
    let v = f32::from_bits(u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]));
    *buf = &buf[FLOAT_LEN..];
    Ok(v)
}

#[inline]
pub fn write_f64(v: f64, out: &mut impl Write) -> Result<usize> {
    out.write_all(&double_to_bytes(v))?;
    Ok(DOUBLE_LEN)
}

#[inline]
pub fn read_f64_slice(buf: &mut &[u8]) -> Result<f64> {
    ensure_len(buf, DOUBLE_LEN)?;
    let v = f64::from_bits(u64::from_be_bytes([
        buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
    ]));
    *buf = &buf[DOUBLE_LEN..];
    Ok(v)
}

/// Writes `Option<&str>` with big-endian `i32` byte-length prefix (`-1` when `None`), matching `ReadWriteIOUtils.write(String)`.
pub fn write_opt_string(s: Option<&str>, out: &mut impl Write) -> Result<usize> {
    match s {
        None => write_i32(NO_BYTE_TO_READ, out),
        Some(text) => {
            let bytes = text.as_bytes();
            let mut len = write_i32(bytes.len() as i32, out)?;
            out.write_all(bytes)?;
            len += bytes.len();
            Ok(len)
        }
    }
}

pub fn put_opt_string(s: Option<&str>, buf: &mut impl BufMut) -> usize {
    match s {
        None => put_i32(NO_BYTE_TO_READ, buf),
        Some(text) => {
            let bytes = text.as_bytes();
            buf.put_i32(bytes.len() as i32);
            buf.put_slice(bytes);
            INT_LEN + bytes.len()
        }
    }
}

pub fn read_opt_string_slice(buf: &mut &[u8]) -> Result<Option<String>> {
    let str_len = read_i32_slice(buf)?;
    if str_len < 0 {
        return Ok(None);
    }
    let len = str_len as usize;
    if len == 0 {
        return Ok(Some(String::new()));
    }
    ensure_len(buf, len)?;
    let s = String::from_utf8(buf[..len].to_vec())?;
    *buf = &buf[len..];
    Ok(Some(s))
}

pub fn read_opt_string_reader(reader: &mut impl Read) -> Result<Option<String>> {
    let str_len = read_i32_reader(reader)?;
    if str_len < 0 {
        return Ok(None);
    }
    let len = str_len as usize;
    if len == 0 {
        return Ok(Some(String::new()));
    }
    if len > 64 * 1024 * 1024 {
        return Err(TsFileError::Corrupted(format!(
            "string length {len} exceeds 64 MiB safety limit"
        )));
    }
    let mut bytes = vec![0u8; len];
    reader.read_exact(&mut bytes)?;
    Ok(Some(String::from_utf8(bytes)?))
}

/// Writes `Option<&str>` with ZigZag `varInt` byte-length prefix (`-1` when `None`), matching `ReadWriteIOUtils.writeVar(String)`.
pub fn write_var_opt_string(s: Option<&str>, out: &mut impl Write) -> Result<usize> {
    match s {
        None => write_var_int(NO_BYTE_TO_READ, out),
        Some(text) => {
            let bytes = text.as_bytes();
            let mut len = write_var_int(bytes.len() as i32, out)?;
            out.write_all(bytes)?;
            len += bytes.len();
            Ok(len)
        }
    }
}

pub fn put_var_opt_string(s: Option<&str>, buf: &mut impl BufMut) -> usize {
    match s {
        None => put_var_int(NO_BYTE_TO_READ, buf),
        Some(text) => {
            let bytes = text.as_bytes();
            let n = put_var_int(bytes.len() as i32, buf);
            buf.put_slice(bytes);
            n + bytes.len()
        }
    }
}

pub fn read_var_opt_string_slice(buf: &mut &[u8]) -> Result<Option<String>> {
    let str_len = read_var_int_slice(buf)?;
    if str_len < 0 {
        return Ok(None);
    }
    let len = str_len as usize;
    if len == 0 {
        return Ok(Some(String::new()));
    }
    ensure_len(buf, len)?;
    let s = String::from_utf8(buf[..len].to_vec())?;
    *buf = &buf[len..];
    Ok(Some(s))
}

pub fn read_var_opt_string_reader(reader: &mut impl Read) -> Result<Option<String>> {
    let str_len = read_var_int_reader(reader)?;
    if str_len < 0 {
        return Ok(None);
    }
    let len = str_len as usize;
    if len == 0 {
        return Ok(Some(String::new()));
    }
    if len > 64 * 1024 * 1024 {
        return Err(TsFileError::Corrupted(format!(
            "string length {len} exceeds 64 MiB safety limit"
        )));
    }
    let mut bytes = vec![0u8; len];
    reader.read_exact(&mut bytes)?;
    Ok(Some(String::from_utf8(bytes)?))
}

pub fn write_binary(bin: &Binary, out: &mut impl Write) -> Result<usize> {
    let mut len = write_i32(bin.len() as i32, out)?;
    out.write_all(bin.values())?;
    len += bin.len();
    Ok(len)
}

pub fn read_binary_slice(buf: &mut &[u8]) -> Result<Binary> {
    let len = read_i32_slice(buf)?;
    if len < 0 {
        return Err(TsFileError::Corrupted(format!(
            "negative Binary length: {len}"
        )));
    }
    let ulen = len as usize;
    ensure_len(buf, ulen)?;
    let out = Binary::new(buf[..ulen].to_vec());
    *buf = &buf[ulen..];
    Ok(out)
}

pub fn read_bytes_self_desc_uvarint_slice(buf: &mut &[u8]) -> Result<Vec<u8>> {
    let len = read_unsigned_var_int_slice(buf)? as usize;
    ensure_len(buf, len)?;
    let out = buf[..len].to_vec();
    *buf = &buf[len..];
    Ok(out)
}

pub fn write_string_map(
    map: Option<&BTreeMap<String, Option<String>>>,
    out: &mut impl Write,
) -> Result<usize> {
    match map {
        None => write_i32(NO_BYTE_TO_READ, out),
        Some(m) => {
            let mut len = write_i32(m.len() as i32, out)?;
            for (k, v) in m {
                len += write_opt_string(Some(k.as_str()), out)?;
                len += write_opt_string(v.as_deref(), out)?;
            }
            Ok(len)
        }
    }
}

pub fn read_string_map_slice(buf: &mut &[u8]) -> Result<Option<BTreeMap<String, Option<String>>>> {
    let len = read_i32_slice(buf)?;
    if len == NO_BYTE_TO_READ {
        return Ok(None);
    }
    if len < 0 {
        return Err(TsFileError::Corrupted(format!(
            "negative map length: {len}"
        )));
    }
    let mut map = BTreeMap::new();
    for _ in 0..(len as usize) {
        let key = read_opt_string_slice(buf)?.unwrap_or_default();
        let val = read_opt_string_slice(buf)?;
        map.insert(key, val);
    }
    Ok(Some(map))
}

#[inline]
pub fn write_data_type(dt: TSDataType, out: &mut impl Write) -> Result<usize> {
    write_u8(dt.serialize(), out)
}

#[inline]
pub fn read_data_type_slice(buf: &mut &[u8]) -> Result<TSDataType> {
    TSDataType::deserialize(read_u8_slice(buf)?)
}

#[inline]
pub fn write_encoding(enc: TSEncoding, out: &mut impl Write) -> Result<usize> {
    write_u8(enc.serialize(), out)
}

#[inline]
pub fn read_encoding_slice(buf: &mut &[u8]) -> Result<TSEncoding> {
    TSEncoding::deserialize(read_u8_slice(buf)?)
}

#[inline]
pub fn write_compression_type(comp: CompressionType, out: &mut impl Write) -> Result<usize> {
    write_u8(comp.serialize(), out)
}

#[inline]
pub fn read_compression_type_slice(buf: &mut &[u8]) -> Result<CompressionType> {
    CompressionType::deserialize(read_u8_slice(buf)?)
}
