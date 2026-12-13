// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/IDeviceID.java#IDeviceID
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/StringArrayDeviceID.java#StringArrayDeviceID
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/PlainDeviceID.java#PlainDeviceID
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/WriteUtils.java#WriteUtils

use std::cmp::Ordering;
use std::fmt;
use std::io::{Read, Write};

use bytes::BufMut;
use serde::{Deserialize, Serialize};

use crate::config::TSFileConfig;
use crate::constant::TsFileConstant;
use crate::error::{Result, TsFileError};
use crate::path::split_path_to_nodes;
use crate::utils::io::{
    put_var_opt_string, read_var_opt_string_reader, read_var_opt_string_slice,
    write_var_opt_string, NO_BYTE_TO_READ,
};
use crate::utils::varint::{
    put_unsigned_var_int, read_unsigned_var_int_reader, read_unsigned_var_int_slice,
    u_var_int_size, var_int_size, write_unsigned_var_int,
};

/// Computes exact Java `String.hashCode()` over UTF-16 code units.
#[inline]
pub fn java_string_hash_code(s: &str) -> i32 {
    let mut h: i32 = 0;
    for u in s.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(u as i32);
    }
    h
}

/// Compares two strings using Java `String.compareTo` (UTF-16 code-unit lexicographical order).
#[inline]
pub fn compare_java_str(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

/// Matches `WriteUtils.compareStrings(String a, String b)` (`None < Some(_)`).
#[inline]
pub fn compare_opt_java_str(a: Option<&str>, b: Option<&str>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(sa), Some(sb)) => compare_java_str(sa, sb),
    }
}

/// TsFile v4 default `IDeviceID` implementation (`org.apache.tsfile.file.metadata.StringArrayDeviceID`).
/// Segments may contain interior `None` values (nullable TAG columns in table model), with trailing `None`s stripped.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StringArrayDeviceID {
    segments: Vec<Option<String>>,
}

impl StringArrayDeviceID {
    /// Creates a `StringArrayDeviceID` from explicit segments (first segment is table name, rest are ID/TAG columns),
    /// stripping trailing `None` segments per `StringArrayDeviceID.formalize`.
    pub fn from_segments(mut segments: Vec<Option<String>>) -> Result<Self> {
        while matches!(segments.last(), Some(None)) {
            segments.pop();
        }
        if segments.is_empty() {
            return Err(TsFileError::InvalidArgument(
                "all device ID segments are null or empty".to_string(),
            ));
        }
        Ok(Self { segments })
    }

    /// Parses a path string into a `StringArrayDeviceID` per `StringArrayDeviceID(String deviceIdString)`.
    pub fn from_path_str(device_id_string: &str) -> Result<Self> {
        let splits = split_path_to_nodes(device_id_string)?;
        Ok(Self::from_split_nodes(&splits))
    }

    /// Splits already-parsed path nodes into `(tableName, idSegments...)` per `StringArrayDeviceID.splitDeviceIdString`.
    pub fn from_split_nodes(splits: &[String]) -> Self {
        let segment_cnt = splits.len();
        let default_table_seg = TSFileConfig::DEFAULT_SEGMENT_NUM_FOR_TABLE_NAME;
        let final_segments: Vec<Option<String>> = if segment_cnt == 0 {
            vec![Some(String::new())]
        } else if segment_cnt == 1 {
            vec![Some(splits[0].clone())]
        } else if segment_cnt < default_table_seg + 1 {
            // "root.a" -> ["root", "a"]; "root.a.b" -> ["root.a", "b"]
            let table_name = splits[..segment_cnt - 1].join(TsFileConstant::PATH_SEPARATOR);
            vec![Some(table_name), Some(splits[segment_cnt - 1].clone())]
        } else {
            // "root.a.b.c" -> ["root.a.b", "c"]; "root.a.b.c.d" -> ["root.a.b", "c", "d"]
            let table_name = splits[..default_table_seg].join(TsFileConstant::PATH_SEPARATOR);
            let mut v = Vec::with_capacity(segment_cnt - default_table_seg + 1);
            v.push(Some(table_name));
            for seg in &splits[default_table_seg..] {
                v.push(Some(seg.clone()));
            }
            v
        };
        Self {
            segments: final_segments,
        }
    }

    #[inline]
    pub fn segments(&self) -> &[Option<String>] {
        &self.segments
    }

    #[inline]
    pub fn segment_num(&self) -> usize {
        self.segments.len()
    }

    #[inline]
    pub fn segment(&self, i: usize) -> Option<&str> {
        self.segments.get(i).and_then(|s| s.as_deref())
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.segments.is_empty()
    }

    #[inline]
    pub fn table_name(&self) -> &str {
        self.segment(0).unwrap_or("")
    }

    /// Matches `StringArrayDeviceID.isTableModel()`: `!segments[0].startsWith("root.")`.
    #[inline]
    pub fn is_table_model(&self) -> bool {
        !self.table_name().starts_with("root.")
    }

    pub fn starts_with_prefix(&self, prefix: &str, match_entire_segment: bool) -> bool {
        let mut curr_segment = 0usize;
        let mut matched_pos = 0usize;
        while curr_segment < self.segment_num() {
            let seg_str = self.segment(curr_segment).unwrap_or("null");
            let remaining = &prefix[matched_pos..];
            if seg_str.starts_with(remaining) {
                if match_entire_segment {
                    return seg_str == remaining;
                }
                return true;
            }
            if !remaining.starts_with(seg_str) {
                return false;
            }
            matched_pos += seg_str.len();
            if !prefix[matched_pos..].starts_with(TsFileConstant::PATH_SEPARATOR_CHAR) {
                return false;
            }
            matched_pos += 1;
            curr_segment += 1;
        }
        false
    }

    pub fn serialized_size(&self) -> usize {
        let mut cnt = u_var_int_size(self.segments.len() as u32);
        for seg in &self.segments {
            match seg {
                Some(s) => {
                    let b_len = s.len();
                    cnt += var_int_size(b_len as i32) + b_len;
                }
                None => {
                    cnt += var_int_size(NO_BYTE_TO_READ);
                }
            }
        }
        cnt
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut cnt = write_unsigned_var_int(self.segments.len() as u32, out)?;
        for seg in &self.segments {
            cnt += write_var_opt_string(seg.as_deref(), out)?;
        }
        Ok(cnt)
    }

    pub fn put_to_buf(&self, buf: &mut impl BufMut) -> usize {
        let mut cnt = put_unsigned_var_int(self.segments.len() as u32, buf);
        for seg in &self.segments {
            cnt += put_var_opt_string(seg.as_deref(), buf);
        }
        cnt
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.serialized_size());
        let _ = self.serialize(&mut out);
        out
    }

    pub fn deserialize_slice(buf: &mut &[u8]) -> Result<Self> {
        let cnt = read_unsigned_var_int_slice(buf)? as usize;
        if cnt == 0 {
            return Ok(Self {
                segments: vec![Some(String::new())],
            });
        }
        if cnt > buf.len() {
            return Err(TsFileError::UnexpectedEof {
                needed: cnt,
                remaining: buf.len(),
            });
        }
        let mut segments = Vec::with_capacity(cnt.min(256));
        for _ in 0..cnt {
            segments.push(read_var_opt_string_slice(buf)?);
        }
        Self::from_segments(segments)
    }

    pub fn deserialize_reader(reader: &mut impl Read) -> Result<Self> {
        let cnt = read_unsigned_var_int_reader(reader)? as usize;
        if cnt == 0 {
            return Ok(Self {
                segments: vec![Some(String::new())],
            });
        }
        let mut segments = Vec::with_capacity(cnt.min(256));
        for _ in 0..cnt {
            segments.push(read_var_opt_string_reader(reader)?);
        }
        Self::from_segments(segments)
    }

    /// Exact match for `StringArrayDeviceID.hashCode()` (`Arrays.hashCode(String[])`).
    pub fn java_hash_code(&self) -> i32 {
        let mut result: i32 = 1;
        for seg in &self.segments {
            let elem_hash = match seg {
                Some(s) => java_string_hash_code(s),
                None => 0,
            };
            result = result.wrapping_mul(31).wrapping_add(elem_hash);
        }
        result
    }
}

impl Ord for StringArrayDeviceID {
    fn cmp(&self, other: &Self) -> Ordering {
        let n1 = self.segment_num();
        let n2 = other.segment_num();
        for i in 0..n1 {
            if i >= n2 {
                return Ordering::Greater;
            }
            let c = compare_opt_java_str(self.segment(i), other.segment(i));
            if c != Ordering::Equal {
                return c;
            }
        }
        if n1 < n2 {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

impl PartialOrd for StringArrayDeviceID {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for StringArrayDeviceID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Matches Java `String.join(".", segments)` where null becomes `"null"`
        for (i, seg) in self.segments.iter().enumerate() {
            if i > 0 {
                write!(f, ".")?;
            }
            write!(f, "{}", seg.as_deref().unwrap_or("null"))?;
        }
        Ok(())
    }
}

/// Legacy v3 `PlainDeviceID` (`org.apache.tsfile.file.metadata.PlainDeviceID`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PlainDeviceID {
    device_id: String,
}

impl PlainDeviceID {
    pub fn new(device_id: impl Into<String>) -> Self {
        Self {
            device_id: device_id.into(),
        }
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.device_id
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.device_id.is_empty()
    }

    #[inline]
    pub const fn is_table_model(&self) -> bool {
        false
    }

    pub fn table_name(&self) -> &str {
        let mut last_sep = None;
        let mut sep_num = 0usize;
        for (idx, ch) in self.device_id.char_indices() {
            if ch == TsFileConstant::PATH_SEPARATOR_CHAR {
                last_sep = Some(idx);
                sep_num += 1;
                if sep_num == TSFileConfig::DEFAULT_SEGMENT_NUM_FOR_TABLE_NAME {
                    break;
                }
            }
        }
        match last_sep {
            None => &self.device_id,
            Some(pos) => &self.device_id[..pos],
        }
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        write_var_opt_string(Some(&self.device_id), out)
    }

    pub fn deserialize_slice(buf: &mut &[u8]) -> Result<Self> {
        let s = read_var_opt_string_slice(buf)?.unwrap_or_default();
        Ok(Self { device_id: s })
    }

    pub fn to_string_array_device_id(&self) -> Result<StringArrayDeviceID> {
        StringArrayDeviceID::from_path_str(&self.device_id)
    }

    pub fn java_hash_code(&self) -> i32 {
        java_string_hash_code(&self.device_id)
    }
}

impl Ord for PlainDeviceID {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_java_str(&self.device_id, &other.device_id)
    }
}

impl PartialOrd for PlainDeviceID {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for PlainDeviceID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.device_id)
    }
}

/// Polymorphic `IDeviceID` wrapper supporting both TsFile v4 `StringArrayDeviceID` and legacy v3 `PlainDeviceID`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DeviceID {
    StringArray(StringArrayDeviceID),
    Plain(PlainDeviceID),
}

impl DeviceID {
    pub fn from_path_str(s: &str) -> Result<Self> {
        Ok(Self::StringArray(StringArrayDeviceID::from_path_str(s)?))
    }

    pub fn table_name(&self) -> &str {
        match self {
            Self::StringArray(d) => d.table_name(),
            Self::Plain(d) => d.table_name(),
        }
    }

    pub fn is_table_model(&self) -> bool {
        match self {
            Self::StringArray(d) => d.is_table_model(),
            Self::Plain(d) => d.is_table_model(),
        }
    }

    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        match self {
            Self::StringArray(d) => d.serialize(out),
            Self::Plain(d) => d.serialize(out),
        }
    }

    pub fn java_hash_code(&self) -> i32 {
        match self {
            Self::StringArray(d) => d.java_hash_code(),
            Self::Plain(d) => d.java_hash_code(),
        }
    }
}

impl fmt::Display for DeviceID {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StringArray(d) => d.fmt(f),
            Self::Plain(d) => d.fmt(f),
        }
    }
}
