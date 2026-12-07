// Ported from: rust/third_party/tsfile/java/common/src/main/java/org/apache/tsfile/utils/Binary.java#Binary

use std::cmp::Ordering;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::error::Result;

/// Byte-slice wrapper matching TsFile `org.apache.tsfile.utils.Binary`.
/// Comparison is unsigned byte-by-byte lexicographical (`StringLatin1.compareTo`),
/// while `java_hash_code` matches Java `Arrays.hashCode(byte[])` (signed byte arithmetic).
#[derive(Clone, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
pub struct Binary(Vec<u8>);

impl Binary {
    pub const fn new(values: Vec<u8>) -> Self {
        Self(values)
    }

    pub fn from_str_utf8(s: &str) -> Self {
        Self(s.as_bytes().to_vec())
    }

    #[inline]
    pub fn values(&self) -> &[u8] {
        &self.0
    }

    #[inline]
    pub fn into_vec(self) -> Vec<u8> {
        self.0
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn to_utf8_string(&self) -> Result<String> {
        Ok(String::from_utf8(self.0.clone())?)
    }

    pub fn to_string_lossy(&self) -> std::borrow::Cow<'_, str> {
        String::from_utf8_lossy(&self.0)
    }

    /// Equivalent to Java `Binary.hashCode()` (`Arrays.hashCode(byte[])`).
    pub fn java_hash_code(&self) -> i32 {
        let mut result: i32 = 1;
        for &b in &self.0 {
            result = result.wrapping_mul(31).wrapping_add(b as i8 as i32);
        }
        result
    }
}

impl Ord for Binary {
    fn cmp(&self, other: &Self) -> Ordering {
        // Unsigned byte-by-byte comparison (`(val[k] & 0xff)` in Binary.java)
        self.0.cmp(&other.0)
    }
}

impl PartialOrd for Binary {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl From<Vec<u8>> for Binary {
    fn from(v: Vec<u8>) -> Self {
        Self(v)
    }
}

impl From<&[u8]> for Binary {
    fn from(s: &[u8]) -> Self {
        Self(s.to_vec())
    }
}

impl From<&str> for Binary {
    fn from(s: &str) -> Self {
        Self::from_str_utf8(s)
    }
}

impl fmt::Debug for Binary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match std::str::from_utf8(&self.0) {
            Ok(s) => write!(f, "Binary({s:?})"),
            Err(_) => write!(f, "Binary({:02x?})", self.0),
        }
    }
}

impl fmt::Display for Binary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.to_string_lossy())
    }
}
