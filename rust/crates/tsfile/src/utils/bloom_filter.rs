// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/Murmur128Hash.java#Murmur128Hash
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/utils/BloomFilter.java#BloomFilter

use std::io::Write;

use crate::config::TSFileConfig;
use crate::error::Result;
use crate::path::Path;
use crate::utils::io::read_bytes_self_desc_uvarint_slice;
use crate::utils::varint::{read_unsigned_var_int_slice, write_unsigned_var_int};

const MINIMAL_SIZE: usize = 256;
const MAXIMAL_HASH_FUNCTION_SIZE: usize = 8;
const SEEDS: [i32; MAXIMAL_HASH_FUNCTION_SIZE] = [5, 7, 11, 19, 31, 37, 43, 59];

#[inline]
const fn rotl64(v: i64, n: u32) -> i64 {
    (v as u64).rotate_left(n) as i64
}

#[inline]
const fn fmix(k: i64) -> i64 {
    let mut u = k as u64;
    u ^= u >> 33;
    u = u.wrapping_mul(0xff51_afd7_ed55_8ccd);
    u ^= u >> 33;
    u = u.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    u ^= u >> 33;
    u as i64
}

#[inline]
const fn sbyte(b: u8) -> i64 {
    b as i8 as i64
}

/// Exact port of `Murmur128Hash.innerHash(byte[], int, int, long)` including Java's signed-byte
/// tail promotion and final `h1 + h2` return value.
pub fn murmur128_inner_hash(key: &[u8], offset: usize, length: usize, seed: i64) -> i64 {
    let nblocks = length >> 4;
    let mut h1 = seed;
    let mut h2 = seed;
    let c1 = 0x87c3_7b91_1142_53d5u64 as i64;
    let c2 = 0x4cf5_ad43_2745_937fu64 as i64;

    for i in 0..nblocks {
        let b1 = offset + i * 16;
        let b2 = b1 + 8;
        let mut k1 = u64::from_le_bytes([
            key[b1],
            key[b1 + 1],
            key[b1 + 2],
            key[b1 + 3],
            key[b1 + 4],
            key[b1 + 5],
            key[b1 + 6],
            key[b1 + 7],
        ]) as i64;
        let mut k2 = u64::from_le_bytes([
            key[b2],
            key[b2 + 1],
            key[b2 + 2],
            key[b2 + 3],
            key[b2 + 4],
            key[b2 + 5],
            key[b2 + 6],
            key[b2 + 7],
        ]) as i64;

        k1 = k1.wrapping_mul(c1);
        k1 = rotl64(k1, 31);
        k1 = k1.wrapping_mul(c2);
        h1 ^= k1;
        h1 = rotl64(h1, 27);
        h1 = h1.wrapping_add(h2);
        h1 = h1.wrapping_mul(5).wrapping_add(0x52dc_e729);

        k2 = k2.wrapping_mul(c2);
        k2 = rotl64(k2, 33);
        k2 = k2.wrapping_mul(c1);
        h2 ^= k2;
        h2 = rotl64(h2, 31);
        h2 = h2.wrapping_add(h1);
        h2 = h2.wrapping_mul(5).wrapping_add(0x3849_5ab5);
    }

    let tail = offset + nblocks * 16;
    let rem = length & 15;
    let mut k1: i64 = 0;
    let mut k2: i64 = 0;

    if rem >= 9 {
        if rem >= 15 {
            k2 ^= sbyte(key[tail + 14]) << 48;
        }
        if rem >= 14 {
            k2 ^= sbyte(key[tail + 13]) << 40;
        }
        if rem >= 13 {
            k2 ^= sbyte(key[tail + 12]) << 32;
        }
        if rem >= 12 {
            k2 ^= sbyte(key[tail + 11]) << 24;
        }
        if rem >= 11 {
            k2 ^= sbyte(key[tail + 10]) << 16;
        }
        if rem >= 10 {
            k2 ^= sbyte(key[tail + 9]) << 8;
        }
        k2 ^= sbyte(key[tail + 8]);
        k2 = k2.wrapping_mul(c2);
        k2 = rotl64(k2, 33);
        k2 = k2.wrapping_mul(c1);
        h2 ^= k2;
    }

    if rem >= 1 {
        if rem >= 8 {
            k1 ^= sbyte(key[tail + 7]) << 56;
        }
        if rem >= 7 {
            k1 ^= sbyte(key[tail + 6]) << 48;
        }
        if rem >= 6 {
            k1 ^= sbyte(key[tail + 5]) << 40;
        }
        if rem >= 5 {
            k1 ^= sbyte(key[tail + 4]) << 32;
        }
        if rem >= 4 {
            k1 ^= sbyte(key[tail + 3]) << 24;
        }
        if rem >= 3 {
            k1 ^= sbyte(key[tail + 2]) << 16;
        }
        if rem >= 2 {
            k1 ^= sbyte(key[tail + 1]) << 8;
        }
        k1 ^= sbyte(key[tail]);
        k1 = k1.wrapping_mul(c1);
        k1 = rotl64(k1, 31);
        k1 = k1.wrapping_mul(c2);
        h1 ^= k1;
    }

    h1 ^= length as i64;
    h2 ^= length as i64;
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1 = fmix(h1);
    h2 = fmix(h2);
    h1 = h1.wrapping_add(h2);
    h2 = h2.wrapping_add(h1);
    h1.wrapping_add(h2)
}

/// Mirrors `Murmur128Hash.hash(String, int)`.
#[inline]
pub fn murmur128_hash(value: &str, seed: i32) -> i32 {
    let bytes = value.as_bytes();
    murmur128_inner_hash(bytes, 0, bytes.len(), seed as i64) as i32
}

/// Mirrors `Murmur128Hash.hash(String, long, int)`.
pub fn murmur128_hash_with_long(value1: &str, value2: i64, seed: i32) -> i32 {
    let b1 = value1.as_bytes();
    let mut combined = Vec::with_capacity(b1.len() + 8);
    combined.extend_from_slice(b1);
    combined.extend_from_slice(&value2.to_be_bytes());
    // Note: Java passes `value1.length() + 8` (UTF-16 char count + 8).
    let java_len = value1.encode_utf16().count() + 8;
    murmur128_inner_hash(&combined, 0, java_len.min(combined.len()), seed as i64) as i32
}

/// TsFile BloomFilter (`org.apache.tsfile.utils.BloomFilter`) using `java.util.BitSet` layout.
#[derive(Debug, Clone, Eq)]
pub struct BloomFilter {
    size: usize,
    hash_function_size: usize,
    /// Little-endian 64-bit words matching `java.util.BitSet`.
    words: Vec<u64>,
}

impl PartialEq for BloomFilter {
    fn eq(&self, other: &Self) -> bool {
        self.size == other.size
            && self.hash_function_size == other.hash_function_size
            && self.to_byte_array() == other.to_byte_array()
    }
}

impl BloomFilter {
    /// Mirrors `BloomFilter.getEmptyBloomFilter(double errorPercent, int numOfString)`.
    pub fn get_empty_bloom_filter(error_percent: f64, num_of_string: usize) -> Self {
        let ep = error_percent.clamp(
            TSFileConfig::MIN_BLOOM_FILTER_ERROR_RATE,
            TSFileConfig::MAX_BLOOM_FILTER_ERROR_RATE,
        );
        let ln2 = 2.0_f64.ln();
        let size = ((-(num_of_string as f64) * ep.ln() / ln2 / ln2) as i32 + 1)
            .max(MINIMAL_SIZE as i32) as usize;
        let hash_function_size =
            ((-ep.ln() / ln2) as i32 + 1).min(MAXIMAL_HASH_FUNCTION_SIZE as i32) as usize;
        Self {
            size,
            hash_function_size,
            words: Vec::new(),
        }
    }

    /// Mirrors `BloomFilter.buildBloomFilter(byte[] bytes, int size, int hashFunctionSize)`.
    pub fn build_bloom_filter(bytes: &[u8], size: usize, hash_function_size: usize) -> Self {
        let trimmed_len = bytes
            .iter()
            .rposition(|&b| b != 0)
            .map(|i| i + 1)
            .unwrap_or(0);
        let word_count = trimmed_len.div_ceil(8);
        let mut words = vec![0u64; word_count];
        for (i, &b) in bytes[..trimmed_len].iter().enumerate() {
            words[i / 8] |= (b as u64) << ((i % 8) * 8);
        }
        Self {
            size,
            hash_function_size: hash_function_size.min(MAXIMAL_HASH_FUNCTION_SIZE),
            words,
        }
    }

    #[inline]
    pub const fn size(&self) -> usize {
        self.size
    }

    #[inline]
    pub const fn hash_function_size(&self) -> usize {
        self.hash_function_size
    }

    #[inline]
    fn hash_slot(value: &str, cap: usize, seed: i32) -> usize {
        let mut res = murmur128_hash(value, seed);
        if res == i32::MIN {
            res = 0;
        }
        (res.unsigned_abs() as usize) % cap
    }

    #[inline]
    fn set_bit(&mut self, bit_index: usize) {
        let word_idx = bit_index / 64;
        if word_idx >= self.words.len() {
            self.words.resize(word_idx + 1, 0);
        }
        self.words[word_idx] |= 1u64 << (bit_index % 64);
    }

    #[inline]
    fn get_bit(&self, bit_index: usize) -> bool {
        let word_idx = bit_index / 64;
        self.words
            .get(word_idx)
            .is_some_and(|&w| ((w >> (bit_index % 64)) & 1) != 0)
    }

    /// Mirrors `BloomFilter.add(String)`.
    pub fn add_str(&mut self, value: &str) {
        for &seed in &SEEDS[..self.hash_function_size] {
            let slot = Self::hash_slot(value, self.size, seed);
            self.set_bit(slot);
        }
    }

    /// Mirrors `BloomFilter.add(Path)`.
    pub fn add_path(&mut self, path: &Path) {
        self.add_str(path.full_path());
    }

    /// Mirrors `BloomFilter.contains(String)`.
    pub fn contains_str(&self, value: &str) -> bool {
        for &seed in &SEEDS[..self.hash_function_size] {
            if !self.get_bit(Self::hash_slot(value, self.size, seed)) {
                return false;
            }
        }
        true
    }

    /// Mirrors `BloomFilter.contains(Path)`.
    pub fn contains_path(&self, path: &Path) -> bool {
        self.contains_str(path.full_path())
    }

    /// Mirrors `BloomFilter.serialize()` (`BitSet.toByteArray()`).
    pub fn to_byte_array(&self) -> Vec<u8> {
        let Some(last_word_idx) = self.words.iter().rposition(|&w| w != 0) else {
            return Vec::new();
        };
        let mut out = Vec::with_capacity((last_word_idx + 1) * 8);
        for &w in &self.words[..last_word_idx] {
            out.extend_from_slice(&w.to_le_bytes());
        }
        let mut last = self.words[last_word_idx];
        while last != 0 {
            out.push((last & 0xff) as u8);
            last >>= 8;
        }
        out
    }

    /// Mirrors `BloomFilter.serialize(OutputStream)`.
    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let bytes = self.to_byte_array();
        let mut n = write_unsigned_var_int(bytes.len() as u32, out)?;
        if !bytes.is_empty() {
            out.write_all(&bytes)?;
            n += bytes.len();
            n += write_unsigned_var_int(self.size as u32, out)?;
            n += write_unsigned_var_int(self.hash_function_size as u32, out)?;
        }
        Ok(n)
    }

    /// Mirrors `BloomFilter.deserialize(ByteBuffer)`. Returns `Ok(None)` if serialized length is 0.
    pub fn deserialize_slice(buf: &mut &[u8]) -> Result<Option<Self>> {
        let bytes = read_bytes_self_desc_uvarint_slice(buf)?;
        if bytes.is_empty() {
            return Ok(None);
        }
        let filter_size = read_unsigned_var_int_slice(buf)? as usize;
        let hash_function_size = read_unsigned_var_int_slice(buf)? as usize;
        Ok(Some(Self::build_bloom_filter(
            &bytes,
            filter_size,
            hash_function_size,
        )))
    }
}
