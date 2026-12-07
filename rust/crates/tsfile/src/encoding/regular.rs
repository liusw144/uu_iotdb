// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/encoder/RegularDataEncoder.java#RegularDataEncoder
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/encoding/decoder/RegularDataDecoder.java#RegularDataDecoder

use crate::encoding::{Decoder, Encoder};
use crate::enums::TSEncoding;
use crate::error::{Result, TsFileError};
use crate::utils::io::{read_bool_slice, read_i32_slice, read_i64_slice};

pub const REGULAR_BLOCK_DEFAULT_SIZE: usize = 128;

/// Serializes a `java.util.BitSet` (`toByteArray`, little-endian bit order, trimmed to highest set bit).
fn bitset_to_bytes(bits: &[bool]) -> Vec<u8> {
    let Some(last) = bits.iter().rposition(|&b| b) else {
        return Vec::new();
    };
    let mut out = vec![0u8; last / 8 + 1];
    for (i, &b) in bits.iter().enumerate().take(last + 1) {
        if b {
            out[i / 8] |= 1 << (i % 8);
        }
    }
    out
}

fn bitset_get(bytes: &[u8], idx: usize) -> bool {
    bytes
        .get(idx / 8)
        .map(|b| (b >> (idx % 8)) & 1 == 1)
        .unwrap_or(false)
}

macro_rules! regular_codec {
    (
        $enc:ident, $dec:ident, $t:ty, $width:expr, $encode_fn:ident, $read_fn:ident, $read_hdr:ident
    ) => {
        /// `REGULAR` encoder (`RegularDataEncoder`): assumes a fixed delta between points and
        /// records missing points in a bitmap.
        #[derive(Debug, Clone)]
        pub struct $enc {
            block_size: usize,
            data: Vec<$t>,
        }

        impl Default for $enc {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $enc {
            pub fn new() -> Self {
                Self::with_block_size(REGULAR_BLOCK_DEFAULT_SIZE)
            }

            pub fn with_block_size(block_size: usize) -> Self {
                Self {
                    block_size,
                    data: Vec::with_capacity(block_size),
                }
            }

            fn flush_block(&mut self, out: &mut Vec<u8>) -> Result<()> {
                let n = self.data.len();
                if n == 0 {
                    return Ok(());
                }
                let d = std::mem::take(&mut self.data);
                let mut min_delta: $t = <$t>::MAX;
                let mut missing = false;
                if n > 1 {
                    let mut previous = d[0];
                    min_delta = d[1].wrapping_sub(d[0]);
                    for &v in &d[1..n] {
                        let delta = v.wrapping_sub(previous);
                        if delta != min_delta {
                            missing = true;
                        }
                        if delta < min_delta {
                            min_delta = delta;
                        }
                        previous = v;
                    }
                }
                let first = d[0];
                let mut write_index = n;
                let mut bitmap: Vec<bool> = Vec::new();
                if missing {
                    if min_delta == 0 {
                        return Err(TsFileError::Encoding(
                            "REGULAR encoder: division by zero (duplicate values)".to_string(),
                        ));
                    }
                    let span = d[n - 1].wrapping_sub(d[0]).wrapping_div(min_delta);
                    let new_block = span.wrapping_add(1) as i32;
                    if new_block < 0 {
                        return Err(TsFileError::Encoding(
                            "REGULAR encoder: negative block size".to_string(),
                        ));
                    }
                    write_index = new_block as usize;
                    bitmap = vec![true; write_index];
                    let mut offset = 0usize;
                    for i in 1..n {
                        let delta = d[i].wrapping_sub(d[i - 1]);
                        if delta != min_delta {
                            let missing_num = (delta.wrapping_div(min_delta) as i32) - 1;
                            for _ in 0..missing_num.max(0) {
                                let pos = i + offset;
                                offset += 1;
                                if pos < bitmap.len() {
                                    bitmap[pos] = false;
                                }
                            }
                        }
                    }
                }
                out.push(missing as u8);
                if missing {
                    let bytes = bitset_to_bytes(&bitmap);
                    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                    out.extend_from_slice(&bytes);
                }
                out.extend_from_slice(&(write_index as i32).to_be_bytes());
                out.extend_from_slice(&min_delta.to_be_bytes());
                out.extend_from_slice(&first.to_be_bytes());
                Ok(())
            }
        }

        impl Encoder for $enc {
            #[inline]
            fn encoding_type(&self) -> TSEncoding {
                TSEncoding::Regular
            }

            fn $encode_fn(&mut self, value: $t, out: &mut Vec<u8>) -> Result<()> {
                self.data.push(value);
                if self.data.len() == self.block_size {
                    self.flush_block(out)?;
                }
                Ok(())
            }

            fn flush(&mut self, out: &mut Vec<u8>) -> Result<()> {
                self.flush_block(out)
            }

            fn one_item_max_size(&self) -> usize {
                $width
            }

            fn max_byte_size(&self) -> usize {
                20 + self.data.len() * 2 / 8 + self.data.len() * $width
            }
        }

        /// `REGULAR` decoder (`RegularDataDecoder`).
        #[derive(Debug, Clone, Default)]
        pub struct $dec {
            data: Vec<$t>,
            first_value: $t,
            min_delta_base: $t,
            is_missing: bool,
            bitmap: Vec<u8>,
            bitmap_index: usize,
            read_total_count: usize,
            next_read_index: usize,
        }

        impl $dec {
            pub fn new() -> Self {
                Self::default()
            }

            fn load_batch(&mut self, buf: &mut &[u8]) -> Result<$t> {
                let pack_num = read_i32_slice(buf)?;
                if pack_num < 1 {
                    return Err(TsFileError::Corrupted(format!(
                        "invalid REGULAR pack size: {pack_num}"
                    )));
                }
                let pack_num = pack_num as usize;
                self.min_delta_base = $read_hdr(buf)?;
                self.first_value = $read_hdr(buf)?;
                self.data.clear();
                let mut previous = self.first_value;
                for _ in 0..pack_num - 1 {
                    let v = previous.wrapping_add(self.min_delta_base);
                    self.data.push(v);
                    previous = v;
                }
                self.read_total_count = if self.is_missing {
                    pack_num.saturating_sub(2)
                } else {
                    pack_num - 1
                };
                self.next_read_index = 0;
                Ok(self.first_value)
            }

            fn read_t(&mut self, buf: &mut &[u8]) -> Result<$t> {
                if self.next_read_index == self.read_total_count {
                    self.is_missing = read_bool_slice(buf)?;
                    if self.is_missing {
                        let len = read_i32_slice(buf)?;
                        if len < 0 || buf.len() < len as usize {
                            return Err(TsFileError::UnexpectedEof {
                                needed: len.max(0) as usize,
                                remaining: buf.len(),
                            });
                        }
                        let len = len as usize;
                        self.bitmap = buf[..len].to_vec();
                        *buf = &buf[len..];
                        self.bitmap_index = 0;
                    }
                    return self.load_batch(buf);
                }
                if self.is_missing {
                    self.bitmap_index += 1;
                    // Java: `while (!bitmap.get(bitmapIndex)) bitmapIndex++` (bounded here)
                    while !bitset_get(&self.bitmap, self.bitmap_index) {
                        self.bitmap_index += 1;
                        if self.bitmap_index > self.data.len() + 1 {
                            return Err(TsFileError::Corrupted(
                                "REGULAR bitmap index out of range".to_string(),
                            ));
                        }
                    }
                    self.next_read_index = self.bitmap_index - 1;
                    return self.data.get(self.next_read_index).copied().ok_or_else(|| {
                        TsFileError::Corrupted("REGULAR data index out of range".to_string())
                    });
                }
                let v = self.data[self.next_read_index];
                self.next_read_index += 1;
                Ok(v)
            }
        }

        impl Decoder for $dec {
            #[inline]
            fn encoding_type(&self) -> TSEncoding {
                TSEncoding::Regular
            }

            #[inline]
            fn has_next(&mut self, buf: &mut &[u8]) -> Result<bool> {
                Ok(self.next_read_index < self.read_total_count || !buf.is_empty())
            }

            fn $read_fn(&mut self, buf: &mut &[u8]) -> Result<$t> {
                self.read_t(buf)
            }

            fn reset(&mut self) {}
        }
    };
}

regular_codec!(
    IntRegularEncoder,
    IntRegularDecoder,
    i32,
    4,
    encode_i32,
    read_i32,
    read_i32_slice
);
regular_codec!(
    LongRegularEncoder,
    LongRegularDecoder,
    i64,
    8,
    encode_i64,
    read_i64,
    read_i64_slice
);
