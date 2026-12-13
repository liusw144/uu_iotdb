// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/compress/ICompressor.java#ICompressor
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/compress/IUnCompressor.java#IUnCompressor

use std::io::{Read, Write};

use flate2::read::GzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression as GzCompression;
use lz4_flex::block::DecompressError;
use xz2::read::XzDecoder;
use xz2::write::XzEncoder;

use crate::enums::CompressionType;
use crate::error::{Result, TsFileError};

/// Matches `LZ4UnCompressor.MAX_COMPRESS_RATIO` in TsFile Java when uncompressed length is unknown.
const LZ4_MAX_COMPRESS_RATIO: usize = 255;

/// Default LZMA2 (`.xz`) preset level matching `new org.tukaani.xz.LZMA2Options()` (`PRESET_DEFAULT = 6`).
const XZ_DEFAULT_PRESET: u32 = 6;

/// Default Zstd compression level (`3` is standard libzstd default; frame format is level-independent
/// and `zstd::bulk::compress` writes `Frame_Content_Size` required by Java `Zstd.decompressedSize`).
const ZSTD_DEFAULT_LEVEL: i32 = 3;

/// Compresses `data` using the specified TsFile `CompressionType`.
///
/// Empty input (`data.is_empty()`) returns an empty `Vec<u8>` directly, matching TsFile's empty-page
/// handling (`ValuePageWriter.writeEmptyPageIntoBuff`) and `java-harness` conventions.
pub fn compress(codec: CompressionType, data: &[u8]) -> Result<Vec<u8>> {
    if data.is_empty() {
        return Ok(Vec::new());
    }
    match codec {
        CompressionType::Uncompressed => Ok(data.to_vec()),
        CompressionType::Snappy => snap::raw::Encoder::new()
            .compress_vec(data)
            .map_err(|e| TsFileError::Compression(format!("Snappy compress failed: {e}"))),
        CompressionType::Gzip => {
            let mut enc = GzEncoder::new(Vec::new(), GzCompression::default());
            enc.write_all(data).map_err(|e| {
                TsFileError::Compression(format!("GZIP compress write failed: {e}"))
            })?;
            enc.finish()
                .map_err(|e| TsFileError::Compression(format!("GZIP compress finish failed: {e}")))
        }
        CompressionType::Lz4 => {
            // TsFile Java uses net.jpountz.lz4 raw block format without a prepended size header.
            Ok(lz4_flex::block::compress(data))
        }
        CompressionType::Zstd => zstd::bulk::compress(data, ZSTD_DEFAULT_LEVEL)
            .map_err(|e| TsFileError::Compression(format!("ZSTD compress failed: {e}"))),
        CompressionType::Lzma2 => {
            // TsFile Java LZMA2Compressor uses org.tukaani.xz.XZOutputStream (.xz container format).
            let mut enc = XzEncoder::new(Vec::new(), XZ_DEFAULT_PRESET);
            enc.write_all(data).map_err(|e| {
                TsFileError::Compression(format!("LZMA2/XZ compress write failed: {e}"))
            })?;
            enc.finish().map_err(|e| {
                TsFileError::Compression(format!("LZMA2/XZ compress finish failed: {e}"))
            })
        }
    }
}

/// Decompresses `compressed` bytes produced by TsFile using `codec`.
///
/// When `uncompressed_len` is `Some(len)` (as always recorded in `PageHeader.uncompressedSize`),
/// codecs like raw `LZ4` allocate exact output capacity `len` and verify the decompressed length.
/// When `uncompressed_len` is `None`, `LZ4` mirrors `LZ4UnCompressor.uncompress(byte[])` by starting
/// at `255 * compressed.len()` and doubling on `OutputTooSmall`.
pub fn uncompress(
    codec: CompressionType,
    compressed: &[u8],
    uncompressed_len: Option<usize>,
) -> Result<Vec<u8>> {
    if compressed.is_empty() {
        if let Some(expected) = uncompressed_len {
            if expected != 0 {
                return Err(TsFileError::Compression(format!(
                    "empty compressed input for {codec:?} but expected {expected} uncompressed bytes"
                )));
            }
        }
        return Ok(Vec::new());
    }

    const MAX_UNCOMPRESSED_BYTES: usize = 256 * 1024 * 1024;
    if let Some(expected) = uncompressed_len {
        if expected > MAX_UNCOMPRESSED_BYTES {
            return Err(TsFileError::Compression(format!(
                "{codec:?} uncompressed length {expected} exceeds safety cap ({MAX_UNCOMPRESSED_BYTES} bytes)"
            )));
        }
    }

    let out = match codec {
        CompressionType::Uncompressed => compressed.to_vec(),
        CompressionType::Snappy => snap::raw::Decoder::new()
            .decompress_vec(compressed)
            .map_err(|e| TsFileError::Compression(format!("Snappy uncompress failed: {e}")))?,
        CompressionType::Gzip => {
            let mut dec = GzDecoder::new(compressed);
            let mut out = Vec::with_capacity(
                uncompressed_len
                    .unwrap_or(compressed.len() * 2)
                    .min(1024 * 1024),
            );
            dec.read_to_end(&mut out)
                .map_err(|e| TsFileError::Compression(format!("GZIP uncompress failed: {e}")))?;
            out
        }
        CompressionType::Lz4 => uncompress_lz4(compressed, uncompressed_len)?,
        CompressionType::Zstd => {
            if let Some(expected) = uncompressed_len {
                zstd::bulk::decompress(compressed, expected).map_err(|e| {
                    TsFileError::Compression(format!("ZSTD bulk uncompress failed: {e}"))
                })?
            } else {
                zstd::stream::decode_all(compressed).map_err(|e| {
                    TsFileError::Compression(format!("ZSTD stream uncompress failed: {e}"))
                })?
            }
        }
        CompressionType::Lzma2 => {
            let mut dec = XzDecoder::new(compressed);
            let mut out = Vec::with_capacity(
                uncompressed_len
                    .unwrap_or(compressed.len() * 2)
                    .min(1024 * 1024),
            );
            dec.read_to_end(&mut out).map_err(|e| {
                TsFileError::Compression(format!("LZMA2/XZ uncompress failed: {e}"))
            })?;
            out
        }
    };

    if let Some(expected) = uncompressed_len {
        if out.len() != expected {
            return Err(TsFileError::Compression(format!(
                "{codec:?} uncompressed length mismatch: expected {expected}, got {}",
                out.len()
            )));
        }
    }
    Ok(out)
}

fn uncompress_lz4(compressed: &[u8], uncompressed_len: Option<usize>) -> Result<Vec<u8>> {
    if let Some(expected) = uncompressed_len {
        return lz4_flex::block::decompress(compressed, expected)
            .map_err(|e| TsFileError::Compression(format!("LZ4 uncompress failed: {e}")));
    }
    let mut cap = compressed
        .len()
        .saturating_mul(LZ4_MAX_COMPRESS_RATIO)
        .max(64);
    for _ in 0..8 {
        match lz4_flex::block::decompress(compressed, cap) {
            Ok(out) => return Ok(out),
            Err(DecompressError::OutputTooSmall { .. }) => {
                cap = cap.saturating_mul(2);
            }
            Err(e) => {
                return Err(TsFileError::Compression(format!(
                    "LZ4 uncompress failed: {e}"
                )));
            }
        }
    }
    Err(TsFileError::Compression(
        "LZ4 uncompress exceeded maximum expansion ratio".to_string(),
    ))
}

/// Returns a conservative upper bound on compressed byte size, matching `ICompressor.getMaxBytesForCompression`.
pub fn max_compressed_len(codec: CompressionType, uncompressed_size: usize) -> usize {
    match codec {
        CompressionType::Uncompressed => uncompressed_size,
        CompressionType::Snappy => snap::raw::max_compress_len(uncompressed_size),
        CompressionType::Gzip => uncompressed_size.max(40 + uncompressed_size / 2),
        CompressionType::Lz4 => lz4_flex::block::get_maximum_output_size(uncompressed_size),
        CompressionType::Zstd => zstd::zstd_safe::compress_bound(uncompressed_size),
        CompressionType::Lzma2 => 100 + uncompressed_size + uncompressed_size / 8,
    }
}
