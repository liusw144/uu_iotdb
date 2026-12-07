// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/TsFileCheckStatus.java#TsFileCheckStatus
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/TsFileSequenceReader.java#selfCheck
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/writer/RestorableTsFileIOWriter.java#RestorableTsFileIOWriter

use std::collections::HashMap;
use std::path::{Path as FsPath, PathBuf};

use crate::compress::uncompress;
use crate::config::TSFileConfig;
use crate::constant::{MetaMarker, TsFileConstant};
use crate::device_id::DeviceID;
use crate::error::{Result, TsFileError};
use crate::header::{ChunkGroupHeader, ChunkHeader, PageHeader};
use crate::metadata::{ChunkGroupMetadata, ChunkMetadata, TsFileMetadata};
use crate::reader::aligned::{TimePageReader, ValuePageReader};
use crate::reader::PageReader;
use crate::statistics::Statistics;
use crate::utils::io::{read_i32_slice, read_i64_slice, read_u8_slice};
use crate::writer::file::TsFileIOWriter;
use crate::writer::page::update_statistics;

/// Status constants mirroring `org.apache.tsfile.read.TsFileCheckStatus`.
pub struct TsFileCheckStatus;

impl TsFileCheckStatus {
    pub const COMPLETE_FILE: i64 = 0;
    pub const FILE_EXISTS_MISTAKES: i64 = -1;
    pub const INCOMPATIBLE_FILE: i64 = -2;
    pub const FILE_NOT_FOUND: i64 = -3;
}

/// Result of `self_check_bytes` / `self_check_file`.
#[derive(Debug, Clone)]
pub struct SelfCheckResult {
    /// `0` (`COMPLETE_FILE`), negative status (`INCOMPATIBLE_FILE` / `FILE_NOT_FOUND`),
    /// or positive byte offset (`>= 7`) where the file should be truncated for recovery.
    pub status: i64,
    /// Complete `ChunkGroupMetadata` recovered before the truncation offset.
    pub chunk_group_metadata_list: Vec<ChunkGroupMetadata>,
}

/// Checks if a byte buffer is a complete, properly sealed TsFile (head magic + tail magic + valid metadata).
pub fn is_complete_tsfile(data: &[u8]) -> bool {
    let magic = TsFileConstant::MAGIC_BYTES;
    let min_len = magic.len() + 1 + 4 + magic.len();
    if data.len() < min_len {
        return false;
    }
    if &data[..magic.len()] != magic {
        return false;
    }
    let version = data[magic.len()];
    if !(TsFileConstant::VERSION_NUMBER_V3..=TsFileConstant::VERSION_NUMBER).contains(&version) {
        return false;
    }
    let tail_start = data.len() - magic.len();
    if &data[tail_start..] != magic {
        return false;
    }
    let mut size_slice = &data[tail_start - 4..tail_start];
    let Ok(meta_size) = read_i32_slice(&mut size_slice) else {
        return false;
    };
    if meta_size <= 0 || (meta_size as usize) > tail_start - 4 {
        return false;
    }
    let meta_pos = tail_start - 4 - (meta_size as usize);
    let mut meta_slice = &data[meta_pos..meta_pos + (meta_size as usize)];
    TsFileMetadata::deserialize_slice(&mut meta_slice, version, true).is_ok()
}

/// Mirrors `TsFileSequenceReader.selfCheck(Schema, List<ChunkGroupMetadata>, boolean fastFinish)`.
pub fn self_check_bytes(data: &[u8], fast_finish: bool) -> SelfCheckResult {
    let magic = TsFileConstant::MAGIC_BYTES;
    let header_len = magic.len() + 1;
    if data.len() < header_len || &data[..magic.len()] != magic {
        return SelfCheckResult {
            status: TsFileCheckStatus::INCOMPATIBLE_FILE,
            chunk_group_metadata_list: Vec::new(),
        };
    }
    let version = data[magic.len()];
    if !(TsFileConstant::VERSION_NUMBER_V3..=TsFileConstant::VERSION_NUMBER).contains(&version) {
        return SelfCheckResult {
            status: TsFileCheckStatus::INCOMPATIBLE_FILE,
            chunk_group_metadata_list: Vec::new(),
        };
    }

    if data.len() == header_len {
        return SelfCheckResult {
            status: header_len as i64,
            chunk_group_metadata_list: Vec::new(),
        };
    }

    let complete = is_complete_tsfile(data);
    if complete && fast_finish {
        return SelfCheckResult {
            status: TsFileCheckStatus::COMPLETE_FILE,
            chunk_group_metadata_list: Vec::new(),
        };
    }

    let mut chunk_group_metadata_list: Vec<ChunkGroupMetadata> = Vec::new();
    let mut chunk_metadata_list: Vec<ChunkMetadata> = Vec::new();
    let mut truncated_size: i64 = header_len as i64;
    let mut last_device_id: Option<DeviceID> = None;
    let mut time_batches: Vec<Vec<i64>> = Vec::new();
    let mut val_col_to_time_idx: HashMap<String, usize> = HashMap::new();
    let time_encoding_default = TSFileConfig::default().time_encoding;

    let mut pos: usize = header_len;
    let mut saw_separator = false;

    while pos < data.len() {
        let mut cursor = &data[pos..];
        let Ok(marker) = read_u8_slice(&mut cursor) else {
            break;
        };
        let marker_pos = pos;
        pos += 1;

        match marker {
            MetaMarker::SEPARATOR => {
                truncated_size = marker_pos as i64;
                saw_separator = true;
                break;
            }
            MetaMarker::CHUNK_GROUP_HEADER => {
                truncated_size = marker_pos as i64;
                if let Some(prev_dev) = last_device_id.take() {
                    let list = std::mem::take(&mut chunk_metadata_list);
                    chunk_group_metadata_list.push(ChunkGroupMetadata {
                        device: prev_dev,
                        chunk_metadata_list: list,
                    });
                }
                let mut hdr_slice = &data[pos..];
                let before_len = hdr_slice.len();
                let Ok(cgh) = ChunkGroupHeader::deserialize(&mut hdr_slice, true, version) else {
                    break;
                };
                let consumed = before_len - hdr_slice.len();
                pos += consumed;
                last_device_id = Some(cgh.device_id().clone());
                chunk_metadata_list.clear();
                time_batches.clear();
                val_col_to_time_idx.clear();
            }
            MetaMarker::OPERATION_INDEX_RANGE => {
                truncated_size = marker_pos as i64;
                if let Some(prev_dev) = last_device_id.take() {
                    let list = std::mem::take(&mut chunk_metadata_list);
                    chunk_group_metadata_list.push(ChunkGroupMetadata {
                        device: prev_dev,
                        chunk_metadata_list: list,
                    });
                }
                let mut plan_slice = &data[pos..];
                if read_i64_slice(&mut plan_slice).is_err()
                    || read_i64_slice(&mut plan_slice).is_err()
                {
                    break;
                }
                pos += 16;
                truncated_size = pos as i64;
            }
            MetaMarker::CHUNK_HEADER
            | MetaMarker::TIME_CHUNK_HEADER
            | MetaMarker::VALUE_CHUNK_HEADER
            | MetaMarker::ONLY_ONE_PAGE_CHUNK_HEADER
            | MetaMarker::ONLY_ONE_PAGE_TIME_CHUNK_HEADER
            | MetaMarker::ONLY_ONE_PAGE_VALUE_CHUNK_HEADER => {
                let file_offset_of_chunk = marker_pos as i64;
                let mut ch_slice = &data[pos..];
                let before_len = ch_slice.len();
                let Ok(chunk_header) = ChunkHeader::deserialize(&mut ch_slice, marker) else {
                    break;
                };
                let consumed = before_len - ch_slice.len();
                pos += consumed;

                let data_size = chunk_header.data_size as usize;
                if pos + data_size > data.len() {
                    // Truncated inside chunk payload -> drop whole ChunkGroup.
                    break;
                }
                let chunk_payload = &data[pos..pos + data_size];
                pos += data_size;

                let Ok(mut chunk_stats) = Statistics::new_by_type(chunk_header.data_type) else {
                    break;
                };

                let parse_ok = if data_size > 0 {
                    if marker == MetaMarker::TIME_CHUNK_HEADER {
                        time_batches.push(Vec::new());
                    }
                    if (chunk_header.chunk_type & 0x3F) == MetaMarker::CHUNK_HEADER {
                        if marker == MetaMarker::VALUE_CHUNK_HEADER {
                            let idx = *val_col_to_time_idx
                                .get(&chunk_header.measurement_id)
                                .unwrap_or(&0);
                            val_col_to_time_idx
                                .insert(chunk_header.measurement_id.clone(), idx + 1);
                        }
                        let mut pbuf = chunk_payload;
                        let mut ok = true;
                        while !pbuf.is_empty() {
                            let Ok(ph) =
                                PageHeader::deserialize(&mut pbuf, chunk_header.data_type, true)
                            else {
                                ok = false;
                                break;
                            };
                            let comp_len = ph.compressed_size as usize;
                            if pbuf.len() < comp_len {
                                ok = false;
                                break;
                            }
                            pbuf = &pbuf[comp_len..];
                            if ph.uncompressed_size != 0 {
                                if let Some(ref pstats) = ph.statistics {
                                    if chunk_stats.merge_statistics(pstats).is_err() {
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                        }
                        ok
                    } else {
                        // Single-page chunk without embedded page statistics: decode to rebuild stats.
                        let mut pbuf = chunk_payload;
                        let decode_res: Result<()> = (|| {
                            let ph =
                                PageHeader::deserialize(&mut pbuf, chunk_header.data_type, false)?;
                            let comp_len = ph.compressed_size as usize;
                            if pbuf.len() < comp_len {
                                return Err(TsFileError::UnexpectedEof {
                                    needed: comp_len,
                                    remaining: pbuf.len(),
                                });
                            }
                            let comp = &pbuf[..comp_len];
                            let uncompressed = if ph.uncompressed_size == 0 {
                                Vec::new()
                            } else {
                                uncompress(
                                    chunk_header.compression_type,
                                    comp,
                                    Some(ph.uncompressed_size as usize),
                                )?
                            };

                            if (chunk_header.chunk_type & TsFileConstant::TIME_COLUMN_MASK)
                                == TsFileConstant::TIME_COLUMN_MASK
                            {
                                let tpr = TimePageReader::new(
                                    ph,
                                    uncompressed,
                                    chunk_header.encoding_type,
                                    Vec::new(),
                                );
                                let times = tpr.read_all_timestamps()?;
                                if let Statistics::Time(ref mut ts) = chunk_stats {
                                    for &t in &times {
                                        ts.update(t);
                                    }
                                }
                                time_batches.push(times);
                            } else if (chunk_header.chunk_type & TsFileConstant::VALUE_COLUMN_MASK)
                                == TsFileConstant::VALUE_COLUMN_MASK
                            {
                                let idx = *val_col_to_time_idx
                                    .get(&chunk_header.measurement_id)
                                    .unwrap_or(&0);
                                val_col_to_time_idx
                                    .insert(chunk_header.measurement_id.clone(), idx + 1);
                                if ph.uncompressed_size > 0 {
                                    let times = time_batches.get(idx).ok_or_else(|| {
                                        TsFileError::Corrupted(
                                            "missing aligned time batch during self_check".into(),
                                        )
                                    })?;
                                    let vpr = ValuePageReader::new(
                                        ph,
                                        uncompressed,
                                        chunk_header.data_type,
                                        chunk_header.encoding_type,
                                        Vec::new(),
                                    );
                                    let vals = vpr.read_all_values(times)?;
                                    for (&t, v_opt) in times.iter().zip(vals.iter()) {
                                        if let Some(v) = v_opt {
                                            update_statistics(&mut chunk_stats, t, v)?;
                                        }
                                    }
                                }
                            } else {
                                let pr = PageReader::new(
                                    ph,
                                    uncompressed,
                                    chunk_header.data_type,
                                    chunk_header.encoding_type,
                                    time_encoding_default,
                                    Vec::new(),
                                );
                                let bd = pr.get_all_satisfied_page_data()?;
                                for (t, v_opt) in bd.times.into_iter().zip(bd.values) {
                                    if let Some(v) = v_opt {
                                        update_statistics(&mut chunk_stats, t, &v)?;
                                    }
                                }
                            }
                            Ok(())
                        })();
                        decode_res.is_ok()
                    }
                } else {
                    if marker == MetaMarker::ONLY_ONE_PAGE_VALUE_CHUNK_HEADER
                        || marker == MetaMarker::VALUE_CHUNK_HEADER
                    {
                        let idx = *val_col_to_time_idx
                            .get(&chunk_header.measurement_id)
                            .unwrap_or(&0);
                        val_col_to_time_idx.insert(chunk_header.measurement_id.clone(), idx + 1);
                    }
                    true
                };

                if !parse_ok {
                    break;
                }

                let mut cm = ChunkMetadata::new(
                    chunk_header.measurement_id,
                    chunk_header.data_type,
                    Some(chunk_header.encoding_type),
                    Some(chunk_header.compression_type),
                    file_offset_of_chunk,
                    chunk_stats,
                );
                cm.mask = chunk_header.chunk_type
                    & (TsFileConstant::TIME_COLUMN_MASK | TsFileConstant::VALUE_COLUMN_MASK);
                chunk_metadata_list.push(cm);
            }
            _ => {
                // Unexpected/corrupted marker -> drop current ChunkGroup and stop.
                break;
            }
        }
    }

    if saw_separator {
        if let Some(prev_dev) = last_device_id.take() {
            let list = std::mem::take(&mut chunk_metadata_list);
            chunk_group_metadata_list.push(ChunkGroupMetadata {
                device: prev_dev,
                chunk_metadata_list: list,
            });
        }
    }

    let status = if complete {
        TsFileCheckStatus::COMPLETE_FILE
    } else {
        truncated_size
    };

    SelfCheckResult {
        status,
        chunk_group_metadata_list,
    }
}

/// Checks a TsFile on disk via `self_check_bytes`.
pub fn self_check_file(path: impl AsRef<FsPath>, fast_finish: bool) -> Result<SelfCheckResult> {
    if !path.as_ref().exists() {
        return Ok(SelfCheckResult {
            status: TsFileCheckStatus::FILE_NOT_FOUND,
            chunk_group_metadata_list: Vec::new(),
        });
    }
    let data = std::fs::read(path)?;
    Ok(self_check_bytes(&data, fast_finish))
}

/// Restorable TsFile writer (`RestorableTsFileIOWriter.java`) that self-checks an existing file,
/// truncates any incomplete tail, and allows sealing or appending more chunk groups.
pub struct RestorableTsFileIOWriter {
    can_write: bool,
    truncated_size: i64,
    io_writer: Option<TsFileIOWriter>,
    original_complete_bytes: Option<Vec<u8>>,
}

impl RestorableTsFileIOWriter {
    /// Opens an existing (possibly crashed/truncated) TsFile on disk for recovery.
    pub fn open(path: impl AsRef<FsPath>) -> Result<Self> {
        let p = path.as_ref().to_path_buf();
        if !p.exists() {
            let io_writer = TsFileIOWriter::new(&p)?;
            return Ok(Self {
                can_write: true,
                truncated_size: (TsFileConstant::MAGIC_BYTES.len() + 1) as i64,
                io_writer: Some(io_writer),
                original_complete_bytes: None,
            });
        }
        let data = std::fs::read(&p)?;
        Self::from_bytes(Some(p), data)
    }

    /// Recovers from an in-memory TsFile buffer.
    pub fn from_bytes(file_path: Option<PathBuf>, data: Vec<u8>) -> Result<Self> {
        let check = self_check_bytes(&data, true);
        if check.status == TsFileCheckStatus::COMPLETE_FILE {
            return Ok(Self {
                can_write: false,
                truncated_size: 0,
                io_writer: None,
                original_complete_bytes: Some(data),
            });
        }
        if check.status < 0 {
            return Err(TsFileError::Corrupted(format!(
                "TsFile is incompatible or corrupted (status = {})",
                check.status
            )));
        }

        let trunc = check.status as usize;
        let truncated_buf = data[..trunc].to_vec();
        let io_writer = TsFileIOWriter::from_recovered(
            file_path,
            truncated_buf,
            check.chunk_group_metadata_list,
            TSFileConfig::default(),
        );
        Ok(Self {
            can_write: true,
            truncated_size: check.status,
            io_writer: Some(io_writer),
            original_complete_bytes: None,
        })
    }

    #[inline]
    pub fn can_write(&self) -> bool {
        self.can_write
    }

    #[inline]
    pub fn truncated_size(&self) -> i64 {
        self.truncated_size
    }

    pub fn io_writer_mut(&mut self) -> Result<&mut TsFileIOWriter> {
        self.io_writer.as_mut().ok_or_else(|| {
            TsFileError::InvalidArgument("TsFile is already complete and cannot be written".into())
        })
    }

    /// Seals the recovered TsFile (`end_file()`), or returns the original bytes if already complete.
    pub fn end_file(&mut self) -> Result<Vec<u8>> {
        if let Some(ref mut w) = self.io_writer {
            self.can_write = false;
            w.end_file()
        } else if let Some(ref orig) = self.original_complete_bytes {
            Ok(orig.clone())
        } else {
            Err(TsFileError::InvalidArgument(
                "RestorableTsFileIOWriter has no data".into(),
            ))
        }
    }
}
