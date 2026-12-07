// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/query/executor/TsFileExecutor.java#TsFileExecutor
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/series/PaginationController.java#PaginationController
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/chunk/ChunkReader.java#ChunkReader

use serde_json::{json, Value};

use crate::compress::uncompress;
use crate::config::TSFileConfig;
use crate::constant::MetaMarker;
use crate::device_id::DeviceID;
use crate::enums::TSDataType;
use crate::error::{Result, TsFileError};
use crate::filter::Filter;
use crate::header::PageHeader;
use crate::reader::aligned::{AlignedPageReader, TimePageReader, ValuePageReader};
use crate::reader::{Chunk, PageReader, TsFileSequenceReader, TsValue};

/// Pagination controls (`PaginationController.java`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Pagination {
    pub offset: usize,
    pub limit: Option<usize>,
}

impl Pagination {
    pub const fn unlimited() -> Self {
        Self {
            offset: 0,
            limit: None,
        }
    }

    pub const fn new(offset: usize, limit: Option<usize>) -> Self {
        Self { offset, limit }
    }
}

/// Statistics about how many chunks and pages were scanned vs skipped via Statistics pushdown.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct QueryStats {
    pub chunks_scanned: usize,
    pub chunks_skipped: usize,
    pub pages_scanned: usize,
    pub pages_skipped: usize,
}

/// Result of querying a single `(device, measurement)` series.
#[derive(Debug, Clone, PartialEq)]
pub struct SeriesQueryResult {
    pub device: String,
    pub measurement: String,
    pub data_type: TSDataType,
    pub points: Vec<(i64, Option<TsValue>)>,
    pub stats: QueryStats,
}

impl SeriesQueryResult {
    /// Converts to the canonical JSON format produced by `java-harness query-tsfile`.
    pub fn to_canonical_json(&self) -> Value {
        let pts: Vec<Value> = self
            .points
            .iter()
            .map(|(t, v)| {
                let vj = match v {
                    Some(tv) => tv.to_canonical_json(),
                    None => Value::Null,
                };
                json!([*t, vj])
            })
            .collect();
        json!({
            "device": self.device,
            "measurement": self.measurement,
            "type": self.data_type.as_java_name(),
            "points": pts,
        })
    }
}

impl TsFileSequenceReader {
    /// Queries a single `(device, measurement)` series with optional filter pushdown
    /// (chunk/page Statistics pruning) and `offset`/`limit` pagination.
    ///
    /// Works transparently for both non-aligned and aligned devices.
    pub fn query_series(
        &self,
        device_id: &DeviceID,
        measurement: &str,
        filter: Option<&Filter>,
        pagination: Pagination,
    ) -> Result<SeriesQueryResult> {
        let Some((start, end)) = self.find_device_measurement_node_range(device_id)? else {
            return Err(TsFileError::InvalidArgument(format!(
                "device not found: {device_id}"
            )));
        };
        let is_aligned = self.is_measurement_root_aligned_pub(start, end)?;

        let mut stats = QueryStats::default();
        let mut points: Vec<(i64, Option<TsValue>)> = Vec::new();
        let mut skipped_offset = 0usize;
        let max_rows = pagination.limit;

        if !is_aligned {
            let cm_map = self.read_chunk_metadata_in_device(device_id)?;
            let cms = cm_map.get(measurement).ok_or_else(|| {
                TsFileError::InvalidArgument(format!(
                    "measurement '{measurement}' not found in device '{device_id}'"
                ))
            })?;
            let data_type = cms
                .first()
                .map(|c| c.data_type)
                .ok_or_else(|| TsFileError::InvalidArgument("empty chunk metadata list".into()))?;

            'chunks: for cm in cms {
                if let Some(f) = filter {
                    if !f.satisfy_statistics(&cm.statistics) {
                        stats.chunks_skipped += 1;
                        continue;
                    }
                }
                stats.chunks_scanned += 1;
                let chunk = self.read_mem_chunk(cm)?;
                let pages = decode_nonaligned_pages_with_filter(&chunk, filter, &mut stats)?;
                for page in pages {
                    let all_pass = filter.is_none_or(|f| {
                        page.page_header
                            .statistics
                            .as_ref()
                            .is_some_and(|s| f.all_satisfy_statistics(s))
                    });
                    let batch = page.get_all_satisfied_page_data()?;
                    for (t, v) in batch.times.into_iter().zip(batch.values) {
                        if !all_pass {
                            if let Some(f) = filter {
                                if !f.satisfy_point(t, v.as_ref()) {
                                    continue;
                                }
                            }
                        }
                        if skipped_offset < pagination.offset {
                            skipped_offset += 1;
                            continue;
                        }
                        points.push((t, v));
                        if max_rows.is_some_and(|lim| points.len() >= lim) {
                            break 'chunks;
                        }
                    }
                }
            }

            Ok(SeriesQueryResult {
                device: device_id.to_string(),
                measurement: measurement.to_string(),
                data_type,
                points,
                stats,
            })
        } else {
            let aligned_cms = self.get_aligned_chunk_metadata(device_id, false)?;
            // Find the target measurement index and data type across aligned chunks.
            let mut target_type: Option<TSDataType> = None;
            for acm in &aligned_cms {
                for vcm in acm.value_chunk_metadata_list.iter().flatten() {
                    if vcm.measurement_uid == measurement {
                        target_type = Some(vcm.data_type);
                        break;
                    }
                }
                if target_type.is_some() {
                    break;
                }
            }
            let data_type = target_type.ok_or_else(|| {
                TsFileError::InvalidArgument(format!(
                    "aligned measurement '{measurement}' not found in device '{device_id}'"
                ))
            })?;

            'aligned_chunks: for acm in &aligned_cms {
                let target_vcm = acm
                    .value_chunk_metadata_list
                    .iter()
                    .flatten()
                    .find(|v| v.measurement_uid == measurement);

                // Chunk-level pruning using time statistics + (if non-null-only filter) value statistics.
                if let Some(f) = filter {
                    let ts = &acm.time_chunk_metadata.statistics;
                    if !f.satisfy_start_end_time(ts.start_time(), ts.end_time()) {
                        stats.chunks_skipped += 1;
                        continue;
                    }
                    if !f.may_match_null() {
                        match target_vcm {
                            None => {
                                stats.chunks_skipped += 1;
                                continue;
                            }
                            Some(vcm) if !f.satisfy_statistics(&vcm.statistics) => {
                                stats.chunks_skipped += 1;
                                continue;
                            }
                            _ => {}
                        }
                    }
                }

                stats.chunks_scanned += 1;
                let time_chunk = self.read_mem_chunk(&acm.time_chunk_metadata)?;
                let value_chunk = match target_vcm {
                    Some(vcm) => Some(self.read_mem_chunk(vcm)?),
                    None => None,
                };

                let pages = decode_aligned_single_col_pages_with_filter(
                    &time_chunk,
                    value_chunk.as_ref(),
                    filter,
                    &mut stats,
                )?;

                for page in pages {
                    let batch = page.get_all_satisfied_page_data()?;
                    for (row_idx, &t) in batch.times.iter().enumerate() {
                        let v = &batch.columns[0][row_idx];
                        if let Some(f) = filter {
                            if !f.satisfy_point(t, v.as_ref()) {
                                continue;
                            }
                        }
                        if skipped_offset < pagination.offset {
                            skipped_offset += 1;
                            continue;
                        }
                        points.push((t, v.clone()));
                        if max_rows.is_some_and(|lim| points.len() >= lim) {
                            break 'aligned_chunks;
                        }
                    }
                }
            }

            Ok(SeriesQueryResult {
                device: device_id.to_string(),
                measurement: measurement.to_string(),
                data_type,
                points,
                stats,
            })
        }
    }
}

fn decode_nonaligned_pages_with_filter(
    chunk: &Chunk,
    filter: Option<&Filter>,
    stats: &mut QueryStats,
) -> Result<Vec<PageReader>> {
    let mut buf = chunk.data.as_slice();
    let single_page = MetaMarker::is_single_page_chunk(chunk.header.chunk_type);
    let time_encoding = TSFileConfig::default().time_encoding;
    let mut out = Vec::new();

    while !buf.is_empty() {
        let page_header = if single_page {
            PageHeader::deserialize_with_chunk_statistics(&mut buf, &chunk.statistics)?
        } else {
            PageHeader::deserialize(&mut buf, chunk.header.data_type, true)?
        };
        let comp_len = page_header.compressed_size as usize;
        if buf.len() < comp_len {
            return Err(TsFileError::UnexpectedEof {
                needed: comp_len,
                remaining: buf.len(),
            });
        }
        let comp_bytes = &buf[..comp_len];
        buf = &buf[comp_len..];

        if page_header.uncompressed_size == 0 {
            continue;
        }
        if let (Some(f), Some(pstats)) = (filter, page_header.statistics.as_ref()) {
            if !f.satisfy_statistics(pstats) {
                stats.pages_skipped += 1;
                continue;
            }
        }
        stats.pages_scanned += 1;
        let uncompressed = uncompress(
            chunk.header.compression_type,
            comp_bytes,
            Some(page_header.uncompressed_size as usize),
        )?;
        out.push(PageReader::new(
            page_header,
            uncompressed,
            chunk.header.data_type,
            chunk.header.encoding_type,
            time_encoding,
            chunk.delete_intervals.clone(),
        ));
    }
    Ok(out)
}

fn decode_aligned_single_col_pages_with_filter(
    time_chunk: &Chunk,
    value_chunk: Option<&Chunk>,
    filter: Option<&Filter>,
    stats: &mut QueryStats,
) -> Result<Vec<AlignedPageReader>> {
    let single_page = MetaMarker::is_single_page_chunk(time_chunk.header.chunk_type);
    let mut time_buf = time_chunk.data.as_slice();
    let mut val_buf = value_chunk.map(|c| c.data.as_slice());
    let val_dt = value_chunk.map(|c| c.header.data_type);
    let mut out = Vec::new();

    while !time_buf.is_empty() {
        let time_ph = if single_page {
            PageHeader::deserialize_with_chunk_statistics(&mut time_buf, &time_chunk.statistics)?
        } else {
            PageHeader::deserialize(&mut time_buf, time_chunk.header.data_type, true)?
        };
        let val_ph = if let (Some(vc), Some(vb)) = (value_chunk, val_buf.as_mut()) {
            let h = if single_page {
                PageHeader::deserialize_with_chunk_statistics(vb, &vc.statistics)?
            } else {
                PageHeader::deserialize(vb, vc.header.data_type, true)?
            };
            Some(h)
        } else {
            None
        };

        let t_comp_len = time_ph.compressed_size as usize;
        if time_buf.len() < t_comp_len {
            return Err(TsFileError::UnexpectedEof {
                needed: t_comp_len,
                remaining: time_buf.len(),
            });
        }
        let t_comp = &time_buf[..t_comp_len];
        time_buf = &time_buf[t_comp_len..];

        let v_comp_slice = if let (Some(vph), Some(vb)) = (val_ph.as_ref(), val_buf.as_mut()) {
            let v_comp_len = vph.compressed_size as usize;
            if vb.len() < v_comp_len {
                return Err(TsFileError::UnexpectedEof {
                    needed: v_comp_len,
                    remaining: vb.len(),
                });
            }
            let s = &vb[..v_comp_len];
            *vb = &vb[v_comp_len..];
            Some(s)
        } else {
            None
        };

        // Page-level Statistics pruning before decompression.
        if let Some(f) = filter {
            if let Some(tstats) = time_ph.statistics.as_ref() {
                if !f.satisfy_start_end_time(tstats.start_time(), tstats.end_time()) {
                    stats.pages_skipped += 1;
                    continue;
                }
            }
            if !f.may_match_null() {
                match val_ph.as_ref() {
                    None => {
                        stats.pages_skipped += 1;
                        continue;
                    }
                    Some(vph) if vph.uncompressed_size == 0 => {
                        stats.pages_skipped += 1;
                        continue;
                    }
                    Some(vph) => {
                        if let Some(vstats) = vph.statistics.as_ref() {
                            if !f.satisfy_statistics(vstats) {
                                stats.pages_skipped += 1;
                                continue;
                            }
                        }
                    }
                }
            }
        }

        stats.pages_scanned += 1;
        let time_uncompressed = if time_ph.uncompressed_size == 0 {
            Vec::new()
        } else {
            uncompress(
                time_chunk.header.compression_type,
                t_comp,
                Some(time_ph.uncompressed_size as usize),
            )?
        };
        let vpr = match (value_chunk, val_ph, v_comp_slice) {
            (Some(vc), Some(vph), Some(v_comp)) if vph.uncompressed_size > 0 => {
                let v_uncompressed = uncompress(
                    vc.header.compression_type,
                    v_comp,
                    Some(vph.uncompressed_size as usize),
                )?;
                Some(ValuePageReader::new(
                    vph,
                    v_uncompressed,
                    vc.header.data_type,
                    vc.header.encoding_type,
                    vc.delete_intervals.clone(),
                ))
            }
            _ => None,
        };

        let tpr = TimePageReader::new(
            time_ph,
            time_uncompressed,
            time_chunk.header.encoding_type,
            time_chunk.delete_intervals.clone(),
        );
        // Keep rows where value may be null when querying aligned series (matching dump-tsfile / ValueIsNull).
        out.push(AlignedPageReader::new(tpr, vec![vpr], vec![val_dt], false));
    }

    Ok(out)
}
