// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/page/TimePageReader.java#TimePageReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/page/ValuePageReader.java#ValuePageReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/page/AbstractAlignedPageReader.java#AbstractAlignedPageReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/page/AlignedPageReader.java#AlignedPageReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/chunk/AbstractAlignedChunkReader.java#AbstractAlignedChunkReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/reader/chunk/AlignedChunkReader.java#AlignedChunkReader

use crate::compress::uncompress;
use crate::constant::MetaMarker;
use crate::encoding::get_decoder_by_type;
use crate::enums::{TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::header::{ChunkHeader, PageHeader};
use crate::metadata::TimeRange;
use crate::reader::{Chunk, TsValue};
use crate::utils::io::read_i32_slice;

/// Columnar batch of aligned rows decoded from an aligned page.
///
/// Each row `r` has timestamp `times[r]` and one `Option<TsValue>` per sub-measurement in `columns[c][r]`.
#[derive(Debug, Clone, PartialEq)]
pub struct AlignedBatchData {
    pub times: Vec<i64>,
    pub data_types: Vec<Option<TSDataType>>,
    pub columns: Vec<Vec<Option<TsValue>>>,
}

impl AlignedBatchData {
    pub fn new(data_types: Vec<Option<TSDataType>>) -> Self {
        let cols = (0..data_types.len()).map(|_| Vec::new()).collect();
        Self {
            times: Vec::new(),
            data_types,
            columns: cols,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.times.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.times.is_empty()
    }
}

/// Decodes timestamps from an aligned time page (`TimePageReader.java`).
#[derive(Debug, Clone)]
pub struct TimePageReader {
    pub page_header: PageHeader,
    pub time_encoding: TSEncoding,
    pub uncompressed_data: Vec<u8>,
    pub delete_intervals: Vec<TimeRange>,
}

impl TimePageReader {
    pub fn new(
        page_header: PageHeader,
        uncompressed_data: Vec<u8>,
        time_encoding: TSEncoding,
        delete_intervals: Vec<TimeRange>,
    ) -> Self {
        Self {
            page_header,
            time_encoding,
            uncompressed_data,
            delete_intervals,
        }
    }

    #[inline]
    pub fn is_deleted(&self, timestamp: i64) -> bool {
        self.delete_intervals
            .iter()
            .any(|r| timestamp >= r.min && timestamp <= r.max)
    }

    /// Decodes all timestamps in this time page in order.
    pub fn read_all_timestamps(&self) -> Result<Vec<i64>> {
        let mut buf = self.uncompressed_data.as_slice();
        let mut dec = get_decoder_by_type(self.time_encoding, TSDataType::Int64)?;
        let cap = self
            .page_header
            .statistics
            .as_ref()
            .map(|s| s.count() as usize)
            .unwrap_or(0);
        let mut times = Vec::with_capacity(cap);
        while dec.has_next(&mut buf)? {
            times.push(dec.read_i64(&mut buf)?);
        }
        Ok(times)
    }
}

/// Decodes one value column from an aligned value page (`ValuePageReader.java`).
#[derive(Debug, Clone)]
pub struct ValuePageReader {
    pub page_header: PageHeader,
    pub data_type: TSDataType,
    pub value_encoding: TSEncoding,
    pub uncompressed_data: Vec<u8>,
    pub delete_intervals: Vec<TimeRange>,
}

impl ValuePageReader {
    pub fn new(
        page_header: PageHeader,
        uncompressed_data: Vec<u8>,
        data_type: TSDataType,
        value_encoding: TSEncoding,
        delete_intervals: Vec<TimeRange>,
    ) -> Self {
        Self {
            page_header,
            data_type,
            value_encoding,
            uncompressed_data,
            delete_intervals,
        }
    }

    #[inline]
    pub fn is_deleted(&self, timestamp: i64) -> bool {
        self.delete_intervals
            .iter()
            .any(|r| timestamp >= r.min && timestamp <= r.max)
    }

    /// Decodes all values aligned to `timestamps`, returning `None` for null or deleted positions.
    pub fn read_all_values(&self, timestamps: &[i64]) -> Result<Vec<Option<TsValue>>> {
        let mut cursor = self.uncompressed_data.as_slice();
        let size = read_i32_slice(&mut cursor)? as usize;
        let bitmap_len = size.div_ceil(8);
        if cursor.len() < bitmap_len {
            return Err(TsFileError::UnexpectedEof {
                needed: bitmap_len,
                remaining: cursor.len(),
            });
        }
        let bitmap = &cursor[..bitmap_len];
        let mut val_buf = &cursor[bitmap_len..];

        let mut val_dec = get_decoder_by_type(self.value_encoding, self.data_type)?;
        let row_count = timestamps.len().min(size);
        let mut out = Vec::with_capacity(timestamps.len());

        for (i, &t) in timestamps.iter().enumerate().take(row_count) {
            let not_null = (bitmap[i / 8] & (0x80u8 >> (i % 8))) != 0;
            if not_null {
                let v = read_typed_value(&mut *val_dec, self.data_type, &mut val_buf)?;
                if self.is_deleted(t) {
                    out.push(None);
                } else {
                    out.push(Some(v));
                }
            } else {
                out.push(None);
            }
        }
        // Pad if timestamps had more rows than bitmap size (defensive).
        while out.len() < timestamps.len() {
            out.push(None);
        }
        Ok(out)
    }
}

pub(crate) fn read_typed_value(
    val_dec: &mut dyn crate::encoding::Decoder,
    data_type: TSDataType,
    value_buf: &mut &[u8],
) -> Result<TsValue> {
    match data_type {
        TSDataType::Boolean => Ok(TsValue::Boolean(val_dec.read_bool(value_buf)?)),
        TSDataType::Int32 => Ok(TsValue::Int32(val_dec.read_i32(value_buf)?)),
        TSDataType::Date => Ok(TsValue::Date(val_dec.read_i32(value_buf)?)),
        TSDataType::Int64 => Ok(TsValue::Int64(val_dec.read_i64(value_buf)?)),
        TSDataType::Timestamp => Ok(TsValue::Timestamp(val_dec.read_i64(value_buf)?)),
        TSDataType::Float => Ok(TsValue::Float(val_dec.read_f32(value_buf)?)),
        TSDataType::Double => Ok(TsValue::Double(val_dec.read_f64(value_buf)?)),
        TSDataType::Text => Ok(TsValue::Text(val_dec.read_binary(value_buf)?)),
        TSDataType::String => Ok(TsValue::String(val_dec.read_binary(value_buf)?)),
        TSDataType::Blob | TSDataType::Object => Ok(TsValue::Blob(val_dec.read_binary(value_buf)?)),
        other => Err(TsFileError::InvalidArgument(format!(
            "unsupported value data type: {other:?}"
        ))),
    }
}

/// Reads one aligned page (1 time page + N optional value pages) (`AlignedPageReader.java`).
#[derive(Debug, Clone)]
pub struct AlignedPageReader {
    pub time_page_reader: TimePageReader,
    pub value_page_readers: Vec<Option<ValuePageReader>>,
    pub value_data_types: Vec<Option<TSDataType>>,
    pub ignore_all_null_rows: bool,
}

impl AlignedPageReader {
    pub fn new(
        time_page_reader: TimePageReader,
        value_page_readers: Vec<Option<ValuePageReader>>,
        value_data_types: Vec<Option<TSDataType>>,
        ignore_all_null_rows: bool,
    ) -> Self {
        Self {
            time_page_reader,
            value_page_readers,
            value_data_types,
            ignore_all_null_rows,
        }
    }

    /// Decodes all satisfied rows in this aligned page.
    pub fn get_all_satisfied_page_data(&self) -> Result<AlignedBatchData> {
        let times = self.time_page_reader.read_all_timestamps()?;
        let col_count = self.value_page_readers.len();

        let mut raw_cols: Vec<Vec<Option<TsValue>>> = Vec::with_capacity(col_count);
        for reader_opt in &self.value_page_readers {
            match reader_opt {
                Some(vr) => raw_cols.push(vr.read_all_values(&times)?),
                None => raw_cols.push(vec![None; times.len()]),
            }
        }

        let mut batch = AlignedBatchData::new(self.value_data_types.clone());
        for (row_idx, &t) in times.iter().enumerate() {
            if self.time_page_reader.is_deleted(t) {
                continue;
            }
            let has_non_null = raw_cols.iter().any(|col| col[row_idx].is_some());
            if self.ignore_all_null_rows && !has_non_null {
                continue;
            }
            batch.times.push(t);
            for (c, col) in raw_cols.iter().enumerate() {
                batch.columns[c].push(col[row_idx].clone());
            }
        }
        Ok(batch)
    }
}

fn page_deleted(page_header: &PageHeader, delete_intervals: &[TimeRange]) -> bool {
    if delete_intervals.is_empty() {
        return false;
    }
    let Some(stats) = page_header.statistics.as_ref() else {
        return false;
    };
    let start = stats.start_time();
    let end = stats.end_time();
    delete_intervals
        .iter()
        .any(|r| r.min <= start && r.max >= end)
}

/// Aligned chunk reader (`AlignedChunkReader.java` / `AbstractAlignedChunkReader.java`).
#[derive(Debug, Clone)]
pub struct AlignedChunkReader {
    pub time_chunk_header: ChunkHeader,
    pub value_chunk_headers: Vec<Option<ChunkHeader>>,
    page_readers: Vec<AlignedPageReader>,
    next_idx: usize,
}

impl AlignedChunkReader {
    /// Constructs an `AlignedChunkReader` with `ignore_all_null_rows = true` (tree-model default,
    /// matching Java `AlignedChunkReader`).
    pub fn new(time_chunk: &Chunk, value_chunks: &[Option<Chunk>]) -> Result<Self> {
        Self::with_options(time_chunk, value_chunks, true)
    }

    /// Constructs an `AlignedChunkReader` with explicit `ignore_all_null_rows`
    /// (`false` for table-model `TableAlignedChunkReader`).
    pub fn with_options(
        time_chunk: &Chunk,
        value_chunks: &[Option<Chunk>],
        ignore_all_null_rows: bool,
    ) -> Result<Self> {
        let single_page = MetaMarker::is_single_page_chunk(time_chunk.header.chunk_type);
        let mut time_buf = time_chunk.data.as_slice();
        let mut val_bufs: Vec<Option<&[u8]>> = value_chunks
            .iter()
            .map(|vc| vc.as_ref().map(|c| c.data.as_slice()))
            .collect();
        let value_chunk_headers: Vec<Option<ChunkHeader>> = value_chunks
            .iter()
            .map(|vc| vc.as_ref().map(|c| c.header.clone()))
            .collect();
        let value_data_types: Vec<Option<TSDataType>> = value_chunks
            .iter()
            .map(|vc| vc.as_ref().map(|c| c.header.data_type))
            .collect();

        let mut page_readers = Vec::new();
        while !time_buf.is_empty() {
            let time_page_header = if single_page {
                PageHeader::deserialize_with_chunk_statistics(
                    &mut time_buf,
                    &time_chunk.statistics,
                )?
            } else {
                PageHeader::deserialize(&mut time_buf, time_chunk.header.data_type, true)?
            };

            let mut raw_val_headers: Vec<Option<PageHeader>> =
                Vec::with_capacity(value_chunks.len());
            let mut all_null_headers = true;
            for (i, vc_opt) in value_chunks.iter().enumerate() {
                if let (Some(vc), Some(vbuf)) = (vc_opt, val_bufs[i].as_mut()) {
                    all_null_headers = false;
                    let vph = if single_page {
                        PageHeader::deserialize_with_chunk_statistics(vbuf, &vc.statistics)?
                    } else {
                        PageHeader::deserialize(vbuf, vc.header.data_type, true)?
                    };
                    raw_val_headers.push(Some(vph));
                } else {
                    raw_val_headers.push(None);
                }
            }

            let time_comp_len = time_page_header.compressed_size as usize;
            if time_buf.len() < time_comp_len {
                return Err(TsFileError::UnexpectedEof {
                    needed: time_comp_len,
                    remaining: time_buf.len(),
                });
            }
            let time_comp = &time_buf[..time_comp_len];
            time_buf = &time_buf[time_comp_len..];

            if ignore_all_null_rows && all_null_headers {
                // Skip all value page payloads as well (none exist when all_null_headers).
                continue;
            }

            let time_uncompressed = if time_page_header.uncompressed_size == 0 {
                Vec::new()
            } else {
                uncompress(
                    time_chunk.header.compression_type,
                    time_comp,
                    Some(time_page_header.uncompressed_size as usize),
                )?
            };

            let mut value_page_readers: Vec<Option<ValuePageReader>> =
                Vec::with_capacity(value_chunks.len());
            let mut is_all_null = true;

            for (i, vph_opt) in raw_val_headers.into_iter().enumerate() {
                let Some(vph) = vph_opt else {
                    value_page_readers.push(None);
                    continue;
                };
                let vc = value_chunks[i]
                    .as_ref()
                    .expect("value chunk must exist when page header exists");
                let vbuf = val_bufs[i]
                    .as_mut()
                    .expect("value buf must exist when page header exists");
                let v_comp_len = vph.compressed_size as usize;
                if vbuf.len() < v_comp_len {
                    return Err(TsFileError::UnexpectedEof {
                        needed: v_comp_len,
                        remaining: vbuf.len(),
                    });
                }
                let v_comp = &vbuf[..v_comp_len];
                *vbuf = &vbuf[v_comp_len..];

                if vph.uncompressed_size == 0 || page_deleted(&vph, &vc.delete_intervals) {
                    value_page_readers.push(None);
                    continue;
                }

                let v_uncompressed = uncompress(
                    vc.header.compression_type,
                    v_comp,
                    Some(vph.uncompressed_size as usize),
                )?;
                is_all_null = false;
                value_page_readers.push(Some(ValuePageReader::new(
                    vph,
                    v_uncompressed,
                    vc.header.data_type,
                    vc.header.encoding_type,
                    vc.delete_intervals.clone(),
                )));
            }

            if ignore_all_null_rows && is_all_null {
                continue;
            }

            let time_page_reader = TimePageReader::new(
                time_page_header,
                time_uncompressed,
                time_chunk.header.encoding_type,
                time_chunk.delete_intervals.clone(),
            );
            page_readers.push(AlignedPageReader::new(
                time_page_reader,
                value_page_readers,
                value_data_types.clone(),
                ignore_all_null_rows,
            ));
        }

        Ok(Self {
            time_chunk_header: time_chunk.header.clone(),
            value_chunk_headers,
            page_readers,
            next_idx: 0,
        })
    }

    #[inline]
    pub fn has_next_satisfied_page(&self) -> bool {
        self.next_idx < self.page_readers.len()
    }

    pub fn next_page_data(&mut self) -> Result<Option<AlignedBatchData>> {
        if self.next_idx >= self.page_readers.len() {
            return Ok(None);
        }
        let batch = self.page_readers[self.next_idx].get_all_satisfied_page_data()?;
        self.next_idx += 1;
        Ok(Some(batch))
    }

    pub fn page_count(&self) -> usize {
        self.page_readers.len()
    }
}
