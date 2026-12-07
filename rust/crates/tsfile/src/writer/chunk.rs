// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/chunk/ChunkWriterImpl.java#ChunkWriterImpl
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/chunk/TimeChunkWriter.java#TimeChunkWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/chunk/ValueChunkWriter.java#ValueChunkWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/chunk/AlignedChunkWriterImpl.java#AlignedChunkWriterImpl

use crate::config::TSFileConfig;
use crate::constant::TsFileConstant;
use crate::enums::{CompressionType, TSDataType, TSEncoding};
use crate::error::Result;
use crate::header::ChunkHeader;
use crate::metadata::MeasurementSchema;
use crate::reader::TsValue;
use crate::statistics::Statistics;
use crate::writer::page::{PageWriter, TimePageWriter, ValuePageWriter};

/// Completed chunk ready to be written into a TsFile stream.
#[derive(Debug, Clone)]
pub struct SerializedChunk {
    pub header: ChunkHeader,
    pub data: Vec<u8>,
    pub statistics: Statistics,
    pub num_of_pages: usize,
}

impl SerializedChunk {
    /// Serializes `ChunkHeader || chunk_data` into bytes matching `TsFileIOWriter.writeChunk`.
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.header.serialized_size() + self.data.len());
        let _ = self.header.serialize(&mut out);
        out.extend_from_slice(&self.data);
        out
    }
}

/// Inserts `first_stats` into `page_buffer` at `insert_pos` when transitioning from 1 page to 2+ pages.
fn insert_first_page_statistics(
    page_buffer: &mut Vec<u8>,
    insert_pos: usize,
    first_stats: &Statistics,
) {
    let mut stats_bytes = Vec::new();
    let _ = first_stats.serialize(&mut stats_bytes);
    let tail = page_buffer.split_off(insert_pos);
    page_buffer.extend_from_slice(&stats_bytes);
    page_buffer.extend_from_slice(&tail);
}

/// Non-aligned chunk writer (`ChunkWriterImpl.java`).
pub struct ChunkWriter {
    schema: MeasurementSchema,
    time_encoding: TSEncoding,
    page_writer: PageWriter,
    page_buffer: Vec<u8>,
    statistics: Statistics,
    first_page_statistics: Option<Statistics>,
    size_without_statistic: usize,
    num_of_pages: usize,
    max_page_size_in_bytes: usize,
    max_points_in_page: usize,
    value_count_in_one_page_for_next_check: usize,
}

impl ChunkWriter {
    pub fn new(schema: MeasurementSchema) -> Result<Self> {
        Self::with_config(schema, &TSFileConfig::default())
    }

    pub fn with_config(schema: MeasurementSchema, cfg: &TSFileConfig) -> Result<Self> {
        let page_writer = PageWriter::new(
            schema.data_type,
            schema.encoding,
            cfg.time_encoding,
            schema.compression_type,
        )?;
        let statistics = Statistics::new_by_type(schema.data_type)?;
        Ok(Self {
            schema,
            time_encoding: cfg.time_encoding,
            page_writer,
            page_buffer: Vec::new(),
            statistics,
            first_page_statistics: None,
            size_without_statistic: 0,
            num_of_pages: 0,
            max_page_size_in_bytes: cfg.page_size_in_byte,
            max_points_in_page: cfg.max_number_of_points_in_page,
            value_count_in_one_page_for_next_check: cfg.page_check_size_threshold,
        })
    }

    pub fn schema(&self) -> &MeasurementSchema {
        &self.schema
    }

    pub fn write(&mut self, time: i64, value: &TsValue) -> Result<()> {
        self.page_writer.write(time, value)?;
        self.check_page_size_and_may_open_new_page()?;
        Ok(())
    }

    fn check_page_size_and_may_open_new_page(&mut self) -> Result<()> {
        let pts = self.page_writer.point_number() as usize;
        if pts >= self.max_points_in_page {
            self.seal_current_page()?;
            return Ok(());
        }
        if pts >= self.value_count_in_one_page_for_next_check {
            let mem = self.page_writer.estimate_max_mem_size();
            if mem >= self.max_page_size_in_bytes {
                self.seal_current_page()?;
            } else {
                // Mirror Java's adaptive next-check heuristic.
                let next_check = (pts * self.max_page_size_in_bytes)
                    .checked_div(mem)
                    .map_or(pts * 2, |v| v.max(pts + 1));
                self.value_count_in_one_page_for_next_check =
                    next_check.min(self.max_points_in_page);
            }
        }
        Ok(())
    }

    /// Seals the current in-progress page into `page_buffer`.
    pub fn seal_current_page(&mut self) -> Result<()> {
        if self.page_writer.point_number() == 0 {
            return Ok(());
        }
        let page_stats = self.page_writer.statistics().clone();
        if self.num_of_pages == 0 {
            self.size_without_statistic = self
                .page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, true)?;
            self.first_page_statistics = Some(page_stats.clone());
        } else if self.num_of_pages == 1 {
            if let Some(first_stats) = self.first_page_statistics.take() {
                insert_first_page_statistics(
                    &mut self.page_buffer,
                    self.size_without_statistic,
                    &first_stats,
                );
            }
            self.page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, false)?;
        } else {
            self.page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, false)?;
        }
        self.statistics.merge_statistics(&page_stats)?;
        self.num_of_pages += 1;
        self.page_writer.reset()?;
        self.value_count_in_one_page_for_next_check =
            TSFileConfig::default().page_check_size_threshold;
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.statistics.count() + self.page_writer.point_number() == 0
    }

    /// Seals any pending page, builds a `SerializedChunk`, and resets the writer for reuse.
    pub fn finish_chunk(&mut self) -> Result<Option<SerializedChunk>> {
        self.seal_current_page()?;
        if self.num_of_pages == 0 || self.page_buffer.is_empty() {
            return Ok(None);
        }
        let data = std::mem::take(&mut self.page_buffer);
        let header = ChunkHeader::new(
            self.schema.measurement_name.clone(),
            data.len() as i32,
            self.schema.data_type,
            self.schema.compression_type,
            self.schema.encoding,
            self.num_of_pages as i32,
            0,
        );
        let stats = std::mem::replace(
            &mut self.statistics,
            Statistics::new_by_type(self.schema.data_type)?,
        );
        let pages = self.num_of_pages;
        self.num_of_pages = 0;
        self.size_without_statistic = 0;
        self.first_page_statistics = None;
        self.page_writer = PageWriter::new(
            self.schema.data_type,
            self.schema.encoding,
            self.time_encoding,
            self.schema.compression_type,
        )?;
        Ok(Some(SerializedChunk {
            header,
            data,
            statistics: stats,
            num_of_pages: pages,
        }))
    }
}

/// Aligned time column chunk writer (`TimeChunkWriter.java`).
pub struct TimeChunkWriter {
    encoding: TSEncoding,
    compressor: CompressionType,
    page_writer: TimePageWriter,
    page_buffer: Vec<u8>,
    statistics: Statistics,
    first_page_statistics: Option<Statistics>,
    size_without_statistic: usize,
    num_of_pages: usize,
}

impl TimeChunkWriter {
    pub fn new(encoding: TSEncoding, compressor: CompressionType) -> Result<Self> {
        Ok(Self {
            encoding,
            compressor,
            page_writer: TimePageWriter::new(encoding, compressor)?,
            page_buffer: Vec::new(),
            statistics: Statistics::new_by_type(TSDataType::Vector)?,
            first_page_statistics: None,
            size_without_statistic: 0,
            num_of_pages: 0,
        })
    }

    pub fn write(&mut self, time: i64) -> Result<()> {
        self.page_writer.write(time)
    }

    pub fn current_page_point_number(&self) -> i32 {
        self.page_writer.point_number()
    }

    pub fn estimate_current_page_mem_size(&self) -> usize {
        self.page_writer.estimate_max_mem_size()
    }

    pub fn seal_current_page(&mut self) -> Result<()> {
        if self.page_writer.point_number() == 0 {
            return Ok(());
        }
        let page_stats = self.page_writer.statistics().clone();
        if self.num_of_pages == 0 {
            self.size_without_statistic = self
                .page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, true)?;
            self.first_page_statistics = Some(page_stats.clone());
        } else if self.num_of_pages == 1 {
            if let Some(first_stats) = self.first_page_statistics.take() {
                insert_first_page_statistics(
                    &mut self.page_buffer,
                    self.size_without_statistic,
                    &first_stats,
                );
            }
            self.page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, false)?;
        } else {
            self.page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, false)?;
        }
        self.statistics.merge_statistics(&page_stats)?;
        self.num_of_pages += 1;
        self.page_writer.reset()?;
        Ok(())
    }

    pub fn finish_chunk(&mut self) -> Result<Option<SerializedChunk>> {
        self.seal_current_page()?;
        if self.num_of_pages == 0 || self.page_buffer.is_empty() {
            return Ok(None);
        }
        let data = std::mem::take(&mut self.page_buffer);
        let header = ChunkHeader::new(
            String::new(),
            data.len() as i32,
            TSDataType::Vector,
            self.compressor,
            self.encoding,
            self.num_of_pages as i32,
            TsFileConstant::TIME_COLUMN_MASK,
        );
        let stats = std::mem::replace(
            &mut self.statistics,
            Statistics::new_by_type(TSDataType::Vector)?,
        );
        let pages = self.num_of_pages;
        self.num_of_pages = 0;
        self.size_without_statistic = 0;
        self.first_page_statistics = None;
        self.page_writer = TimePageWriter::new(self.encoding, self.compressor)?;
        Ok(Some(SerializedChunk {
            header,
            data,
            statistics: stats,
            num_of_pages: pages,
        }))
    }
}

/// Aligned value column chunk writer (`ValueChunkWriter.java`).
pub struct ValueChunkWriter {
    schema: MeasurementSchema,
    page_writer: ValuePageWriter,
    page_buffer: Vec<u8>,
    statistics: Statistics,
    first_page_statistics: Option<Statistics>,
    size_without_statistic: usize,
    num_of_pages: usize,
}

impl ValueChunkWriter {
    pub fn new(schema: MeasurementSchema) -> Result<Self> {
        let page_writer =
            ValuePageWriter::new(schema.data_type, schema.encoding, schema.compression_type)?;
        let statistics = Statistics::new_by_type(schema.data_type)?;
        Ok(Self {
            schema,
            page_writer,
            page_buffer: Vec::new(),
            statistics,
            first_page_statistics: None,
            size_without_statistic: 0,
            num_of_pages: 0,
        })
    }

    pub fn schema(&self) -> &MeasurementSchema {
        &self.schema
    }

    pub fn write(&mut self, time: i64, value: Option<&TsValue>) -> Result<()> {
        self.page_writer.write(time, value)
    }

    pub fn estimate_current_page_mem_size(&self) -> usize {
        self.page_writer.estimate_max_mem_size()
    }

    pub fn seal_current_page(&mut self) -> Result<()> {
        if self.page_writer.row_count() == 0 {
            return Ok(());
        }
        let has_non_null = self.page_writer.point_number() > 0;
        let page_stats = self.page_writer.statistics().clone();

        if self.num_of_pages == 0 {
            if has_non_null {
                self.first_page_statistics = Some(page_stats.clone());
            }
            self.size_without_statistic = self
                .page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, true)?;
        } else if self.num_of_pages == 1 {
            if let Some(first_stats) = self.first_page_statistics.take() {
                insert_first_page_statistics(
                    &mut self.page_buffer,
                    self.size_without_statistic,
                    &first_stats,
                );
            }
            self.page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, false)?;
        } else {
            self.page_writer
                .write_page_header_and_data_into_buff(&mut self.page_buffer, false)?;
        }

        if has_non_null {
            self.statistics.merge_statistics(&page_stats)?;
        }
        self.num_of_pages += 1;
        self.page_writer.reset()?;
        Ok(())
    }

    /// Finishes the value chunk. Note: if all rows across all pages were null (`statistics.count() == 0`),
    /// TsFile writes an empty chunk (`data = []`, `num_of_pages = 0` / empty statistics) or skips it in metadata.
    pub fn finish_chunk(&mut self) -> Result<SerializedChunk> {
        self.seal_current_page()?;
        let data = if self.statistics.count() == 0 {
            self.page_buffer.clear();
            Vec::new()
        } else {
            std::mem::take(&mut self.page_buffer)
        };
        let pages = if data.is_empty() {
            0
        } else {
            self.num_of_pages
        };
        let header = ChunkHeader::new(
            self.schema.measurement_name.clone(),
            data.len() as i32,
            self.schema.data_type,
            self.schema.compression_type,
            self.schema.encoding,
            pages as i32,
            TsFileConstant::VALUE_COLUMN_MASK,
        );
        let stats = std::mem::replace(
            &mut self.statistics,
            Statistics::new_by_type(self.schema.data_type)?,
        );
        self.num_of_pages = 0;
        self.size_without_statistic = 0;
        self.first_page_statistics = None;
        self.page_writer = ValuePageWriter::new(
            self.schema.data_type,
            self.schema.encoding,
            self.schema.compression_type,
        )?;
        Ok(SerializedChunk {
            header,
            data,
            statistics: stats,
            num_of_pages: pages,
        })
    }
}

/// Aligned chunk writer coordinating 1 `TimeChunkWriter` + N `ValueChunkWriter`s (`AlignedChunkWriterImpl.java`).
pub struct AlignedChunkWriter {
    time_writer: TimeChunkWriter,
    value_writers: Vec<ValueChunkWriter>,
    max_page_size_in_bytes: usize,
    max_points_in_page: usize,
}

impl AlignedChunkWriter {
    pub fn new(schemas: Vec<MeasurementSchema>) -> Result<Self> {
        Self::with_config(schemas, &TSFileConfig::default())
    }

    pub fn with_config(schemas: Vec<MeasurementSchema>, cfg: &TSFileConfig) -> Result<Self> {
        let time_writer = TimeChunkWriter::new(cfg.time_encoding, cfg.compressor)?;
        let mut value_writers = Vec::with_capacity(schemas.len());
        for s in schemas {
            value_writers.push(ValueChunkWriter::new(s)?);
        }
        Ok(Self {
            time_writer,
            value_writers,
            max_page_size_in_bytes: cfg.page_size_in_byte,
            max_points_in_page: cfg.max_number_of_points_in_page,
        })
    }

    /// Writes one aligned row (`timestamp`, slice of `Option<&TsValue>` matching schema order).
    pub fn write_row(&mut self, time: i64, values: &[Option<&TsValue>]) -> Result<()> {
        self.time_writer.write(time)?;
        for (i, vw) in self.value_writers.iter_mut().enumerate() {
            let v = values.get(i).copied().flatten();
            vw.write(time, v)?;
        }
        self.check_page_size_and_may_open_new_page()?;
        Ok(())
    }

    fn check_page_size_and_may_open_new_page(&mut self) -> Result<()> {
        let pts = self.time_writer.current_page_point_number() as usize;
        if pts >= self.max_points_in_page {
            self.seal_current_page()?;
            return Ok(());
        }
        let max_mem = self
            .value_writers
            .iter()
            .map(|vw| vw.estimate_current_page_mem_size())
            .fold(
                self.time_writer.estimate_current_page_mem_size(),
                usize::max,
            );
        if max_mem >= self.max_page_size_in_bytes {
            self.seal_current_page()?;
        }
        Ok(())
    }

    pub fn seal_current_page(&mut self) -> Result<()> {
        if self.time_writer.current_page_point_number() == 0 {
            return Ok(());
        }
        self.time_writer.seal_current_page()?;
        for vw in &mut self.value_writers {
            vw.seal_current_page()?;
        }
        Ok(())
    }

    /// Finishes the aligned chunk group, returning `(time_chunk, value_chunks)`.
    pub fn finish_chunks(&mut self) -> Result<Option<(SerializedChunk, Vec<SerializedChunk>)>> {
        self.seal_current_page()?;
        let Some(time_chunk) = self.time_writer.finish_chunk()? else {
            return Ok(None);
        };
        let mut value_chunks = Vec::with_capacity(self.value_writers.len());
        for vw in &mut self.value_writers {
            value_chunks.push(vw.finish_chunk()?);
        }
        Ok(Some((time_chunk, value_chunks)))
    }
}
