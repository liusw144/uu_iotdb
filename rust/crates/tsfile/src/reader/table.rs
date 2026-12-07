// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/v4/ITsFileReader.java#ITsFileReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/v4/DeviceTableModelReader.java#DeviceTableModelReader
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/query/executor/TableQueryExecutor.java#TableQueryExecutor
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/query/dataset/TableResultSet.java#TableResultSet

use std::collections::{BTreeMap, HashMap};
use std::path::Path;

use crate::device_id::DeviceID;
use crate::enums::{ColumnCategory, TSDataType};
use crate::error::{Result, TsFileError};
use crate::metadata::TableSchema;
use crate::reader::aligned::AlignedChunkReader;
use crate::reader::{Chunk, TsFileSequenceReader, TsValue};
use crate::utils::binary::Binary;

/// Metadata describing columns returned by a `TableResultSet` (`ResultSetMetadata.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResultSetMetadata {
    pub table_name: String,
    pub column_names: Vec<String>,
    pub data_types: Vec<TSDataType>,
    pub column_categories: Vec<ColumnCategory>,
}

impl ResultSetMetadata {
    /// Returns the 0-based index of a column (case-insensitive).
    pub fn column_index(&self, name: &str) -> Option<usize> {
        let lower = name.to_ascii_lowercase();
        self.column_names
            .iter()
            .position(|c| c.to_ascii_lowercase() == lower)
    }

    #[inline]
    pub fn column_count(&self) -> usize {
        self.column_names.len()
    }
}

/// One row returned from a TsFile v4 table query.
#[derive(Debug, Clone, PartialEq)]
pub struct TableRow {
    pub time: i64,
    pub values: Vec<Option<TsValue>>,
}

/// Cursor-based result set for TsFile v4 table queries (`TableResultSet.java`).
#[derive(Debug, Clone)]
pub struct TableResultSet {
    metadata: ResultSetMetadata,
    rows: Vec<TableRow>,
    cursor: Option<usize>,
}

impl TableResultSet {
    pub fn new(metadata: ResultSetMetadata, rows: Vec<TableRow>) -> Self {
        Self {
            metadata,
            rows,
            cursor: None,
        }
    }

    #[inline]
    pub fn metadata(&self) -> &ResultSetMetadata {
        &self.metadata
    }

    #[inline]
    pub fn rows(&self) -> &[TableRow] {
        &self.rows
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Advances to the next row, returning `true` if a row is available.
    pub fn next_row(&mut self) -> bool {
        let next = match self.cursor {
            None => 0,
            Some(i) => i + 1,
        };
        if next < self.rows.len() {
            self.cursor = Some(next);
            true
        } else {
            self.cursor = Some(self.rows.len());
            false
        }
    }

    /// Returns the current row (valid after `next_row()` returns `true`).
    pub fn current(&self) -> Option<&TableRow> {
        self.cursor.and_then(|i| self.rows.get(i))
    }

    /// Returns the current row's timestamp.
    pub fn current_time(&self) -> Option<i64> {
        self.current().map(|r| r.time)
    }

    /// Returns the current row's value at 0-based column index `col_idx`.
    pub fn get_value(&self, col_idx: usize) -> Option<&TsValue> {
        self.current()
            .and_then(|r| r.values.get(col_idx))
            .and_then(|v| v.as_ref())
    }

    /// Returns the current row's value for `column_name` (case-insensitive).
    pub fn get_value_by_name(&self, column_name: &str) -> Option<&TsValue> {
        let idx = self.metadata.column_index(column_name)?;
        self.get_value(idx)
    }

    /// Returns `true` if the column value in the current row is null.
    pub fn is_null(&self, col_idx: usize) -> bool {
        self.get_value(col_idx).is_none()
    }

    pub fn get_string(&self, col_idx: usize) -> Option<String> {
        match self.get_value(col_idx)? {
            TsValue::String(b) | TsValue::Text(b) => {
                Some(String::from_utf8_lossy(b.values()).into_owned())
            }
            _ => None,
        }
    }

    pub fn get_i32(&self, col_idx: usize) -> Option<i32> {
        match self.get_value(col_idx)? {
            TsValue::Int32(v) | TsValue::Date(v) => Some(*v),
            _ => None,
        }
    }

    pub fn get_i64(&self, col_idx: usize) -> Option<i64> {
        match self.get_value(col_idx)? {
            TsValue::Int64(v) | TsValue::Timestamp(v) => Some(*v),
            _ => None,
        }
    }

    pub fn get_f32(&self, col_idx: usize) -> Option<f32> {
        match self.get_value(col_idx)? {
            TsValue::Float(v) => Some(*v),
            _ => None,
        }
    }

    pub fn get_f64(&self, col_idx: usize) -> Option<f64> {
        match self.get_value(col_idx)? {
            TsValue::Double(v) => Some(*v),
            _ => None,
        }
    }

    pub fn get_bool(&self, col_idx: usize) -> Option<bool> {
        match self.get_value(col_idx)? {
            TsValue::Boolean(v) => Some(*v),
            _ => None,
        }
    }
}

/// High-level TsFile v4 table-model reader (`DeviceTableModelReader.java`).
#[derive(Debug, Clone)]
pub struct DeviceTableModelReader {
    reader: TsFileSequenceReader,
}

impl DeviceTableModelReader {
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let reader = TsFileSequenceReader::open(path)?;
        Ok(Self { reader })
    }

    pub fn from_sequence_reader(reader: TsFileSequenceReader) -> Self {
        Self { reader }
    }

    #[inline]
    pub fn sequence_reader(&self) -> &TsFileSequenceReader {
        &self.reader
    }

    /// Mirrors `ITsFileReader.getAllTableSchema()`.
    pub fn get_all_table_schemas(&self) -> Vec<&TableSchema> {
        self.reader.table_schema_map().values().collect()
    }

    /// Mirrors `ITsFileReader.getTableSchemas(String)` (case-insensitive).
    pub fn get_table_schema(&self, table_name: &str) -> Option<&TableSchema> {
        self.reader
            .table_schema_map()
            .get(&table_name.to_ascii_lowercase())
    }

    /// Mirrors `ITsFileReader.getTsFileProperties()`.
    pub fn tsfile_properties(&self) -> &BTreeMap<String, Option<Vec<u8>>> {
        &self.reader.file_metadata().ts_file_properties
    }

    /// Mirrors `ITsFileReader.query(tableName, columnNames, startTime, endTime)`.
    pub fn query(
        &self,
        table_name: &str,
        column_names: &[&str],
        start_time: i64,
        end_time: i64,
    ) -> Result<TableResultSet> {
        self.query_with_tag_predicate(table_name, column_names, start_time, end_time, |_| true)
    }

    /// Executes a table query with an optional device-level TAG predicate (for device pruning).
    pub fn query_with_tag_predicate<F>(
        &self,
        table_name: &str,
        column_names: &[&str],
        start_time: i64,
        end_time: i64,
        mut tag_predicate: F,
    ) -> Result<TableResultSet>
    where
        F: FnMut(&DeviceID) -> bool,
    {
        let lower_table = table_name.to_ascii_lowercase();
        let table_schema = self
            .reader
            .table_schema_map()
            .get(&lower_table)
            .ok_or_else(|| {
                TsFileError::InvalidArgument(format!("table not found: {table_name}"))
            })?;

        // Build column lookup: lowercase name -> (schema_idx, tag_ordinal_if_tag)
        let mut col_lookup: HashMap<String, (usize, Option<usize>)> =
            HashMap::with_capacity(table_schema.column_schemas.len());
        let mut tag_ordinal = 0usize;
        for (idx, cs) in table_schema.column_schemas.iter().enumerate() {
            let cat = table_schema
                .column_categories
                .get(idx)
                .copied()
                .unwrap_or(ColumnCategory::Field);
            let ord = if cat == ColumnCategory::Tag {
                let o = tag_ordinal;
                tag_ordinal += 1;
                Some(o)
            } else {
                None
            };
            col_lookup.insert(cs.measurement_name.to_ascii_lowercase(), (idx, ord));
        }

        enum ProjectedCol {
            Tag { tag_index: usize },
            Field { lower_name: String },
        }

        let mut projected = Vec::with_capacity(column_names.len());
        let mut out_names = Vec::with_capacity(column_names.len());
        let mut out_types = Vec::with_capacity(column_names.len());
        let mut out_cats = Vec::with_capacity(column_names.len());

        for &col in column_names {
            let lower_col = col.to_ascii_lowercase();
            let &(schema_idx, tag_ord) = col_lookup.get(&lower_col).ok_or_else(|| {
                TsFileError::InvalidArgument(format!(
                    "column '{col}' not found in table '{table_name}'"
                ))
            })?;
            let cs = &table_schema.column_schemas[schema_idx];
            let cat = table_schema
                .column_categories
                .get(schema_idx)
                .copied()
                .unwrap_or(ColumnCategory::Field);
            out_names.push(col.to_string());
            out_types.push(cs.data_type);
            out_cats.push(cat);
            match tag_ord {
                Some(ti) => projected.push(ProjectedCol::Tag { tag_index: ti }),
                None => projected.push(ProjectedCol::Field {
                    lower_name: lower_col,
                }),
            }
        }

        let metadata = ResultSetMetadata {
            table_name: table_name.to_string(),
            column_names: out_names,
            data_types: out_types,
            column_categories: out_cats,
        };

        let devices = self.reader.devices_for_table(&lower_table)?;
        let mut rows = Vec::new();

        for device_id in devices {
            if !tag_predicate(&device_id) {
                continue;
            }

            // Pre-extract TAG values for this device from StringArrayDeviceID segments[1..].
            let tag_values_for_device: Vec<Option<TsValue>> = match &device_id {
                DeviceID::StringArray(sad) => sad
                    .segments()
                    .iter()
                    .skip(1)
                    .map(|seg| {
                        seg.as_ref()
                            .map(|s| TsValue::String(Binary::from_str_utf8(s)))
                    })
                    .collect(),
                DeviceID::Plain(_) => Vec::new(),
            };

            let aligned_cms = self.reader.get_aligned_chunk_metadata(&device_id, false)?;
            for acm in aligned_cms {
                // Chunk-level time-range pruning.
                let chunk_start = acm.time_chunk_metadata.statistics.start_time();
                let chunk_end = acm.time_chunk_metadata.statistics.end_time();
                if chunk_end < start_time || chunk_start > end_time {
                    continue;
                }

                let time_chunk = self.reader.read_mem_chunk(&acm.time_chunk_metadata)?;
                // Map lowercase field name -> index into value_chunks
                let mut field_chunk_index: HashMap<String, usize> = HashMap::new();
                let mut value_chunks: Vec<Option<Chunk>> =
                    Vec::with_capacity(acm.value_chunk_metadata_list.len());

                for vcm_opt in &acm.value_chunk_metadata_list {
                    if let Some(vcm) = vcm_opt {
                        let vc = self.reader.read_mem_chunk(vcm)?;
                        let idx = value_chunks.len();
                        field_chunk_index
                            .insert(vc.header.measurement_id.to_ascii_lowercase(), idx);
                        value_chunks.push(Some(vc));
                    } else {
                        value_chunks.push(None);
                    }
                }

                // Table model preserves rows even if all projected/present field values are null.
                let mut acr = AlignedChunkReader::with_options(&time_chunk, &value_chunks, false)?;
                while let Some(bd) = acr.next_page_data()? {
                    for (row_idx, &t) in bd.times.iter().enumerate() {
                        if t < start_time || t > end_time {
                            continue;
                        }
                        let mut row_vals = Vec::with_capacity(projected.len());
                        for p in &projected {
                            match p {
                                ProjectedCol::Tag { tag_index } => {
                                    let val =
                                        tag_values_for_device.get(*tag_index).cloned().flatten();
                                    row_vals.push(val);
                                }
                                ProjectedCol::Field { lower_name } => {
                                    let val = field_chunk_index
                                        .get(lower_name)
                                        .and_then(|&ci| bd.columns[ci][row_idx].clone());
                                    row_vals.push(val);
                                }
                            }
                        }
                        rows.push(TableRow {
                            time: t,
                            values: row_vals,
                        });
                    }
                }
            }
        }

        Ok(TableResultSet::new(metadata, rows))
    }
}
