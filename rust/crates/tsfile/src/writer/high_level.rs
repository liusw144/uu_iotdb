// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/TsFileWriter.java#TsFileWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/v4/ITsFileWriter.java#ITsFileWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/v4/TsFileTreeWriter.java#TsFileTreeWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/v4/TsFileTableWriter.java#TsFileTableWriter

use std::collections::{BTreeMap, HashMap};
use std::path::{Path as FsPath, PathBuf};

use crate::config::TSFileConfig;
use crate::device_id::{DeviceID, StringArrayDeviceID};
use crate::enums::ColumnCategory;
use crate::error::{Result, TsFileError};
use crate::metadata::{MeasurementSchema, TableSchema};
use crate::reader::TsValue;
use crate::writer::chunk::{AlignedChunkWriter, ChunkWriter};
use crate::writer::file::TsFileIOWriter;
use crate::writer::record::{Tablet, TsRecord};

enum DeviceGroupWriter {
    NonAligned(BTreeMap<String, ChunkWriter>),
    Aligned {
        schema_names: Vec<String>,
        writer: Box<AlignedChunkWriter>,
    },
}

/// High-level tree-model TsFile writer (`TsFileWriter.java` / `TsFileTreeWriter.java`).
pub struct TsFileWriter {
    io_writer: TsFileIOWriter,
    config: TSFileConfig,
    /// Registered non-aligned schemas: device -> (measurement -> schema).
    nonaligned_schemas: BTreeMap<DeviceID, BTreeMap<String, MeasurementSchema>>,
    /// Registered aligned schemas: device -> ordered schemas.
    aligned_schemas: BTreeMap<DeviceID, Vec<MeasurementSchema>>,
    /// Active buffered chunk group writers.
    groups: BTreeMap<DeviceID, DeviceGroupWriter>,
    closed: bool,
}

impl TsFileWriter {
    pub fn new(path: impl AsRef<FsPath>) -> Result<Self> {
        Self::with_config(Some(path.as_ref().to_path_buf()), TSFileConfig::default())
    }

    pub fn in_memory() -> Result<Self> {
        Self::with_config(None, TSFileConfig::default())
    }

    pub fn with_config(file_path: Option<PathBuf>, config: TSFileConfig) -> Result<Self> {
        let io_writer = TsFileIOWriter::with_config(file_path, config.clone())?;
        Ok(Self {
            io_writer,
            config,
            nonaligned_schemas: BTreeMap::new(),
            aligned_schemas: BTreeMap::new(),
            groups: BTreeMap::new(),
            closed: false,
        })
    }

    pub fn add_property(&mut self, key: impl Into<String>, value: Option<Vec<u8>>) {
        self.io_writer.add_property(key, value);
    }

    /// Registers a non-aligned timeseries `(device_id, schema)`.
    pub fn register_timeseries(
        &mut self,
        device_id: &str,
        schema: MeasurementSchema,
    ) -> Result<()> {
        let dev = DeviceID::from_path_str(device_id)?;
        if self.aligned_schemas.contains_key(&dev) {
            return Err(TsFileError::InvalidArgument(format!(
                "device '{device_id}' is already registered as aligned"
            )));
        }
        self.nonaligned_schemas
            .entry(dev)
            .or_default()
            .insert(schema.measurement_name.clone(), schema);
        Ok(())
    }

    /// Registers an aligned device with its ordered sub-measurement schemas.
    pub fn register_aligned_timeseries(
        &mut self,
        device_id: &str,
        schemas: Vec<MeasurementSchema>,
    ) -> Result<()> {
        let dev = DeviceID::from_path_str(device_id)?;
        if self.nonaligned_schemas.contains_key(&dev) {
            return Err(TsFileError::InvalidArgument(format!(
                "device '{device_id}' is already registered as non-aligned"
            )));
        }
        self.aligned_schemas.insert(dev, schemas);
        Ok(())
    }

    /// Writes a single-timestamp `TsRecord` to a registered device (non-aligned or aligned).
    pub fn write_record(&mut self, record: &TsRecord) -> Result<()> {
        if self.closed {
            return Err(TsFileError::InvalidArgument(
                "TsFileWriter already closed".into(),
            ));
        }
        let dev = DeviceID::from_path_str(&record.device_id)?;

        if let Some(schemas) = self.aligned_schemas.get(&dev).cloned() {
            let group = self.get_or_create_aligned_group(&dev, &schemas)?;
            if let DeviceGroupWriter::Aligned {
                schema_names,
                writer,
            } = group
            {
                let mut by_name: HashMap<&str, &TsValue> =
                    HashMap::with_capacity(record.points.len());
                for (m, v) in &record.points {
                    by_name.insert(m.as_str(), v);
                }
                let row: Vec<Option<&TsValue>> = schema_names
                    .iter()
                    .map(|name| by_name.get(name.as_str()).copied())
                    .collect();
                writer.write_row(record.time, &row)?;
            }
            return Ok(());
        }

        let dev_schemas = self.nonaligned_schemas.get(&dev).cloned().ok_or_else(|| {
            TsFileError::InvalidArgument(format!("device '{}' is not registered", record.device_id))
        })?;
        let cfg = self.config.clone();
        let group = self.get_or_create_nonaligned_group(&dev);
        if let DeviceGroupWriter::NonAligned(writers) = group {
            for (m, v) in &record.points {
                if !writers.contains_key(m) {
                    let schema = dev_schemas.get(m).ok_or_else(|| {
                        TsFileError::InvalidArgument(format!(
                            "measurement '{m}' not registered for device '{}'",
                            record.device_id
                        ))
                    })?;
                    writers.insert(m.clone(), ChunkWriter::with_config(schema.clone(), &cfg)?);
                }
                writers.get_mut(m).unwrap().write(record.time, v)?;
            }
        }
        Ok(())
    }

    /// Writes a tree-model `Tablet` to a registered device (non-aligned or aligned).
    pub fn write_tree(&mut self, tablet: &Tablet) -> Result<()> {
        if self.closed {
            return Err(TsFileError::InvalidArgument(
                "TsFileWriter already closed".into(),
            ));
        }
        if tablet.is_empty() {
            return Ok(());
        }
        let dev = DeviceID::from_path_str(&tablet.insert_target_name)?;

        if let Some(schemas) = self.aligned_schemas.get(&dev).cloned() {
            let group = self.get_or_create_aligned_group(&dev, &schemas)?;
            if let DeviceGroupWriter::Aligned {
                schema_names,
                writer,
            } = group
            {
                let col_map: HashMap<&str, usize> = tablet
                    .schemas
                    .iter()
                    .enumerate()
                    .map(|(i, s)| (s.measurement_name.as_str(), i))
                    .collect();
                let schema_to_tablet_col: Vec<Option<usize>> = schema_names
                    .iter()
                    .map(|name| col_map.get(name.as_str()).copied())
                    .collect();

                for r in 0..tablet.row_count() {
                    let t = tablet.timestamps[r];
                    let row: Vec<Option<&TsValue>> = schema_to_tablet_col
                        .iter()
                        .map(|opt_c| opt_c.and_then(|c| tablet.columns[c][r].as_ref()))
                        .collect();
                    writer.write_row(t, &row)?;
                }
            }
            return Ok(());
        }

        let dev_schemas = self.nonaligned_schemas.get(&dev).cloned().ok_or_else(|| {
            TsFileError::InvalidArgument(format!(
                "device '{}' is not registered",
                tablet.insert_target_name
            ))
        })?;
        let cfg = self.config.clone();
        let group = self.get_or_create_nonaligned_group(&dev);
        if let DeviceGroupWriter::NonAligned(writers) = group {
            for (c, col_schema) in tablet.schemas.iter().enumerate() {
                let m = &col_schema.measurement_name;
                if !writers.contains_key(m) {
                    let schema = dev_schemas.get(m).ok_or_else(|| {
                        TsFileError::InvalidArgument(format!(
                            "measurement '{m}' not registered for device '{}'",
                            tablet.insert_target_name
                        ))
                    })?;
                    writers.insert(m.clone(), ChunkWriter::with_config(schema.clone(), &cfg)?);
                }
                let cw = writers.get_mut(m).unwrap();
                for r in 0..tablet.row_count() {
                    if let Some(ref val) = tablet.columns[c][r] {
                        cw.write(tablet.timestamps[r], val)?;
                    }
                }
            }
        }
        Ok(())
    }

    fn get_or_create_nonaligned_group(&mut self, dev: &DeviceID) -> &mut DeviceGroupWriter {
        self.groups
            .entry(dev.clone())
            .or_insert_with(|| DeviceGroupWriter::NonAligned(BTreeMap::new()))
    }

    fn get_or_create_aligned_group(
        &mut self,
        dev: &DeviceID,
        schemas: &[MeasurementSchema],
    ) -> Result<&mut DeviceGroupWriter> {
        if !self.groups.contains_key(dev) {
            let schema_names = schemas.iter().map(|s| s.measurement_name.clone()).collect();
            let writer = Box::new(AlignedChunkWriter::with_config(
                schemas.to_vec(),
                &self.config,
            )?);
            self.groups.insert(
                dev.clone(),
                DeviceGroupWriter::Aligned {
                    schema_names,
                    writer,
                },
            );
        }
        Ok(self.groups.get_mut(dev).unwrap())
    }

    /// Flushes all buffered chunk groups to the underlying `TsFileIOWriter`.
    pub fn flush_all_chunk_groups(&mut self) -> Result<()> {
        let groups = std::mem::take(&mut self.groups);
        for (dev, group) in groups {
            match group {
                DeviceGroupWriter::NonAligned(mut writers) => {
                    let mut finished = Vec::new();
                    for cw in writers.values_mut() {
                        if let Some(sc) = cw.finish_chunk()? {
                            finished.push(sc);
                        }
                    }
                    if !finished.is_empty() {
                        self.io_writer.start_chunk_group(dev)?;
                        for sc in &finished {
                            self.io_writer.write_chunk(sc)?;
                        }
                        self.io_writer.end_chunk_group()?;
                    }
                }
                DeviceGroupWriter::Aligned { mut writer, .. } => {
                    if let Some((tc, vcs)) = writer.finish_chunks()? {
                        self.io_writer.start_chunk_group(dev)?;
                        self.io_writer.write_aligned_chunks(&tc, &vcs)?;
                        self.io_writer.end_chunk_group()?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Flushes all buffered data and finalizes the TsFile, returning the complete file bytes.
    pub fn close(&mut self) -> Result<Vec<u8>> {
        if self.closed {
            return self.io_writer.end_file();
        }
        self.flush_all_chunk_groups()?;
        self.closed = true;
        self.io_writer.end_file()
    }
}

/// High-level TsFile v4 table-model writer (`TsFileTableWriter.java` / `ITsFileWriter.java`).
pub struct TsFileTableWriter {
    io_writer: TsFileIOWriter,
    config: TSFileConfig,
    tables: BTreeMap<String, TableSchema>,
    /// Per-device aligned writers grouped by lowercased table name.
    device_writers: BTreeMap<DeviceID, (Vec<String>, AlignedChunkWriter)>,
    closed: bool,
}

impl TsFileTableWriter {
    pub fn new(path: impl AsRef<FsPath>, table_schema: TableSchema) -> Result<Self> {
        Self::with_config(
            Some(path.as_ref().to_path_buf()),
            table_schema,
            TSFileConfig::default(),
        )
    }

    pub fn in_memory(table_schema: TableSchema) -> Result<Self> {
        Self::with_config(None, table_schema, TSFileConfig::default())
    }

    pub fn with_config(
        file_path: Option<PathBuf>,
        table_schema: TableSchema,
        config: TSFileConfig,
    ) -> Result<Self> {
        let mut io_writer = TsFileIOWriter::with_config(file_path, config.clone())?;
        let lower_name = table_schema.table_name.to_ascii_lowercase();
        io_writer.add_table_schema(table_schema.clone());
        let mut tables = BTreeMap::new();
        tables.insert(lower_name, table_schema);
        Ok(Self {
            io_writer,
            config,
            tables,
            device_writers: BTreeMap::new(),
            closed: false,
        })
    }

    /// Registers an additional `TableSchema` in the same TsFile.
    pub fn register_table(&mut self, table_schema: TableSchema) {
        let lower_name = table_schema.table_name.to_ascii_lowercase();
        self.io_writer.add_table_schema(table_schema.clone());
        self.tables.insert(lower_name, table_schema);
    }

    pub fn add_property(&mut self, key: impl Into<String>, value: Option<Vec<u8>>) {
        self.io_writer.add_property(key, value);
    }

    /// Writes a table-model `Tablet`, routing rows to per-device aligned chunk writers by TAG tuple.
    pub fn write(&mut self, tablet: &Tablet) -> Result<()> {
        if self.closed {
            return Err(TsFileError::InvalidArgument(
                "TsFileTableWriter already closed".into(),
            ));
        }
        if tablet.is_empty() {
            return Ok(());
        }
        let lower_table = tablet.insert_target_name.to_ascii_lowercase();
        let table_schema = self.tables.get(&lower_table).cloned().ok_or_else(|| {
            TsFileError::InvalidArgument(format!(
                "table '{}' is not registered",
                tablet.insert_target_name
            ))
        })?;

        // Build tablet column index lookup (case-insensitive).
        let tablet_col_idx: HashMap<String, usize> = tablet
            .schemas
            .iter()
            .enumerate()
            .map(|(i, s)| (s.measurement_name.to_ascii_lowercase(), i))
            .collect();

        // Partition table schema into ordered TAG columns and FIELD columns.
        let mut tag_tablet_indices: Vec<Option<usize>> = Vec::new();
        let mut field_schemas: Vec<MeasurementSchema> = Vec::new();
        let mut field_tablet_indices: Vec<Option<usize>> = Vec::new();

        for (i, cs) in table_schema.column_schemas.iter().enumerate() {
            let cat = table_schema
                .column_categories
                .get(i)
                .copied()
                .unwrap_or(ColumnCategory::Field);
            let lower_col = cs.measurement_name.to_ascii_lowercase();
            let t_idx = tablet_col_idx.get(&lower_col).copied();
            match cat {
                ColumnCategory::Tag => tag_tablet_indices.push(t_idx),
                ColumnCategory::Field | ColumnCategory::Attribute => {
                    field_schemas.push(cs.clone());
                    field_tablet_indices.push(t_idx);
                }
                ColumnCategory::Time => {}
            }
        }

        let field_names: Vec<String> = field_schemas
            .iter()
            .map(|s| s.measurement_name.clone())
            .collect();

        for r in 0..tablet.row_count() {
            let mut segments: Vec<Option<String>> =
                Vec::with_capacity(1 + tag_tablet_indices.len());
            segments.push(Some(lower_table.clone()));
            for &t_idx_opt in &tag_tablet_indices {
                let tag_str = t_idx_opt.and_then(|c| {
                    tablet.columns[c][r].as_ref().map(|v| match v {
                        TsValue::String(b) | TsValue::Text(b) => {
                            String::from_utf8_lossy(b.values()).into_owned()
                        }
                        other => format!("{other:?}"),
                    })
                });
                segments.push(tag_str);
            }
            let dev = DeviceID::StringArray(StringArrayDeviceID::from_segments(segments)?);

            if !self.device_writers.contains_key(&dev) {
                let acw = AlignedChunkWriter::with_config(field_schemas.clone(), &self.config)?;
                self.device_writers
                    .insert(dev.clone(), (field_names.clone(), acw));
            }
            let (_, acw) = self.device_writers.get_mut(&dev).unwrap();
            let row: Vec<Option<&TsValue>> = field_tablet_indices
                .iter()
                .map(|opt_c| opt_c.and_then(|c| tablet.columns[c][r].as_ref()))
                .collect();
            acw.write_row(tablet.timestamps[r], &row)?;
        }

        Ok(())
    }

    pub fn flush_all_chunk_groups(&mut self) -> Result<()> {
        let writers = std::mem::take(&mut self.device_writers);
        for (dev, (_, mut acw)) in writers {
            if let Some((tc, vcs)) = acw.finish_chunks()? {
                self.io_writer.start_chunk_group(dev)?;
                self.io_writer.write_aligned_chunks(&tc, &vcs)?;
                self.io_writer.end_chunk_group()?;
            }
        }
        Ok(())
    }

    pub fn close(&mut self) -> Result<Vec<u8>> {
        if self.closed {
            return self.io_writer.end_file();
        }
        self.flush_all_chunk_groups()?;
        self.closed = true;
        self.io_writer.end_file()
    }
}
