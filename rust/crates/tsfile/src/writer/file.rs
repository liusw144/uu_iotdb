// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/writer/TsFileIOWriter.java#TsFileIOWriter
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/file/metadata/MetadataIndexConstructor.java#MetadataIndexConstructor
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/write/writer/tsmiterator/TSMIterator.java#TSMIterator

use std::collections::{BTreeMap, VecDeque};
use std::path::{Path as FsPath, PathBuf};

use crate::config::TSFileConfig;
use crate::constant::{MetaMarker, TsFileConstant};
use crate::device_id::DeviceID;
use crate::encrypt::{
    EncryptAlgorithm, EncryptConfig, PROP_ENCRYPT_IV, PROP_ENCRYPT_KEY_CHECK, PROP_ENCRYPT_TYPE,
};
use crate::enums::{MetadataIndexNodeType, TSDataType};
use crate::error::{Result, TsFileError};
use crate::header::ChunkGroupHeader;
use crate::metadata::{
    ChunkGroupMetadata, ChunkMetadata, DeviceMetadataIndexEntry, MeasurementMetadataIndexEntry,
    MetadataIndexEntry, MetadataIndexNode, TableSchema, TimeseriesMetadata, TsFileMetadata,
};
use crate::utils::bloom_filter::BloomFilter;
use crate::utils::io::{write_i32, write_u8};
use crate::writer::chunk::SerializedChunk;

/// Low-level TsFile file & metadata index writer (`TsFileIOWriter.java`).
pub struct TsFileIOWriter {
    file_path: Option<PathBuf>,
    buf: Vec<u8>,
    config: TSFileConfig,
    current_device: Option<DeviceID>,
    current_chunk_metadata_list: Vec<ChunkMetadata>,
    chunk_group_metadata_list: Vec<ChunkGroupMetadata>,
    table_schema_map: BTreeMap<String, TableSchema>,
    ts_file_properties: BTreeMap<String, Option<Vec<u8>>>,
    encrypt_config: Option<EncryptConfig>,
    closed: bool,
}

impl TsFileIOWriter {
    /// Creates a new TsFile writer that writes to `path` on `end_file()`.
    pub fn new(path: impl AsRef<FsPath>) -> Result<Self> {
        Self::with_config(Some(path.as_ref().to_path_buf()), TSFileConfig::default())
    }

    /// Creates an in-memory TsFile writer (returns the completed TsFile bytes from `end_file()`).
    pub fn in_memory() -> Result<Self> {
        Self::with_config(None, TSFileConfig::default())
    }

    pub fn with_config(file_path: Option<PathBuf>, config: TSFileConfig) -> Result<Self> {
        let mut buf = Vec::with_capacity(4096);
        // Header: MAGIC ("TsFile") + VERSION_NUMBER (4)
        buf.extend_from_slice(TsFileConstant::MAGIC_BYTES);
        buf.push(TsFileConstant::VERSION_NUMBER);

        Ok(Self {
            file_path,
            buf,
            config,
            current_device: None,
            current_chunk_metadata_list: Vec::new(),
            chunk_group_metadata_list: Vec::new(),
            table_schema_map: BTreeMap::new(),
            ts_file_properties: BTreeMap::new(),
            encrypt_config: None,
            closed: false,
        })
    }

    /// Constructs a `TsFileIOWriter` initialized from a truncated buffer and recovered `ChunkGroupMetadata`.
    pub(crate) fn from_recovered(
        file_path: Option<PathBuf>,
        buf: Vec<u8>,
        chunk_group_metadata_list: Vec<ChunkGroupMetadata>,
        config: TSFileConfig,
    ) -> Self {
        Self {
            file_path,
            buf,
            config,
            current_device: None,
            current_chunk_metadata_list: Vec::new(),
            chunk_group_metadata_list,
            table_schema_map: BTreeMap::new(),
            ts_file_properties: BTreeMap::new(),
            encrypt_config: None,
            closed: false,
        }
    }

    /// Enables transparent chunk-level encryption (AES-128-CTR or SM4-CTR) on this TsFile.
    pub fn set_encryption(&mut self, cfg: EncryptConfig) {
        if cfg.algorithm == EncryptAlgorithm::Unencrypted {
            self.encrypt_config = None;
            return;
        }
        self.ts_file_properties.insert(
            PROP_ENCRYPT_TYPE.to_string(),
            Some(cfg.algorithm.as_property_str().as_bytes().to_vec()),
        );
        self.ts_file_properties
            .insert(PROP_ENCRYPT_IV.to_string(), Some(cfg.iv.to_vec()));
        self.ts_file_properties.insert(
            PROP_ENCRYPT_KEY_CHECK.to_string(),
            Some(cfg.key_check_token().to_vec()),
        );
        self.encrypt_config = Some(cfg);
    }

    #[inline]
    pub fn pos(&self) -> usize {
        self.buf.len()
    }

    #[inline]
    pub fn config(&self) -> &TSFileConfig {
        &self.config
    }

    /// Registers a v4 `TableSchema` in the file metadata (lowercased table name).
    pub fn add_table_schema(&mut self, schema: TableSchema) {
        self.table_schema_map
            .insert(schema.table_name.to_ascii_lowercase(), schema);
    }

    /// Adds a custom key/value property to `TsFileMetadata.ts_file_properties`.
    pub fn add_property(&mut self, key: impl Into<String>, value: Option<Vec<u8>>) {
        self.ts_file_properties.insert(key.into(), value);
    }

    /// Starts a new ChunkGroup for `device_id`, writing its `ChunkGroupHeader`.
    pub fn start_chunk_group(&mut self, device_id: DeviceID) -> Result<usize> {
        if self.closed {
            return Err(TsFileError::InvalidArgument(
                "TsFileIOWriter already closed".into(),
            ));
        }
        self.current_device = Some(device_id.clone());
        self.current_chunk_metadata_list.clear();
        let header = ChunkGroupHeader::new(device_id)?;
        header.serialize(&mut self.buf)
    }

    /// Writes a completed non-aligned or aligned chunk and records its `ChunkMetadata`.
    pub fn write_chunk(&mut self, chunk: &SerializedChunk) -> Result<()> {
        if self.closed {
            return Err(TsFileError::InvalidArgument(
                "TsFileIOWriter already closed".into(),
            ));
        }
        if self.current_device.is_none() {
            return Err(TsFileError::InvalidArgument(
                "write_chunk called before start_chunk_group".into(),
            ));
        }
        let offset = self.buf.len() as i64;
        if let Some(ref enc) = self.encrypt_config {
            let mut hdr = Vec::with_capacity(chunk.header.serialized_size());
            let _ = chunk.header.serialize(&mut hdr);
            let ct = enc.apply_ctr(offset as u64, &chunk.data);
            self.buf.extend_from_slice(&hdr);
            self.buf.extend_from_slice(&ct);
        } else {
            self.buf.extend_from_slice(&chunk.to_bytes());
        }

        let mask = chunk.header.chunk_type
            & (TsFileConstant::TIME_COLUMN_MASK | TsFileConstant::VALUE_COLUMN_MASK);
        let mut cm = ChunkMetadata::new(
            chunk.header.measurement_id.clone(),
            chunk.header.data_type,
            Some(chunk.header.encoding_type),
            Some(chunk.header.compression_type),
            offset,
            chunk.statistics.clone(),
        );
        cm.mask = mask;
        self.current_chunk_metadata_list.push(cm);
        Ok(())
    }

    /// Convenience helper to write an aligned `(time_chunk, value_chunks)` group.
    pub fn write_aligned_chunks(
        &mut self,
        time_chunk: &SerializedChunk,
        value_chunks: &[SerializedChunk],
    ) -> Result<()> {
        self.write_chunk(time_chunk)?;
        for vc in value_chunks {
            self.write_chunk(vc)?;
        }
        Ok(())
    }

    /// Ends the current ChunkGroup (no-op if empty).
    pub fn end_chunk_group(&mut self) -> Result<()> {
        let Some(dev) = self.current_device.take() else {
            return Ok(());
        };
        if self.current_chunk_metadata_list.is_empty() {
            return Ok(());
        }
        let list = std::mem::take(&mut self.current_chunk_metadata_list);
        self.chunk_group_metadata_list.push(ChunkGroupMetadata {
            device: dev,
            chunk_metadata_list: list,
        });
        Ok(())
    }

    /// Finalizes the TsFile: writes `SEPARATOR`, `TimeseriesMetadata`, `MetadataIndexNode` trees,
    /// `TsFileMetadata` (with `BloomFilter` and properties), metadata size, and tail magic.
    ///
    /// If constructed with a file path, persists the bytes to disk. Returns the complete file bytes.
    pub fn end_file(&mut self) -> Result<Vec<u8>> {
        if self.closed {
            return Ok(self.buf.clone());
        }
        self.end_chunk_group()?;
        self.closed = true;

        let meta_offset = self.buf.len() as i64;
        write_u8(MetaMarker::SEPARATOR, &mut self.buf)?;

        // Group ChunkMetadata by (DeviceID, measurement_uid) in sorted TreeMap order (TSMIterator).
        let mut path_count = 0usize;
        let mut grouped: BTreeMap<DeviceID, BTreeMap<String, Vec<ChunkMetadata>>> = BTreeMap::new();
        for cgm in &self.chunk_group_metadata_list {
            path_count += cgm.chunk_metadata_list.len();
            let dev_map = grouped.entry(cgm.device.clone()).or_default();
            for cm in &cgm.chunk_metadata_list {
                dev_map
                    .entry(cm.measurement_uid.clone())
                    .or_default()
                    .push(cm.clone());
            }
        }

        let mut bloom =
            BloomFilter::get_empty_bloom_filter(self.config.bloom_filter_error_rate, path_count);
        let max_degree = self.config.max_degree_of_index_node.max(1);

        let mut device_metadata_index_map: BTreeMap<DeviceID, MetadataIndexNode> = BTreeMap::new();

        for (device_id, measurements) in grouped {
            if measurements.is_empty() {
                continue;
            }
            let mut meas_queue: VecDeque<MetadataIndexNode> = VecDeque::new();
            let mut current_node = MetadataIndexNode::new(MetadataIndexNodeType::LeafMeasurement);

            for (series_idx, (measurement_id, cms)) in measurements.into_iter().enumerate() {
                // Mirror Java FullPath(device_id, measurement_id) for BloomFilter.
                let full_path = format!("{device_id}.{measurement_id}");
                bloom.add_str(&full_path);

                let tsm = TimeseriesMetadata::from_chunks(measurement_id.clone(), cms)?;

                if series_idx % max_degree == 0 {
                    if current_node.children.len() >= max_degree {
                        current_node.end_offset = self.buf.len() as i64;
                        meas_queue.push_back(current_node);
                        current_node =
                            MetadataIndexNode::new(MetadataIndexNodeType::LeafMeasurement);
                    }
                    let entry_name = if tsm.data_type == TSDataType::Vector {
                        String::new()
                    } else {
                        measurement_id.clone()
                    };
                    current_node.children.push(MetadataIndexEntry::Measurement(
                        MeasurementMetadataIndexEntry::new(entry_name, self.buf.len() as i64),
                    ));
                }

                tsm.serialize(&mut self.buf)?;
            }

            current_node.end_offset = self.buf.len() as i64;
            meas_queue.push_back(current_node);

            let root = generate_root_node(
                &mut meas_queue,
                &mut self.buf,
                MetadataIndexNodeType::InternalMeasurement,
                max_degree,
            )?;
            device_metadata_index_map.insert(device_id, root);
        }

        // Split device index nodes by table name (MetadataIndexConstructor.splitDeviceByTable).
        let mut by_table: BTreeMap<String, BTreeMap<DeviceID, MetadataIndexNode>> = BTreeMap::new();
        for (dev, node) in device_metadata_index_map {
            by_table
                .entry(dev.table_name().to_string())
                .or_default()
                .insert(dev, node);
        }

        let mut table_nodes_map: BTreeMap<String, MetadataIndexNode> = BTreeMap::new();
        for (table_name, dev_map) in by_table {
            let root = check_and_build_level_index(dev_map, &mut self.buf, max_degree)?;
            table_nodes_map.insert(table_name, root);
        }

        let mut tsfile_meta = TsFileMetadata::new();
        tsfile_meta.table_metadata_index_node_map = table_nodes_map;
        tsfile_meta.table_schema_map = self.table_schema_map.clone();
        tsfile_meta.meta_offset = meta_offset;
        tsfile_meta.bloom_filter = Some(bloom);

        for (k, v) in &self.ts_file_properties {
            tsfile_meta.ts_file_properties.insert(k.clone(), v.clone());
        }
        // Standard TsFile 2.5.0 unencrypted metadata properties (TsFileIOWriter.java:634-637).
        tsfile_meta
            .ts_file_properties
            .entry("encryptLevel".to_string())
            .or_insert_with(|| Some(b"0".to_vec()));
        tsfile_meta
            .ts_file_properties
            .entry("encryptType".to_string())
            .or_insert_with(|| Some(b"org.apache.tsfile.encrypt.UNENCRYPTED".to_vec()));
        tsfile_meta
            .ts_file_properties
            .entry("encryptKey".to_string())
            .or_insert_with(|| Some(Vec::new()));

        let meta_size = tsfile_meta.serialize(&mut self.buf)? as i32;
        write_i32(meta_size, &mut self.buf)?;
        self.buf.extend_from_slice(TsFileConstant::MAGIC_BYTES);

        if let Some(ref path) = self.file_path {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            std::fs::write(path, &self.buf)?;
        }

        Ok(self.buf.clone())
    }
}

/// Mirrors `MetadataIndexConstructor.checkAndBuildLevelIndex`.
fn check_and_build_level_index(
    device_map: BTreeMap<DeviceID, MetadataIndexNode>,
    out: &mut Vec<u8>,
    max_degree: usize,
) -> Result<MetadataIndexNode> {
    if device_map.len() <= max_degree {
        let mut node = MetadataIndexNode::new(MetadataIndexNodeType::LeafDevice);
        for (dev, sub_node) in device_map {
            node.children
                .push(MetadataIndexEntry::Device(DeviceMetadataIndexEntry::new(
                    dev,
                    out.len() as i64,
                )));
            sub_node.serialize(out)?;
        }
        node.end_offset = out.len() as i64;
        return Ok(node);
    }

    let mut queue: VecDeque<MetadataIndexNode> = VecDeque::new();
    let mut current = MetadataIndexNode::new(MetadataIndexNodeType::LeafDevice);
    for (dev, sub_node) in device_map {
        if current.children.len() >= max_degree {
            current.end_offset = out.len() as i64;
            queue.push_back(current);
            current = MetadataIndexNode::new(MetadataIndexNodeType::LeafDevice);
        }
        current
            .children
            .push(MetadataIndexEntry::Device(DeviceMetadataIndexEntry::new(
                dev,
                out.len() as i64,
            )));
        sub_node.serialize(out)?;
    }
    current.end_offset = out.len() as i64;
    queue.push_back(current);

    let mut root = generate_root_node(
        &mut queue,
        out,
        MetadataIndexNodeType::InternalDevice,
        max_degree,
    )?;
    root.end_offset = out.len() as i64;
    Ok(root)
}

/// Mirrors `MetadataIndexConstructor.generateRootNode`.
fn generate_root_node(
    queue: &mut VecDeque<MetadataIndexNode>,
    out: &mut Vec<u8>,
    node_type: MetadataIndexNodeType,
    max_degree: usize,
) -> Result<MetadataIndexNode> {
    let mut queue_size = queue.len();
    let mut current = MetadataIndexNode::new(node_type);
    while queue_size != 1 {
        for _ in 0..queue_size {
            let child_node = queue
                .pop_front()
                .ok_or_else(|| TsFileError::InvalidArgument("empty metadata index queue".into()))?;
            if current.children.len() >= max_degree {
                current.end_offset = out.len() as i64;
                queue.push_back(current);
                current = MetadataIndexNode::new(node_type);
            }
            let first_entry = child_node.children.first().ok_or_else(|| {
                TsFileError::InvalidArgument("metadata index node has no children".into())
            })?;
            let entry = match first_entry {
                MetadataIndexEntry::Device(d) => MetadataIndexEntry::Device(
                    DeviceMetadataIndexEntry::new(d.device_id.clone(), out.len() as i64),
                ),
                MetadataIndexEntry::Measurement(m) => MetadataIndexEntry::Measurement(
                    MeasurementMetadataIndexEntry::new(m.name.clone(), out.len() as i64),
                ),
            };
            current.children.push(entry);
            child_node.serialize(out)?;
        }
        current.end_offset = out.len() as i64;
        queue.push_back(current);
        current = MetadataIndexNode::new(node_type);
        queue_size = queue.len();
    }
    queue
        .pop_front()
        .ok_or_else(|| TsFileError::InvalidArgument("empty metadata index queue".into()))
}
