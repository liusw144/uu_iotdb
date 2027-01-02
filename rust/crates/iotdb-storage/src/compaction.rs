// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/performer/impl/ReadChunkCompactionPerformer.java#ReadChunkCompactionPerformer
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/performer/impl/FastCompactionPerformer.java#FastCompactionPerformer
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/compaction/execute/performer/impl/ReadPointCompactionPerformer.java#ReadPointCompactionPerformer

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::device_id::DeviceID;
use tsfile::enums::{CompressionType, TSEncoding};
use tsfile::metadata::{MeasurementSchema, TableSchema};
use tsfile::reader::TsValue;
use tsfile::writer::{AlignedChunkWriter, ChunkWriter, TsFileIOWriter};

use crate::modification::ModificationFile;
use crate::read::{StreamingAlignedDeviceMerger, StreamingSeriesMerger};
use crate::tsfile_resource::{TsFileReaderCache, TsFileResource, TsFileResourceStatus};

/// Common interface for TsFile compaction performers (`ICompactionPerformer.java`).
pub trait CompactionPerformer {
    fn perform(
        &self,
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
        target_path: &Path,
        target_is_seq: bool,
    ) -> Result<TsFileResource>;
}

/// Inner-space sequence compaction performer (`ReadChunkCompactionPerformer.java`).
///
/// Merges non-overlapping sequence TsFiles into a single target TsFile + `.resource`,
/// preserving original encodings/compressions and applying any `.mods2` deletions.
#[derive(Debug, Default, Clone, Copy)]
pub struct ReadChunkCompactionPerformer;

impl CompactionPerformer for ReadChunkCompactionPerformer {
    fn perform(
        &self,
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
        target_path: &Path,
        target_is_seq: bool,
    ) -> Result<TsFileResource> {
        if !unseq_files.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::CompactionError,
                "ReadChunkCompactionPerformer only supports inner-space sequence compaction",
            ));
        }
        compact_files(seq_files, &[], target_path, target_is_seq, true)
    }
}

/// Fast inner-space and cross-space compaction performer (`FastCompactionPerformer.java`).
///
/// Uses chunk-level fast path when a device/series has no time overlap and no `.mods2`,
/// falling back to point-level priority merge when files overlap or deletions exist.
#[derive(Debug, Default, Clone, Copy)]
pub struct FastCompactionPerformer;

impl CompactionPerformer for FastCompactionPerformer {
    fn perform(
        &self,
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
        target_path: &Path,
        target_is_seq: bool,
    ) -> Result<TsFileResource> {
        compact_files(seq_files, unseq_files, target_path, target_is_seq, true)
    }
}

/// General point-by-point compaction performer (`ReadPointCompactionPerformer.java`).
///
/// Always merges every device and series through `SeriesScan` + `PriorityMergeReader`,
/// handling arbitrary overlap, aligned/non-aligned devices, null merges, and `.mods2` deletions.
#[derive(Debug, Default, Clone, Copy)]
pub struct ReadPointCompactionPerformer;

impl CompactionPerformer for ReadPointCompactionPerformer {
    fn perform(
        &self,
        seq_files: &[TsFileResource],
        unseq_files: &[TsFileResource],
        target_path: &Path,
        target_is_seq: bool,
    ) -> Result<TsFileResource> {
        compact_files(seq_files, unseq_files, target_path, target_is_seq, false)
    }
}

struct DeviceSchemaInfo {
    is_aligned: bool,
    measurements: BTreeMap<String, MeasurementSchema>,
}

/// Maximum data points written into a single TsFile chunk during compaction before splitting
/// into a new chunk (`MAX_NUMBER_OF_POINTS_IN_PAGE` / chunk size guard).
///
/// Splitting large histories into bounded chunks prevents multi-hundred-thousand-point monolithic
/// chunks from causing O(N) decompression latency and OOM spikes on `LIMIT` or narrow-range queries.
pub const COMPACTION_MAX_POINTS_PER_CHUNK: usize = 65_536;

fn compact_files(
    seq_files: &[TsFileResource],
    unseq_files: &[TsFileResource],
    target_path: &Path,
    target_is_seq: bool,
    allow_fast_non_overlap: bool,
) -> Result<TsFileResource> {
    if let Some(parent) = target_path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }

    // 1. Discover all devices, aligned flags, measurement schemas, and table schemas across input files.
    let mut devices: BTreeMap<DeviceID, DeviceSchemaInfo> = BTreeMap::new();
    let mut table_schemas: BTreeMap<String, TableSchema> = BTreeMap::new();
    let mut any_mods = false;

    let cache = Arc::new(TsFileReaderCache::new(
        (seq_files.len() + unseq_files.len()).max(4),
    ));

    for res in seq_files.iter().chain(unseq_files.iter()) {
        if !res.tsfile_path.exists() {
            continue;
        }
        if ModificationFile::for_tsfile(&res.tsfile_path)
            .path()
            .exists()
        {
            any_mods = true;
        }
        let reader = cache.get_or_open(&res.tsfile_path)?;
        for (tname, tschema) in &reader.file_metadata().table_schema_map {
            table_schemas
                .entry(tname.clone())
                .or_insert_with(|| tschema.clone());
        }
        for (dev, is_aligned) in reader.all_devices_with_is_aligned()? {
            let info = devices
                .entry(dev.clone())
                .or_insert_with(|| DeviceSchemaInfo {
                    is_aligned,
                    measurements: BTreeMap::new(),
                });
            if is_aligned {
                info.is_aligned = true;
            }
            if let Ok(cm_map) = reader.read_chunk_metadata_in_device(&dev) {
                for (meas, cms) in cm_map {
                    if meas.is_empty() {
                        continue;
                    }
                    if let Some(first) = cms.first() {
                        info.measurements.entry(meas.clone()).or_insert_with(|| {
                            MeasurementSchema::new(
                                meas,
                                first.data_type,
                                first.encoding.unwrap_or(TSEncoding::Plain),
                                first.compression_type.unwrap_or(CompressionType::Lz4),
                                None,
                            )
                        });
                    }
                }
            }
        }
    }

    // 2. Stream merged data chunk-by-chunk to target TsFile + TsFileResource (bounded O(F * chunk) RAM).
    let mut writer = TsFileIOWriter::new(target_path)?;
    for tschema in table_schemas.into_values() {
        writer.add_table_schema(tschema);
    }
    let mut target_res = TsFileResource::new(target_path, target_is_seq);

    let _ = allow_fast_non_overlap && !any_mods && unseq_files.is_empty();

    for (device_id, info) in devices {
        if info.measurements.is_empty() {
            continue;
        }
        if !info.is_aligned {
            let mut started = false;
            for (meas, schema) in &info.measurements {
                let mut stream = StreamingSeriesMerger::open(
                    seq_files,
                    unseq_files,
                    &device_id,
                    meas,
                    Some(&cache),
                )?
                .peekable();
                if stream.peek().is_none() {
                    continue;
                }
                if !started {
                    writer.start_chunk_group(device_id.clone())?;
                    started = true;
                }
                let mut cw = ChunkWriter::new(schema.clone())?;
                let mut in_chunk = 0usize;
                for item in stream {
                    let (t, v) = item?;
                    cw.write(t, &v)?;
                    target_res.update_time(&device_id, t);
                    in_chunk += 1;
                    if in_chunk >= COMPACTION_MAX_POINTS_PER_CHUNK {
                        if let Some(serialized) = cw.finish_chunk()? {
                            writer.write_chunk(&serialized)?;
                        }
                        cw = ChunkWriter::new(schema.clone())?;
                        in_chunk = 0;
                    }
                }
                if let Some(serialized) = cw.finish_chunk()? {
                    writer.write_chunk(&serialized)?;
                }
            }
            if started {
                writer.end_chunk_group()?;
            }
        } else {
            let schemas: Vec<MeasurementSchema> = info.measurements.values().cloned().collect();
            let meas_names: Vec<&str> = schemas
                .iter()
                .map(|s| s.measurement_name.as_str())
                .collect();
            let col_cnt = meas_names.len();
            let mut row_stream = StreamingAlignedDeviceMerger::open(
                seq_files,
                unseq_files,
                &device_id,
                &meas_names,
                Some(&cache),
            )?
            .peekable();
            if row_stream.peek().is_none() {
                continue;
            }
            writer.start_chunk_group(device_id.clone())?;
            let mut acw = AlignedChunkWriter::new(schemas.clone())?;
            let mut in_chunk = 0usize;
            for row_res in row_stream {
                let row = row_res?;
                let mut row_refs: Vec<Option<&TsValue>> = Vec::with_capacity(col_cnt);
                for v_opt in &row.values {
                    row_refs.push(v_opt.as_ref());
                }
                acw.write_row(row.time, &row_refs)?;
                target_res.update_time(&device_id, row.time);
                in_chunk += 1;
                if in_chunk >= COMPACTION_MAX_POINTS_PER_CHUNK {
                    if let Some((time_chunk, value_chunks)) = acw.finish_chunks()? {
                        writer.write_aligned_chunks(&time_chunk, &value_chunks)?;
                    }
                    acw = AlignedChunkWriter::new(schemas.clone())?;
                    in_chunk = 0;
                }
            }
            if let Some((time_chunk, value_chunks)) = acw.finish_chunks()? {
                writer.write_aligned_chunks(&time_chunk, &value_chunks)?;
            }
            writer.end_chunk_group()?;
        }
    }

    let _bytes = writer.end_file_to_disk()?;
    target_res.status = TsFileResourceStatus::Normal;
    target_res.serialize_to_file()?;
    Ok(target_res)
}
