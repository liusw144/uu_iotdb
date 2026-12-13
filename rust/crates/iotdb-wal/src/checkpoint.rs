// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/checkpoint/CheckpointType.java#CheckpointType
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/checkpoint/MemTableInfo.java#MemTableInfo
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/checkpoint/Checkpoint.java#Checkpoint
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/checkpoint/CheckpointManager.java#CheckpointManager
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/wal/io/CheckpointReader.java#CheckpointReader

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::compress::uncompress;
use tsfile::enums::CompressionType;
use tsfile::utils::io::{
    read_i32_slice, read_i64_slice, read_opt_string_slice, read_u8_slice, write_i32, write_i64,
    write_opt_string, write_u8,
};

use crate::format::{format_checkpoint_filename, parse_checkpoint_filename, WALFileVersion};

/// Type of [`Checkpoint`] (`CheckpointType.java`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CheckpointType {
    GlobalMemoryTableInfo = 0,
    CreateMemoryTable = 1,
    FlushMemoryTable = 2,
}

impl CheckpointType {
    pub fn from_code(code: u8) -> Result<Self> {
        match code {
            0 => Ok(Self::GlobalMemoryTableInfo),
            1 => Ok(Self::CreateMemoryTable),
            2 => Ok(Self::FlushMemoryTable),
            other => Err(IoTDBError::status(
                TSStatusCode::WalError,
                format!("unrecognized CheckpointType code: {other}"),
            )),
        }
    }
}

/// Brief metadata for one active MemTable recorded in `.checkpoint` (`MemTableInfo.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemTableInfo {
    pub memtable_id: i64,
    pub tsfile_path: String,
    pub first_file_version_id: u64,
}

impl MemTableInfo {
    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        write_i64(self.memtable_id, out)?;
        write_opt_string(Some(&self.tsfile_path), out)?;
        write_i64(self.first_file_version_id as i64, out)?;
        Ok(())
    }

    pub fn deserialize(cursor: &mut &[u8]) -> Result<Self> {
        let memtable_id = read_i64_slice(cursor)?;
        let tsfile_path = read_opt_string_slice(cursor)?.unwrap_or_default();
        let first_file_version_id = read_i64_slice(cursor)? as u64;
        Ok(Self {
            memtable_id,
            tsfile_path,
            first_file_version_id,
        })
    }
}

/// Single checkpoint record (`Checkpoint.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checkpoint {
    pub checkpoint_type: CheckpointType,
    pub memtable_infos: Vec<MemTableInfo>,
}

impl Checkpoint {
    pub fn serialize(&self, out: &mut Vec<u8>) -> Result<()> {
        write_u8(self.checkpoint_type as u8, out)?;
        write_i32(self.memtable_infos.len() as i32, out)?;
        for info in &self.memtable_infos {
            info.serialize(out)?;
        }
        Ok(())
    }

    pub fn deserialize(cursor: &mut &[u8]) -> Result<Self> {
        let code = read_u8_slice(cursor)?;
        let checkpoint_type = CheckpointType::from_code(code)?;
        let count = read_i32_slice(cursor)?;
        if count < 0 || (count as usize).saturating_mul(16) > cursor.len() {
            return Err(IoTDBError::status(
                TSStatusCode::WalError,
                format!("corrupted checkpoint memtable count: {count}"),
            ));
        }
        let mut memtable_infos = Vec::with_capacity((count as usize).min(1024));
        for _ in 0..count {
            memtable_infos.push(MemTableInfo::deserialize(cursor)?);
        }
        Ok(Self {
            checkpoint_type,
            memtable_infos,
        })
    }
}

/// Parsed `.checkpoint` file contents (`CheckpointReader.java`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointFileContent {
    pub version: WALFileVersion,
    pub max_memtable_id: i64,
    pub checkpoints: Vec<Checkpoint>,
}

/// Reads and decodes a `.checkpoint` file, gracefully skipping any truncated tail record.
pub fn read_checkpoint_file(path: &Path) -> Result<CheckpointFileContent> {
    let data = fs::read(path)?;
    read_checkpoint_bytes(&data)
}

/// Decodes `.checkpoint` bytes (supports V3/V2 framed segments and V1 raw stream).
pub fn read_checkpoint_bytes(data: &[u8]) -> Result<CheckpointFileContent> {
    let version = WALFileVersion::detect(data);
    let logical_stream = if version == WALFileVersion::V1 {
        data.to_vec()
    } else {
        let mut seg_cursor = &data[version.magic_bytes().len()..];
        let mut out = Vec::new();
        while !seg_cursor.is_empty() {
            let Ok(comp_byte) = read_u8_slice(&mut seg_cursor) else {
                break;
            };
            let Ok(comp) = CompressionType::deserialize(comp_byte) else {
                break;
            };
            let Ok(data_size) = read_i32_slice(&mut seg_cursor) else {
                break;
            };
            if data_size < 0 {
                break;
            }
            let uncompressed_size = if comp != CompressionType::Uncompressed {
                match read_i32_slice(&mut seg_cursor) {
                    Ok(sz) if sz >= 0 => Some(sz as usize),
                    _ => break,
                }
            } else {
                None
            };
            let len = data_size as usize;
            if seg_cursor.len() < len {
                break;
            }
            let seg_bytes = &seg_cursor[..len];
            seg_cursor = &seg_cursor[len..];
            if comp == CompressionType::Uncompressed {
                out.extend_from_slice(seg_bytes);
            } else if let Ok(raw) = uncompress(comp, seg_bytes, uncompressed_size) {
                out.extend_from_slice(&raw);
            } else {
                break;
            }
        }
        out
    };

    if logical_stream.len() < 8 {
        return Ok(CheckpointFileContent {
            version,
            max_memtable_id: 0,
            checkpoints: Vec::new(),
        });
    }
    let mut cur = logical_stream.as_slice();
    let max_memtable_id = read_i64_slice(&mut cur)?;
    let mut checkpoints = Vec::new();
    while !cur.is_empty() {
        match Checkpoint::deserialize(&mut cur) {
            Ok(cp) => checkpoints.push(cp),
            Err(_) => break, // Truncated or corrupted tail record
        }
    }
    Ok(CheckpointFileContent {
        version,
        max_memtable_id,
        checkpoints,
    })
}

/// Manages `.checkpoint` files and active unflushed MemTable metadata (`CheckpointManager.java`).
pub struct CheckpointManager {
    log_dir: PathBuf,
    current_version_id: u64,
    current_file: File,
    current_file_size: u64,
    file_size_threshold: u64,
    max_memtable_id: i64,
    active_memtables: BTreeMap<i64, MemTableInfo>,
    fsync_on_write: bool,
}

impl CheckpointManager {
    /// Opens or initializes a `CheckpointManager` in `log_dir`, recovering any existing `.checkpoint` state.
    pub fn open(log_dir: &Path, file_size_threshold: u64, fsync_on_write: bool) -> Result<Self> {
        fs::create_dir_all(log_dir)?;
        let (max_version, max_memtable_id, active_memtables) = recover_checkpoints(log_dir)?;
        let next_version = max_version.map_or(0, |v| v + 1);
        let (file, size) = create_checkpoint_file(
            log_dir,
            next_version,
            max_memtable_id,
            &active_memtables,
            fsync_on_write,
        )?;
        Ok(Self {
            log_dir: log_dir.to_path_buf(),
            current_version_id: next_version,
            current_file: file,
            current_file_size: size,
            file_size_threshold: file_size_threshold.max(4096),
            max_memtable_id,
            active_memtables,
            fsync_on_write,
        })
    }

    /// Records creation of a new MemTable.
    pub fn make_create_memtable_cp(&mut self, info: MemTableInfo) -> Result<()> {
        if info.memtable_id > self.max_memtable_id {
            self.max_memtable_id = info.memtable_id;
        }
        self.active_memtables.insert(info.memtable_id, info.clone());
        let cp = Checkpoint {
            checkpoint_type: CheckpointType::CreateMemoryTable,
            memtable_infos: vec![info],
        };
        self.append_checkpoint(&cp)
    }

    /// Records flush completion of a MemTable (removing it from active unflushed set).
    pub fn make_flush_memtable_cp(&mut self, memtable_id: i64) -> Result<()> {
        let removed = self.active_memtables.remove(&memtable_id);
        let info = removed.unwrap_or(MemTableInfo {
            memtable_id,
            tsfile_path: String::new(),
            first_file_version_id: 0,
        });
        let cp = Checkpoint {
            checkpoint_type: CheckpointType::FlushMemoryTable,
            memtable_infos: vec![info],
        };
        self.append_checkpoint(&cp)
    }

    /// Returns the smallest WAL file `version_id` still referenced by any unflushed MemTable.
    pub fn first_valid_wal_version_id(&self) -> Option<u64> {
        self.active_memtables
            .values()
            .map(|m| m.first_file_version_id)
            .min()
    }

    /// Active unflushed MemTables tracked by this manager.
    pub fn active_memtables(&self) -> &BTreeMap<i64, MemTableInfo> {
        &self.active_memtables
    }

    pub fn max_memtable_id(&self) -> i64 {
        self.max_memtable_id
    }

    /// Deletes outdated `.checkpoint` files older than `current_version_id`.
    pub fn delete_outdated_checkpoints(&self) -> Result<usize> {
        let mut deleted = 0;
        for entry in fs::read_dir(&self.log_dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str() {
                if let Some(ver) = parse_checkpoint_filename(name) {
                    if ver < self.current_version_id {
                        fs::remove_file(entry.path())?;
                        deleted += 1;
                    }
                }
            }
        }
        Ok(deleted)
    }

    fn append_checkpoint(&mut self, cp: &Checkpoint) -> Result<()> {
        let mut raw = Vec::new();
        cp.serialize(&mut raw)?;
        let frame = wrap_uncompressed_segment(&raw)?;
        self.current_file.write_all(&frame)?;
        if self.fsync_on_write {
            self.current_file.sync_data()?;
        }
        self.current_file_size += frame.len() as u64;

        if self.current_file_size >= self.file_size_threshold {
            self.roll_checkpoint_file()?;
        }
        Ok(())
    }

    fn roll_checkpoint_file(&mut self) -> Result<()> {
        self.current_version_id += 1;
        let (file, size) = create_checkpoint_file(
            &self.log_dir,
            self.current_version_id,
            self.max_memtable_id,
            &self.active_memtables,
            self.fsync_on_write,
        )?;
        self.current_file = file;
        self.current_file_size = size;
        let _ = self.delete_outdated_checkpoints();
        Ok(())
    }
}

fn wrap_uncompressed_segment(raw: &[u8]) -> Result<Vec<u8>> {
    let mut frame = Vec::with_capacity(5 + raw.len());
    write_u8(CompressionType::Uncompressed.serialize(), &mut frame)?;
    write_i32(raw.len() as i32, &mut frame)?;
    frame.extend_from_slice(raw);
    Ok(frame)
}

fn create_checkpoint_file(
    log_dir: &Path,
    version_id: u64,
    max_memtable_id: i64,
    active_memtables: &BTreeMap<i64, MemTableInfo>,
    fsync: bool,
) -> Result<(File, u64)> {
    let path = log_dir.join(format_checkpoint_filename(version_id));
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&path)?;

    let mut payload = Vec::new();
    write_i64(max_memtable_id, &mut payload)?;
    let global = Checkpoint {
        checkpoint_type: CheckpointType::GlobalMemoryTableInfo,
        memtable_infos: active_memtables.values().cloned().collect(),
    };
    global.serialize(&mut payload)?;

    let mut bytes = Vec::with_capacity(6 + 5 + payload.len());
    bytes.extend_from_slice(WALFileVersion::V3.magic_bytes());
    bytes.extend_from_slice(&wrap_uncompressed_segment(&payload)?);

    file.write_all(&bytes)?;
    if fsync {
        file.sync_data()?;
    }
    Ok((file, bytes.len() as u64))
}

/// Scans `log_dir` for `.checkpoint` files and reconstructs the active unflushed MemTable map.
pub fn recover_checkpoints(
    log_dir: &Path,
) -> Result<(Option<u64>, i64, BTreeMap<i64, MemTableInfo>)> {
    if !log_dir.exists() {
        return Ok((None, 0, BTreeMap::new()));
    }
    let mut files: Vec<(u64, PathBuf)> = Vec::new();
    for entry in fs::read_dir(log_dir)? {
        let entry = entry?;
        if let Some(name) = entry.file_name().to_str() {
            if let Some(ver) = parse_checkpoint_filename(name) {
                files.push((ver, entry.path()));
            }
        }
    }
    if files.is_empty() {
        return Ok((None, 0, BTreeMap::new()));
    }
    files.sort_by_key(|(v, _)| *v);
    let max_version = files.last().map(|(v, _)| *v);

    // Read from the latest valid checkpoint file (which starts with GlobalMemoryTableInfo).
    let mut max_memtable_id = 0i64;
    let mut active = BTreeMap::new();
    for (_, path) in files.iter().rev() {
        if let Ok(content) = read_checkpoint_file(path) {
            if !content.checkpoints.is_empty() || content.max_memtable_id > 0 {
                max_memtable_id = content.max_memtable_id;
                for cp in content.checkpoints {
                    match cp.checkpoint_type {
                        CheckpointType::GlobalMemoryTableInfo => {
                            active.clear();
                            for info in cp.memtable_infos {
                                max_memtable_id = max_memtable_id.max(info.memtable_id);
                                active.insert(info.memtable_id, info);
                            }
                        }
                        CheckpointType::CreateMemoryTable => {
                            for info in cp.memtable_infos {
                                max_memtable_id = max_memtable_id.max(info.memtable_id);
                                active.insert(info.memtable_id, info);
                            }
                        }
                        CheckpointType::FlushMemoryTable => {
                            for info in cp.memtable_infos {
                                active.remove(&info.memtable_id);
                            }
                        }
                    }
                }
                break;
            }
        }
    }
    Ok((max_version, max_memtable_id, active))
}
