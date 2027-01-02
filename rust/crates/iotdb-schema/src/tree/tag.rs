// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/schemaregion/tag/TagManager.java
// Ported from: iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/schemaregion/tag/TagLogFile.java

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};

/// Default fixed-size record slot in `tlog.txt` (matches IoTDB `TSFileConfig` / `IoTDBConfig.tagAttributeTotalSize = 700`).
pub const DEFAULT_TAG_RECORD_SIZE: usize = 700;

/// Binary fixed-slot persistence file for timeseries tags and attributes (`tlog.txt`).
pub struct TagLogFile {
    path: PathBuf,
    record_size: usize,
    file: File,
    next_offset: i64,
}

impl TagLogFile {
    /// Opens or creates `tlog.txt` at `path` with the specified fixed record size.
    pub fn open(path: impl AsRef<Path>, record_size: usize) -> Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("create dir: {e}"),
                )
            })?;
        }
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)
            .map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("open tlog {}: {e}", path.display()),
                )
            })?;
        let len = file
            .metadata()
            .map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("stat tlog: {e}"))
            })?
            .len();
        let aligned_len = if record_size > 0 && (len as usize) % record_size != 0 {
            ((len as usize / record_size) + 1) * record_size
        } else {
            len as usize
        };
        Ok(Self {
            path,
            record_size,
            file,
            next_offset: aligned_len as i64,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn record_size(&self) -> usize {
        self.record_size
    }

    /// Serializes a `(tags, attributes)` pair into a fixed-size slot buffer.
    fn encode_record(
        &self,
        tags: &BTreeMap<String, String>,
        attributes: &BTreeMap<String, String>,
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::with_capacity(self.record_size);
        write_map(&mut buf, tags);
        write_map(&mut buf, attributes);
        if buf.len() > self.record_size {
            return Err(IoTDBError::status(
                TSStatusCode::OversizeRecord,
                format!(
                    "tag/attribute record size {} exceeds limit {}",
                    buf.len(),
                    self.record_size
                ),
            ));
        }
        buf.resize(self.record_size, 0);
        Ok(buf)
    }

    /// Appends a new `(tags, attributes)` record and returns its byte offset in `tlog.txt`.
    pub fn write(
        &mut self,
        tags: &BTreeMap<String, String>,
        attributes: &BTreeMap<String, String>,
    ) -> Result<i64> {
        let buf = self.encode_record(tags, attributes)?;
        let offset = self.next_offset;
        self.file
            .seek(SeekFrom::Start(offset as u64))
            .map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("seek tlog: {e}"))
            })?;
        self.file.write_all(&buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write tlog: {e}"),
            )
        })?;
        self.file.sync_data().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("fsync tlog: {e}"),
            )
        })?;
        self.next_offset += self.record_size as i64;
        Ok(offset)
    }

    /// Overwrites an existing slot at `offset`.
    pub fn write_at(
        &mut self,
        offset: i64,
        tags: &BTreeMap<String, String>,
        attributes: &BTreeMap<String, String>,
    ) -> Result<()> {
        if offset < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("negative tlog offset {offset}"),
            ));
        }
        let buf = self.encode_record(tags, attributes)?;
        self.file
            .seek(SeekFrom::Start(offset as u64))
            .map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("seek tlog: {e}"))
            })?;
        self.file.write_all(&buf).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write tlog: {e}"),
            )
        })?;
        self.file.sync_data().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("fsync tlog: {e}"),
            )
        })?;
        let end = offset + self.record_size as i64;
        if end > self.next_offset {
            self.next_offset = end;
        }
        Ok(())
    }

    /// Reads `(tags, attributes)` from the fixed slot at `offset`.
    pub fn read(
        &mut self,
        offset: i64,
    ) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>)> {
        if offset < 0 {
            return Ok((BTreeMap::new(), BTreeMap::new()));
        }
        self.file
            .seek(SeekFrom::Start(offset as u64))
            .map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("seek tlog: {e}"))
            })?;
        let mut buf = vec![0u8; self.record_size];
        self.file.read_exact(&mut buf).map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("read tlog: {e}"))
        })?;
        let mut cursor = 0usize;
        let tags = read_map(&buf, &mut cursor)?;
        let attrs = read_map(&buf, &mut cursor)?;
        Ok((tags, attrs))
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.sync_data().map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("sync tlog: {e}"))
        })
    }
}

fn write_map(out: &mut Vec<u8>, map: &BTreeMap<String, String>) {
    out.extend_from_slice(&(map.len() as i32).to_be_bytes());
    for (k, v) in map {
        write_str(out, k);
        write_str(out, v);
    }
}

fn write_str(out: &mut Vec<u8>, s: &str) {
    let bytes = s.as_bytes();
    out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
    out.extend_from_slice(bytes);
}

fn read_i32(buf: &[u8], cursor: &mut usize) -> Result<i32> {
    if *cursor + 4 > buf.len() {
        return Err(IoTDBError::status(
            TSStatusCode::MetadataError,
            "truncated tlog record",
        ));
    }
    let val = i32::from_be_bytes(buf[*cursor..*cursor + 4].try_into().unwrap());
    *cursor += 4;
    Ok(val)
}

fn read_str(buf: &[u8], cursor: &mut usize) -> Result<String> {
    let len = read_i32(buf, cursor)?;
    if len < 0 || *cursor + (len as usize) > buf.len() {
        return Err(IoTDBError::status(
            TSStatusCode::MetadataError,
            format!("invalid tlog string length {len}"),
        ));
    }
    let s = String::from_utf8(buf[*cursor..*cursor + (len as usize)].to_vec())
        .map_err(|e| IoTDBError::status(TSStatusCode::MetadataError, format!("utf8: {e}")))?;
    *cursor += len as usize;
    Ok(s)
}

fn read_map(buf: &[u8], cursor: &mut usize) -> Result<BTreeMap<String, String>> {
    let count = read_i32(buf, cursor)?;
    if count < 0 {
        return Ok(BTreeMap::new());
    }
    let mut map = BTreeMap::new();
    for _ in 0..count {
        let k = read_str(buf, cursor)?;
        let v = read_str(buf, cursor)?;
        map.insert(k, v);
    }
    Ok(map)
}

/// Inverted index for timeseries tags, paired with optional `tlog.txt` persistence.
#[derive(Default)]
pub struct TagManager {
    /// `(tag_key, tag_value) -> set of full timeseries paths`.
    inverted_index: HashMap<(String, String), BTreeSet<String>>,
    /// Optional backing `tlog.txt`.
    tlog: Option<TagLogFile>,
}

impl TagManager {
    pub fn new_in_memory() -> Self {
        Self::default()
    }

    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let tlog = TagLogFile::open(dir.as_ref().join("tlog.txt"), DEFAULT_TAG_RECORD_SIZE)?;
        Ok(Self {
            inverted_index: HashMap::new(),
            tlog: Some(tlog),
        })
    }

    /// Inserts tags into the in-memory inverted index only (used during recovery without rewriting `tlog.txt`).
    pub fn index_only(&mut self, full_path: &str, tags: &BTreeMap<String, String>) {
        for (k, v) in tags {
            self.inverted_index
                .entry((k.clone(), v.clone()))
                .or_default()
                .insert(full_path.to_string());
        }
    }

    /// Indexes all tags for `full_path` and optionally writes them to `tlog.txt`, returning the offset (`-1` if empty or in-memory).
    pub fn add_tags_and_attributes(
        &mut self,
        full_path: &str,
        tags: &BTreeMap<String, String>,
        attributes: &BTreeMap<String, String>,
    ) -> Result<i64> {
        self.index_only(full_path, tags);
        if tags.is_empty() && attributes.is_empty() {
            return Ok(-1);
        }
        if let Some(tlog) = self.tlog.as_mut() {
            tlog.write(tags, attributes)
        } else {
            Ok(-1)
        }
    }

    /// Updates inverted index and `tlog.txt` slot when tags/attributes change.
    pub fn update_tags_and_attributes(
        &mut self,
        full_path: &str,
        old_tags: &BTreeMap<String, String>,
        new_tags: &BTreeMap<String, String>,
        new_attributes: &BTreeMap<String, String>,
        existing_offset: i64,
    ) -> Result<i64> {
        self.remove_from_index(full_path, old_tags);
        for (k, v) in new_tags {
            self.inverted_index
                .entry((k.clone(), v.clone()))
                .or_default()
                .insert(full_path.to_string());
        }
        if let Some(tlog) = self.tlog.as_mut() {
            if existing_offset >= 0 {
                tlog.write_at(existing_offset, new_tags, new_attributes)?;
                Ok(existing_offset)
            } else if !new_tags.is_empty() || !new_attributes.is_empty() {
                tlog.write(new_tags, new_attributes)
            } else {
                Ok(-1)
            }
        } else {
            Ok(existing_offset)
        }
    }

    pub fn remove_from_index(&mut self, full_path: &str, tags: &BTreeMap<String, String>) {
        for (k, v) in tags {
            if let Some(set) = self.inverted_index.get_mut(&(k.clone(), v.clone())) {
                set.remove(full_path);
                if set.is_empty() {
                    self.inverted_index.remove(&(k.clone(), v.clone()));
                }
            }
        }
    }

    /// Reads `(tags, attributes)` from `tlog.txt` at `offset` (used during snapshot recovery).
    pub fn read_from_tlog(
        &mut self,
        offset: i64,
    ) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>)> {
        if let Some(tlog) = self.tlog.as_mut() {
            tlog.read(offset)
        } else {
            Ok((BTreeMap::new(), BTreeMap::new()))
        }
    }

    /// Queries full timeseries paths matching an exact `(key, value)` tag pair.
    pub fn query_by_tag_eq(&self, key: &str, value: &str) -> BTreeSet<String> {
        self.inverted_index
            .get(&(key.to_string(), value.to_string()))
            .cloned()
            .unwrap_or_default()
    }

    /// Queries full timeseries paths where tag `key` contains `substring`.
    pub fn query_by_tag_contains(&self, key: &str, substring: &str) -> BTreeSet<String> {
        let mut out = BTreeSet::new();
        for ((k, v), paths) in &self.inverted_index {
            if k == key && v.contains(substring) {
                out.extend(paths.iter().cloned());
            }
        }
        out
    }

    pub fn flush(&mut self) -> Result<()> {
        if let Some(tlog) = self.tlog.as_mut() {
            tlog.flush()?;
        }
        Ok(())
    }

    pub fn clear_index(&mut self) {
        self.inverted_index.clear();
    }
}
