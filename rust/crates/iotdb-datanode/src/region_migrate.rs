// Ported from:
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/procedure/impl/region/RegionMigrateProcedure.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/snapshot/SnapshotTaker.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/dataregion/snapshot/SnapshotLoader.java
//! Online Region migration data-plane primitives: chunked SHA-256 TsFile + schema snapshot
//! preparation, streaming transfer verification, safe deferred cleanup, and Cluster Ops SQL parsing.

use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Component, Path, PathBuf};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_consensus::ConsensusGroupId;
use iotdb_schema::MeasurementSpec;
use iotdb_storage::{SnapshotLoader, SnapshotTaker, SNAPSHOT_LOG_FILENAME};
use serde::{Deserialize, Serialize};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};

use crate::catalog::{DatabaseMeta, DeviceEntry, TableMeta};
use crate::rpc::ClientRpcServer;

/// Maximum payload per streaming snapshot transfer RPC chunk (256 KiB).
pub const SNAPSHOT_CHUNK_BYTES: usize = 256 * 1024;

const SCHEMA_SNAPSHOT_FILENAME: &str = "schema_snapshot.json";

/// Pure-Rust FIPS 180-4 SHA-256 hex digest (zero external deps, zero `unsafe`).
pub fn sha256_hex(data: &[u8]) -> String {
    const K: [u32; 64] = [
        0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1, 0x923f82a4,
        0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3, 0x72be5d74, 0x80deb1fe,
        0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786, 0x0fc19dc6, 0x240ca1cc, 0x2de92c6f,
        0x4a7484aa, 0x5cb0a9dc, 0x76f988da, 0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7,
        0xc6e00bf3, 0xd5a79147, 0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc,
        0x53380d13, 0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
        0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070, 0x19a4c116,
        0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a, 0x5b9cca4f, 0x682e6ff3,
        0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208, 0x90befffa, 0xa4506ceb, 0xbef9a3f7,
        0xc67178f2,
    ];

    let mut h: [u32; 8] = [
        0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab,
        0x5be0cd19,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    let mut w = [0u32; 64];
    for chunk in padded.chunks_exact(64) {
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut hh] = h;
        for i in 0..64 {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = hh
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(K[i])
                .wrapping_add(w[i]);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            hh = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        h[0] = h[0].wrapping_add(a);
        h[1] = h[1].wrapping_add(b);
        h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d);
        h[4] = h[4].wrapping_add(e);
        h[5] = h[5].wrapping_add(f);
        h[6] = h[6].wrapping_add(g);
        h[7] = h[7].wrapping_add(hh);
    }

    let mut out = String::with_capacity(64);
    for word in h {
        use std::fmt::Write as _;
        let _ = write!(out, "{word:08x}");
    }
    out
}

/// Parsed cluster Region/DataNode administration SQL command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClusterOpsCommand {
    MigrateRegion {
        region_id: i32,
        from_dn: i32,
        to_dn: i32,
    },
    ExtendRegion {
        region_id: i32,
        to_dn: i32,
    },
    RemoveRegion {
        region_id: i32,
        from_dn: i32,
    },
    RemoveDataNodes {
        dn_ids: Vec<i32>,
    },
}

/// Parses `MIGRATE REGION`, `EXTEND REGION`, `REMOVE REGION`, or `REMOVE DATANODE` SQL.
pub fn parse_cluster_ops_sql(sql: &str) -> Option<ClusterOpsCommand> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let tokens: Vec<&str> = trimmed.split_whitespace().collect();
    if tokens.len() < 3 {
        return None;
    }
    let t0 = tokens[0].to_ascii_uppercase();
    let t1 = tokens[1].to_ascii_uppercase();

    match (t0.as_str(), t1.as_str()) {
        // MIGRATE REGION <region_id> FROM <from_dn> TO <to_dn>
        ("MIGRATE", "REGION") if tokens.len() == 7 => {
            if !tokens[3].eq_ignore_ascii_case("FROM") || !tokens[5].eq_ignore_ascii_case("TO") {
                return None;
            }
            let region_id = tokens[2].parse::<i32>().ok()?;
            let from_dn = tokens[4].parse::<i32>().ok()?;
            let to_dn = tokens[6].parse::<i32>().ok()?;
            Some(ClusterOpsCommand::MigrateRegion {
                region_id,
                from_dn,
                to_dn,
            })
        }
        // EXTEND REGION <region_id> TO <to_dn>
        ("EXTEND", "REGION") if tokens.len() == 5 => {
            if !tokens[3].eq_ignore_ascii_case("TO") {
                return None;
            }
            let region_id = tokens[2].parse::<i32>().ok()?;
            let to_dn = tokens[4].parse::<i32>().ok()?;
            Some(ClusterOpsCommand::ExtendRegion { region_id, to_dn })
        }
        // REMOVE REGION <region_id> FROM <dn_id>
        ("REMOVE", "REGION") if tokens.len() == 5 => {
            if !tokens[3].eq_ignore_ascii_case("FROM") {
                return None;
            }
            let region_id = tokens[2].parse::<i32>().ok()?;
            let from_dn = tokens[4].parse::<i32>().ok()?;
            Some(ClusterOpsCommand::RemoveRegion { region_id, from_dn })
        }
        // REMOVE DATANODE <dn_id>[, <dn_id2>, ...]
        ("REMOVE", "DATANODE") => {
            let rest = trimmed[tokens[0].len()..].trim();
            let after_kw = rest[tokens[1].len()..].trim();
            let mut dn_ids = Vec::new();
            for part in after_kw.split(',') {
                let p = part.trim();
                if p.is_empty() {
                    continue;
                }
                dn_ids.push(p.parse::<i32>().ok()?);
            }
            if dn_ids.is_empty() {
                return None;
            }
            Some(ClusterOpsCommand::RemoveDataNodes { dn_ids })
        }
        _ => None,
    }
}

/// One file entry inside a staged Region snapshot manifest.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotFileEntry {
    pub rel_path: String,
    pub size_bytes: u64,
    pub sha256: String,
}

/// Complete manifest of a staged TsFile + schema snapshot ready for chunked streaming transfer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegionSnapshotManifest {
    pub transfer_id: String,
    pub region_id: ConsensusGroupId,
    pub database: String,
    pub total_bytes: u64,
    pub files: Vec<SnapshotFileEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TreeSeriesSnapshotEntry {
    full_path: String,
    device_path: String,
    measurement: String,
    data_type: TSDataType,
    encoding: TSEncoding,
    compressor: CompressionType,
    is_aligned: bool,
    tags: BTreeMap<String, String>,
    attributes: BTreeMap<String, String>,
    alias: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RegionSchemaSnapshot {
    database: String,
    tree_series: Vec<TreeSeriesSnapshotEntry>,
    table_database: Option<DatabaseMeta>,
    tables: Vec<TableMeta>,
    devices: Vec<DeviceEntry>,
}

fn sanitize_transfer_id(transfer_id: &str) -> Result<&str> {
    if transfer_id.is_empty()
        || !transfer_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid snapshot transfer_id '{transfer_id}'"),
        ));
    }
    Ok(transfer_id)
}

fn sanitize_rel_path(rel: &str) -> Result<PathBuf> {
    let mut clean = PathBuf::new();
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(seg) => clean.push(seg),
            Component::CurDir => {}
            _ => {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("unsafe snapshot relative path '{rel}'"),
                ));
            }
        }
    }
    if clean.as_os_str().is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "empty snapshot relative path",
        ));
    }
    Ok(clean)
}

fn stage_dir(datanode_dir: &Path, transfer_id: &str) -> Result<PathBuf> {
    let tid = sanitize_transfer_id(transfer_id)?;
    Ok(datanode_dir.join("snapshot_stage").join(tid))
}

fn recv_dir(datanode_dir: &Path, transfer_id: &str) -> Result<PathBuf> {
    let tid = sanitize_transfer_id(transfer_id)?;
    Ok(datanode_dir.join("snapshot_recv").join(tid))
}

fn walk_manifest_files(
    root: &Path,
    current: &Path,
    out: &mut Vec<SnapshotFileEntry>,
) -> Result<()> {
    if !current.exists() {
        return Ok(());
    }
    let mut entries: Vec<_> = fs::read_dir(current)?.collect::<std::io::Result<Vec<_>>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            walk_manifest_files(root, &path, out)?;
        } else if path.is_file() {
            let raw = fs::read(&path)?;
            let rel = path
                .strip_prefix(root)
                .map_err(|e| {
                    IoTDBError::status(
                        TSStatusCode::InternalServerError,
                        format!("manifest rel path error: {e}"),
                    )
                })?
                .to_string_lossy()
                .replace('\\', "/");
            out.push(SnapshotFileEntry {
                rel_path: rel,
                size_bytes: raw.len() as u64,
                sha256: sha256_hex(&raw),
            });
        }
    }
    Ok(())
}

/// Phase 1 (Source DN): flushes active MemTables, invokes [`SnapshotTaker::take_snapshot`],
/// captures Tree/Table schema metadata, and computes SHA-256 digests for all snapshot files.
pub fn prepare_region_snapshot_local(
    server: &ClientRpcServer,
    transfer_id: &str,
    region_id: ConsensusGroupId,
    database: &str,
) -> Result<RegionSnapshotManifest> {
    let dir = stage_dir(server.storage.datanode_dir(), transfer_id)?;
    if dir.exists() {
        let _ = fs::remove_dir_all(&dir);
    }
    fs::create_dir_all(&dir)?;

    let mut schema_snap = RegionSchemaSnapshot {
        database: database.to_string(),
        tree_series: Vec::new(),
        table_database: None,
        tables: Vec::new(),
        devices: Vec::new(),
    };

    if let Some(table_db) = database.strip_prefix("table:") {
        if let Some(db_meta) = server.catalog.get_database(table_db) {
            let reg = server.storage.get_or_open_region(&db_meta)?;
            {
                let mut guard = reg.lock();
                SnapshotTaker::take_snapshot(&mut guard, &dir)?;
            }
            let tables = server.catalog.list_tables(table_db).unwrap_or_default();
            let mut devices = Vec::new();
            for tbl in &tables {
                if let Ok(devs) = server.catalog.list_devices(table_db, &tbl.name) {
                    devices.extend(devs);
                }
            }
            schema_snap.table_database = Some(db_meta);
            schema_snap.tables = tables;
            schema_snap.devices = devices;
        }
    } else if database.starts_with("root.") {
        let reg = server.storage.get_or_open_tree_region(database)?;
        {
            let mut guard = reg.lock();
            SnapshotTaker::take_snapshot(&mut guard, &dir)?;
        }
        if let Ok(pat) = PartialPath::parse(&format!("{database}.**")) {
            if let Ok(series) = server.tree_schema.show_timeseries(&pat, false, None) {
                for s in series {
                    let (dev, meas) = s
                        .full_path
                        .rsplit_once('.')
                        .map(|(d, m)| (d.to_string(), m.to_string()))
                        .unwrap_or_else(|| (database.to_string(), s.full_path.clone()));
                    schema_snap.tree_series.push(TreeSeriesSnapshotEntry {
                        full_path: s.full_path,
                        device_path: dev,
                        measurement: meas,
                        data_type: s.data_type,
                        encoding: s.encoding,
                        compressor: s.compressor,
                        is_aligned: s.is_aligned,
                        tags: s.tags,
                        attributes: s.attributes,
                        alias: s.alias,
                    });
                }
            }
        }
    }

    let schema_bytes = serde_json::to_vec(&schema_snap).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!("encode schema snapshot: {e}"),
        )
    })?;
    fs::write(dir.join(SCHEMA_SNAPSHOT_FILENAME), schema_bytes)?;

    let mut files = Vec::new();
    walk_manifest_files(&dir, &dir, &mut files)?;
    let total_bytes = files.iter().map(|f| f.size_bytes).sum();

    Ok(RegionSnapshotManifest {
        transfer_id: transfer_id.to_string(),
        region_id,
        database: database.to_string(),
        total_bytes,
        files,
    })
}

/// Phase 2a (Source DN): reads a chunk `[offset .. offset + length)` from a staged snapshot file
/// and computes its chunk SHA-256 digest.
pub fn read_snapshot_chunk_local(
    server: &ClientRpcServer,
    transfer_id: &str,
    rel_path: &str,
    offset: u64,
    length: usize,
) -> Result<(Vec<u8>, String)> {
    let dir = stage_dir(server.storage.datanode_dir(), transfer_id)?;
    let clean = sanitize_rel_path(rel_path)?;
    let file_path = dir.join(clean);
    let mut f = fs::File::open(&file_path)?;
    f.seek(SeekFrom::Start(offset))?;
    let capped = length.min(SNAPSHOT_CHUNK_BYTES * 4);
    let mut buf = vec![0u8; capped];
    let mut total = 0usize;
    while total < capped {
        let n = f.read(&mut buf[total..])?;
        if n == 0 {
            break;
        }
        total += n;
    }
    buf.truncate(total);
    let digest = sha256_hex(&buf);
    Ok((buf, digest))
}

/// Phase 2b (Target DN): verifies chunk SHA-256, writes chunk at `offset`, and on `is_last_chunk`
/// verifies full-file SHA-256 integrity.
#[allow(clippy::too_many_arguments)]
pub fn receive_snapshot_chunk_local(
    server: &ClientRpcServer,
    transfer_id: &str,
    rel_path: &str,
    offset: u64,
    data: &[u8],
    chunk_sha256: &str,
    is_last_chunk: bool,
    file_sha256: Option<&str>,
) -> Result<()> {
    let actual_chunk = sha256_hex(data);
    if !actual_chunk.eq_ignore_ascii_case(chunk_sha256) {
        return Err(IoTDBError::status(
            TSStatusCode::StorageEngineError,
            format!(
                "snapshot chunk SHA-256 mismatch for '{rel_path}' at offset {offset}: expected {chunk_sha256}, got {actual_chunk}"
            ),
        ));
    }

    let dir = recv_dir(server.storage.datanode_dir(), transfer_id)?;
    let clean = sanitize_rel_path(rel_path)?;
    let dst = dir.join(clean);
    if let Some(parent) = dst.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(offset == 0)
        .open(&dst)?;
    f.seek(SeekFrom::Start(offset))?;
    f.write_all(data)?;
    if is_last_chunk {
        f.sync_data()?;
        drop(f);
        if let Some(expected_file_sha) = file_sha256 {
            let full = fs::read(&dst)?;
            let actual_file = sha256_hex(&full);
            if !actual_file.eq_ignore_ascii_case(expected_file_sha) {
                return Err(IoTDBError::status(
                    TSStatusCode::StorageEngineError,
                    format!(
                        "snapshot file SHA-256 mismatch for '{rel_path}': expected {expected_file_sha}, got {actual_file}"
                    ),
                ));
            }
        }
    }
    Ok(())
}

/// Rewrites `snapshot.log` and directory layout if a Table database's local `data_region_id` on
/// the target DataNode differs from the source DataNode's local `data_region_id`.
fn remap_table_snapshot_region_dir(
    dir: &Path,
    table_db: &str,
    src_region_id: i32,
    dst_region_id: i32,
) -> Result<()> {
    if src_region_id == dst_region_id {
        return Ok(());
    }
    let src_s = src_region_id.to_string();
    let dst_s = dst_region_id.to_string();
    for space in ["sequence", "unsequence"] {
        let old_dir = dir.join(space).join(table_db).join(&src_s);
        if old_dir.exists() {
            let new_dir = dir.join(space).join(table_db).join(&dst_s);
            if let Some(parent) = new_dir.parent() {
                fs::create_dir_all(parent)?;
            }
            fs::rename(&old_dir, &new_dir)?;
        }
    }
    let log_path = dir.join(SNAPSHOT_LOG_FILENAME);
    if log_path.exists() {
        let text = fs::read_to_string(&log_path)?;
        let mut rewritten = String::with_capacity(text.len());
        for line in text.lines() {
            let tokens: Vec<&str> = line.split_whitespace().collect();
            if tokens.len() >= 5 && tokens[1] == table_db && tokens[2] == src_s {
                rewritten.push_str(&format!(
                    "{} {} {} {} {}\n",
                    tokens[0], tokens[1], dst_s, tokens[3], tokens[4]
                ));
            } else {
                rewritten.push_str(line);
                rewritten.push('\n');
            }
        }
        fs::write(&log_path, rewritten)?;
    }
    Ok(())
}

/// Phase 3 (Target DN): restores schema definitions, invokes [`SnapshotLoader::load_snapshot`]
/// to mount all transferred TsFiles, invalidates cached `DataRegion` handles so queries see the
/// restored TsFiles immediately, and cleans up the receive staging directory.
pub fn load_region_snapshot_local(
    server: &ClientRpcServer,
    transfer_id: &str,
    database: &str,
) -> Result<usize> {
    let dir = recv_dir(server.storage.datanode_dir(), transfer_id)?;
    if !dir.exists() {
        return Err(IoTDBError::status(
            TSStatusCode::StorageEngineError,
            format!("received snapshot directory for transfer '{transfer_id}' not found"),
        ));
    }

    let mut table_remap: Option<(String, i32, i32)> = None;

    let schema_path = dir.join(SCHEMA_SNAPSHOT_FILENAME);
    if schema_path.exists() {
        let raw = fs::read(&schema_path)?;
        let snap: RegionSchemaSnapshot = serde_json::from_slice(&raw).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("decode schema snapshot: {e}"),
            )
        })?;

        if let Some(src_db_meta) = snap.table_database {
            let dst_meta = server.catalog.create_database(
                &src_db_meta.name,
                true,
                src_db_meta.properties.clone(),
            )?;
            table_remap = Some((
                dst_meta.name.clone(),
                src_db_meta.data_region_id,
                dst_meta.data_region_id,
            ));
            for tbl in snap.tables {
                let _ = server.catalog.create_table(
                    &tbl.database,
                    &tbl.name,
                    tbl.columns,
                    tbl.properties,
                    tbl.comment,
                    true,
                );
            }
            for dev in snap.devices {
                let _ = server.catalog.upsert_device(
                    &dev.database,
                    &dev.table,
                    dev.tag_values,
                    dev.attributes,
                );
            }
        } else if snap.database.starts_with("root.") {
            if let Ok(db_path) = PartialPath::parse(&snap.database) {
                let _ = server.tree_schema.create_database(&db_path, None);
            }
            // Group aligned series by device path; create non-aligned series individually.
            let mut aligned_by_dev: BTreeMap<String, Vec<MeasurementSpec>> = BTreeMap::new();
            for s in snap.tree_series {
                let spec = MeasurementSpec {
                    name: s.measurement,
                    data_type: s.data_type,
                    encoding: s.encoding,
                    compressor: s.compressor,
                    tags: s.tags,
                    attributes: s.attributes,
                    alias: s.alias,
                };
                if s.is_aligned {
                    aligned_by_dev.entry(s.device_path).or_default().push(spec);
                } else if let Ok(fp) = PartialPath::parse(&s.full_path) {
                    let _ = server.tree_schema.create_timeseries(&fp, spec);
                }
            }
            for (dev, specs) in aligned_by_dev {
                if let Ok(dp) = PartialPath::parse(&dev) {
                    let _ = server.tree_schema.create_aligned_timeseries(&dp, specs);
                }
            }
        }
    }

    if let Some((tbl_db, src_rid, dst_rid)) = table_remap {
        remap_table_snapshot_region_dir(&dir, &tbl_db, src_rid, dst_rid)?;
    }

    let restored = if dir.join(SNAPSHOT_LOG_FILENAME).exists() {
        SnapshotLoader::load_snapshot(&dir, server.storage.datanode_dir())?
    } else {
        0
    };

    let storage_key = database.strip_prefix("table:").unwrap_or(database);
    server.storage.invalidate_region_handle(storage_key);

    let _ = fs::remove_dir_all(&dir);
    Ok(restored)
}

/// Phase 5 (Source DN): removes staged snapshot files and safely defer-deletes old TsFiles via
/// `TsFileManager::delete_or_defer_files` (honoring Windows file-handle pin safety).
pub fn cleanup_migrated_region_local(
    server: &ClientRpcServer,
    transfer_id: Option<&str>,
    database: &str,
    purge_local_files: bool,
) -> Result<()> {
    if let Some(tid) = transfer_id {
        if let Ok(dir) = stage_dir(server.storage.datanode_dir(), tid) {
            let _ = fs::remove_dir_all(dir);
        }
    }

    if purge_local_files {
        let reg_opt = if let Some(table_db) = database.strip_prefix("table:") {
            server
                .catalog
                .get_database(table_db)
                .and_then(|meta| server.storage.get_or_open_region(&meta).ok())
        } else if database.starts_with("root.") {
            server.storage.get_or_open_tree_region(database).ok()
        } else {
            None
        };
        if let Some(reg) = reg_opt {
            let mut guard = reg.lock();
            let _ = guard.sync_flush();
            let paths: Vec<PathBuf> = guard
                .tsfile_manager()
                .all_sequence_files()
                .into_iter()
                .chain(guard.tsfile_manager().all_unsequence_files())
                .map(|r| r.tsfile_path.clone())
                .collect();
            if !paths.is_empty() {
                guard.tsfile_manager_mut().remove_by_paths(&paths);
                guard.tsfile_manager().delete_or_defer_files(&paths);
            }
        }
        let storage_key = database.strip_prefix("table:").unwrap_or(database);
        server.storage.invalidate_region_handle(storage_key);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sha256_matches_nist_test_vectors() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        assert_eq!(
            sha256_hex(b"abc"),
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }

    #[test]
    fn parses_all_cluster_ops_sql_forms() {
        assert_eq!(
            parse_cluster_ops_sql("MIGRATE REGION 1 FROM 101 TO 103;"),
            Some(ClusterOpsCommand::MigrateRegion {
                region_id: 1,
                from_dn: 101,
                to_dn: 103
            })
        );
        assert_eq!(
            parse_cluster_ops_sql("extend region 2 to 104"),
            Some(ClusterOpsCommand::ExtendRegion {
                region_id: 2,
                to_dn: 104
            })
        );
        assert_eq!(
            parse_cluster_ops_sql("REMOVE REGION 3 FROM 102;"),
            Some(ClusterOpsCommand::RemoveRegion {
                region_id: 3,
                from_dn: 102
            })
        );
        assert_eq!(
            parse_cluster_ops_sql("REMOVE DATANODE 101, 102"),
            Some(ClusterOpsCommand::RemoveDataNodes {
                dn_ids: vec![101, 102]
            })
        );
        assert_eq!(parse_cluster_ops_sql("SELECT * FROM root.sg.d1"), None);
    }
}
