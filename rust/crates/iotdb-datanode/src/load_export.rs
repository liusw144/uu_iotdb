// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/load/
// - iotdb-client/cli/src/main/java/org/apache/iotdb/tool/data/ExportData.java
// - iotdb-client/cli/src/main/java/org/apache/iotdb/tool/data/ImportData.java

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_query::{execute_tree_advanced_query_sql, TreeDataSource};
use iotdb_schema::SchemaRegion;
use iotdb_storage::DataRegion;
use parking_lot::Mutex;
use tsfile::enums::{ColumnCategory as TsColCat, TSDataType};
use tsfile::reader::{DeviceTableModelReader, Pagination, TsFileSequenceReader, TsValue};

use crate::catalog::{Catalog, ColumnCategory};
use crate::storage_engine::StorageEngine;
use crate::tree_write::{infer_type_from_str, parse_str_as_type, write_tree_row, TreeWriteConfig};
use crate::write::{write_table_batch, IncomingColumn};

static STAGE_SEQ: AtomicU64 = AtomicU64::new(1);

/// Options controlling `LOAD '<path>' [ON_SUCCESS='delete|none'] [DATABASE_LEVEL=N] ...`.
#[derive(Debug, Clone, Default)]
pub struct LoadTsFileOptions {
    /// If `true` (`ON_SUCCESS='delete'`), deletes source `.tsfile` files after successful load.
    pub on_success_delete: bool,
    /// Optional `DATABASE_LEVEL=N` override for auto-creating Tree databases.
    pub database_level: Option<usize>,
    /// Optional `DATABASE_NAME='<db>'` target database (accepts both `sg` and `root.sg`).
    pub database_name: Option<String>,
    /// Whether to validate TsFile magic/integrity before loading (default `true`).
    pub verify: bool,
}

impl LoadTsFileOptions {
    pub fn default_verified() -> Self {
        Self {
            on_success_delete: false,
            database_level: None,
            database_name: None,
            verify: true,
        }
    }
}

struct StorageTreeDataSource<'a>(&'a StorageEngine);

impl TreeDataSource for StorageTreeDataSource<'_> {
    fn get_region(&self, database: &str) -> Result<Option<Arc<Mutex<DataRegion>>>> {
        Ok(Some(self.0.get_or_open_tree_region(database)?))
    }
}

/// Summary returned by `LOAD '<tsfile_or_dir>'`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoadTsFileReport {
    pub files_loaded: usize,
    pub devices_loaded: usize,
    pub points_loaded: usize,
    pub hard_linked_files: usize,
    pub copied_fallback_files: usize,
}

/// Loads a single `.tsfile` (or recursively all `.tsfile` files in a directory) into
/// `SchemaRegion` + `StorageEngine` (`LOAD '<path>'`).
pub fn load_tsfile_into_tree(
    path: impl AsRef<Path>,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<LoadTsFileReport> {
    load_tsfile_into_tree_with_options(
        path,
        schema,
        storage,
        cfg,
        &LoadTsFileOptions::default_verified(),
    )
}

/// Loads `.tsfile` file(s) into Tree model with full Apache IoTDB 2.0.12 options:
/// `ON_SUCCESS='delete|none'`, `DATABASE_LEVEL=N`, `DATABASE_NAME` (supporting existing `root.`
/// prefix), and safe staging with hard-link -> copy fallback.
pub fn load_tsfile_into_tree_with_options(
    path: impl AsRef<Path>,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
    opts: &LoadTsFileOptions,
) -> Result<LoadTsFileReport> {
    // Upstream #19534: reject LOAD when target disk is low / node is read-only.
    storage.check_writable()?;
    validate_load_source_path(path.as_ref(), storage)?;

    let mut effective_cfg = cfg.clone();
    if let Some(level) = opts.database_level {
        effective_cfg.default_storage_group_level = level.max(1);
    }

    // Upstream 2.0.12: accept DATABASE_NAME with or without `root.` prefix.
    if let Some(ref db_raw) = opts.database_name {
        let trimmed = db_raw.trim();
        if !trimmed.is_empty() {
            let db_full = if trimmed.starts_with("root.") || trimmed == "root" {
                trimmed.to_string()
            } else {
                format!("root.{trimmed}")
            };
            let db_path = PartialPath::parse(&db_full)?;
            storage.check_database_space_quota(&db_full)?;
            let _ = schema.create_database(&db_path, None);
        }
    }

    let files = collect_tsfiles_recursive(path.as_ref())?;
    if files.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::LoadFileError,
            format!("no .tsfile found at '{}'", path.as_ref().display()),
        ));
    }

    let staging_dir = storage.datanode_dir().join("load_staging");
    let _ = fs::create_dir_all(&staging_dir);

    let mut report = LoadTsFileReport::default();
    for src_path in files {
        // Stage via hard link first; fall back to copy if cross-device or unsupported.
        let (staged_path, used_hard_link) = stage_tsfile_with_fallback(&src_path, &staging_dir)?;
        if used_hard_link {
            report.hard_linked_files += 1;
        } else {
            report.copied_fallback_files += 1;
        }

        let load_res = (|| -> Result<()> {
            if opts.verify {
                validate_tsfile_integrity(&staged_path)?;
            }
            let reader = TsFileSequenceReader::open(&staged_path)?;
            let devices = reader.all_devices_with_is_aligned()?;
            report.files_loaded += 1;

            for (dev_id, is_aligned) in devices {
                let dev_str = dev_id.to_string();
                let ts_metas = reader.read_device_timeseries_metadata(&dev_id, true)?;
                let mut meas_names = Vec::new();
                let mut meas_types = Vec::new();
                let mut by_time: BTreeMap<i64, Vec<Option<TsValue>>> = BTreeMap::new();

                for meta in ts_metas {
                    if meta.measurement_id.is_empty() {
                        continue;
                    }
                    let col_idx = meas_names.len();
                    meas_names.push(meta.measurement_id.clone());
                    meas_types.push(Some(meta.data_type));
                    let pts = reader.query_series(
                        &dev_id,
                        &meta.measurement_id,
                        None,
                        Pagination::default(),
                    )?;
                    for (t, v_opt) in pts.points {
                        let row = by_time.entry(t).or_default();
                        if row.len() <= col_idx {
                            row.resize(col_idx + 1, None);
                        }
                        if let Some(v) = v_opt {
                            row[col_idx] = Some(v);
                            report.points_loaded += 1;
                        }
                    }
                }

                if meas_names.is_empty() {
                    continue;
                }
                report.devices_loaded += 1;
                let num_cols = meas_names.len();
                for (t, mut vals) in by_time {
                    vals.resize(num_cols, None);
                    write_tree_row(
                        &dev_str,
                        t,
                        &meas_names,
                        &meas_types,
                        vals,
                        is_aligned,
                        schema,
                        storage,
                        &effective_cfg,
                    )?;
                }
            }
            Ok(())
        })();

        // Always clean up staged file (and remove source file only when ON_SUCCESS='delete' & Ok).
        let _ = fs::remove_file(&staged_path);
        load_res?;
        if opts.on_success_delete {
            let _ = fs::remove_file(&src_path);
        }
    }

    Ok(report)
}

/// Loads Table-model `.tsfile` file(s) into `Catalog` + `StorageEngine` (`LOAD '<path>'`).
pub fn load_tsfile_into_table_with_options(
    path: impl AsRef<Path>,
    target_database: &str,
    catalog: &Catalog,
    storage: &StorageEngine,
    opts: &LoadTsFileOptions,
) -> Result<LoadTsFileReport> {
    storage.check_writable()?;
    validate_load_source_path(path.as_ref(), storage)?;
    storage.check_database_space_quota(target_database)?;
    if !catalog.database_exists(target_database) {
        catalog.create_database(target_database, true, BTreeMap::new())?;
    }

    let files = collect_tsfiles_recursive(path.as_ref())?;
    if files.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::LoadFileError,
            format!("no .tsfile found at '{}'", path.as_ref().display()),
        ));
    }

    let staging_dir = storage.datanode_dir().join("load_staging");
    let _ = fs::create_dir_all(&staging_dir);
    let mut report = LoadTsFileReport::default();

    for src_path in files {
        let (staged_path, used_hard_link) = stage_tsfile_with_fallback(&src_path, &staging_dir)?;
        if used_hard_link {
            report.hard_linked_files += 1;
        } else {
            report.copied_fallback_files += 1;
        }

        let load_res = (|| -> Result<()> {
            if opts.verify {
                validate_tsfile_integrity(&staged_path)?;
            }
            let reader = DeviceTableModelReader::open(&staged_path)?;
            let schemas = reader.get_all_table_schemas();
            if schemas.is_empty() {
                return Err(IoTDBError::status(
                    TSStatusCode::LoadFileError,
                    format!(
                        "TsFile '{}' does not contain table-model schemas",
                        src_path.display()
                    ),
                ));
            }
            report.files_loaded += 1;
            for tschema in schemas {
                let col_names: Vec<String> = tschema
                    .column_schemas
                    .iter()
                    .map(|c| c.measurement_name.clone())
                    .collect();
                let col_refs: Vec<&str> = col_names.iter().map(|s| s.as_str()).collect();
                let rs = reader.query(&tschema.table_name, &col_refs, i64::MIN, i64::MAX)?;
                if rs.is_empty() {
                    continue;
                }
                let times: Vec<i64> = rs.rows().iter().map(|r| r.time).collect();
                let mut incoming = Vec::with_capacity(col_names.len());
                for (ci, cs) in tschema.column_schemas.iter().enumerate() {
                    let cat = match tschema
                        .column_categories
                        .get(ci)
                        .copied()
                        .unwrap_or(TsColCat::Field)
                    {
                        TsColCat::Tag => ColumnCategory::Tag,
                        TsColCat::Attribute => ColumnCategory::Attribute,
                        TsColCat::Time => ColumnCategory::Time,
                        TsColCat::Field => ColumnCategory::Field,
                    };
                    let values: Vec<Option<TsValue>> = rs
                        .rows()
                        .iter()
                        .map(|r| r.values.get(ci).cloned().flatten())
                        .collect();
                    incoming.push(IncomingColumn {
                        name: cs.measurement_name.clone(),
                        data_type: cs.data_type,
                        category: cat,
                        values,
                    });
                }
                report.points_loaded += times.len() * col_names.len();
                report.devices_loaded += 1;
                write_table_batch(
                    target_database,
                    &tschema.table_name,
                    times,
                    incoming,
                    catalog,
                    storage,
                )?;
            }
            Ok(())
        })();

        let _ = fs::remove_file(&staged_path);
        load_res?;
        if opts.on_success_delete {
            let _ = fs::remove_file(&src_path);
        }
    }

    Ok(report)
}

fn validate_load_source_path(src: &Path, storage: &StorageEngine) -> Result<()> {
    if !src.is_absolute() {
        for comp in src.components() {
            if matches!(comp, std::path::Component::ParentDir) {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!(
                        "relative LOAD path '{}' must not contain '..' traversal segments",
                        src.display()
                    ),
                ));
            }
        }
    }
    if let (Ok(canon_src), Ok(canon_dn)) =
        (src.canonicalize(), storage.datanode_dir().canonicalize())
    {
        let pipe_recv_dir = canon_dn.join("system").join("pipe_receiver");
        if !canon_src.starts_with(&pipe_recv_dir) {
            for protected in ["data", "wal", "system"] {
                let pdir = canon_dn.join(protected);
                if canon_src.starts_with(&pdir) {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!(
                            "LOAD source '{}' cannot point inside active DataNode '{protected}' directory",
                            src.display()
                        ),
                    ));
                }
            }
        }
    }
    Ok(())
}

fn collect_tsfiles_recursive(path: &Path) -> Result<Vec<PathBuf>> {
    if !path.exists() {
        return Err(IoTDBError::status(
            TSStatusCode::LoadFileError,
            format!("LOAD path does not exist: '{}'", path.display()),
        ));
    }
    let mut files = Vec::new();
    if path.is_dir() {
        let mut stack = vec![path.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir).map_err(|e| {
                IoTDBError::status(TSStatusCode::IllegalParameter, format!("read dir: {e}"))
            })? {
                let p = entry
                    .map_err(|e| IoTDBError::status(TSStatusCode::IllegalParameter, e.to_string()))?
                    .path();
                if p.is_dir() {
                    stack.push(p);
                } else if p
                    .extension()
                    .and_then(|e| e.to_str())
                    .is_some_and(|e| e.eq_ignore_ascii_case("tsfile"))
                {
                    files.push(p);
                }
            }
        }
        files.sort();
    } else {
        files.push(path.to_path_buf());
    }
    Ok(files)
}

fn stage_tsfile_with_fallback(src: &Path, staging_dir: &Path) -> Result<(PathBuf, bool)> {
    let seq = STAGE_SEQ.fetch_add(1, Ordering::Relaxed);
    let fname = src
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("staged.tsfile");
    let dst = staging_dir.join(format!("stage_{seq}_{fname}"));
    if fs::hard_link(src, &dst).is_ok() {
        return Ok((dst, true));
    }
    fs::copy(src, &dst).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::LoadFileError,
            format!(
                "failed to stage TsFile '{}' (hard-link and copy both failed): {e}",
                src.display()
            ),
        )
    })?;
    Ok((dst, false))
}

/// Exports the result of a tree-model `SELECT` SQL query to IoTDB CSV format
/// (`Time,root.sg.d1.s1,...`).
pub fn export_tree_to_csv(
    sql: &str,
    csv_path: impl AsRef<Path>,
    schema: &SchemaRegion,
    storage: &StorageEngine,
) -> Result<usize> {
    let ds = StorageTreeDataSource(storage);
    let rs = execute_tree_advanced_query_sql(sql, schema, &ds, None)?;
    let mut out = String::new();
    let header: Vec<&str> = rs.columns.iter().map(|c| c.name.as_str()).collect();
    out.push_str(&header.join(","));
    out.push('\n');

    for r in 0..rs.row_count {
        let mut cells = Vec::with_capacity(rs.columns.len());
        for col in &rs.columns {
            let cell = match &col.values[r] {
                None => String::new(),
                Some(v) => format_csv_value(v),
            };
            cells.push(cell);
        }
        out.push_str(&cells.join(","));
        out.push('\n');
    }

    fs::write(csv_path, out).map_err(|e| {
        IoTDBError::status(TSStatusCode::InternalServerError, format!("write csv: {e}"))
    })?;
    Ok(rs.row_count)
}

/// Imports an IoTDB CSV file (`Time,root.sg.d1.s1,...`) into `SchemaRegion` + `StorageEngine`.
pub fn import_tree_from_csv(
    csv_path: impl AsRef<Path>,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<usize> {
    storage.check_writable()?;
    validate_load_source_path(csv_path.as_ref(), storage)?;
    let content = fs::read_to_string(csv_path).map_err(|e| {
        IoTDBError::status(TSStatusCode::IllegalParameter, format!("read csv: {e}"))
    })?;
    let mut lines = content.lines().filter(|l| !l.trim().is_empty());
    let header_line = lines
        .next()
        .ok_or_else(|| IoTDBError::status(TSStatusCode::IllegalParameter, "empty CSV file"))?;
    let headers = parse_csv_line(header_line);
    if headers.len() < 2 || !headers[0].trim().eq_ignore_ascii_case("Time") {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "CSV header must start with 'Time,<series_path>,...'",
        ));
    }

    // Group series columns by device path.
    let mut col_specs: Vec<(String, String)> = Vec::with_capacity(headers.len() - 1);
    for h in &headers[1..] {
        let h_trimmed = h.trim();
        let p = PartialPath::parse(h_trimmed)?;
        let dev = p
            .device_path()
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::IllegalPath,
                    format!("invalid series header {h_trimmed}"),
                )
            })?
            .to_string();
        let meas = p.measurement().to_string();
        col_specs.push((dev, meas));
    }

    let mut rows_imported = 0usize;
    for line in lines {
        // Upstream #19607 & #19577: RFC-4180 CSV parsing preserving quotes & embedded commas.
        let fields = parse_csv_line(line);
        if fields.is_empty() {
            continue;
        }
        let ts: i64 = fields[0].trim().parse().map_err(|_| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid CSV timestamp '{}'", fields[0]),
            )
        })?;
        // Group non-empty cells by device.
        type DeviceRowCols = (Vec<String>, Vec<Option<TSDataType>>, Vec<Option<TsValue>>);
        let mut by_dev: BTreeMap<String, DeviceRowCols> = BTreeMap::new();
        for (i, (dev, meas)) in col_specs.iter().enumerate() {
            let raw = fields.get(i + 1).map(String::as_str).unwrap_or("");
            if raw.is_empty() {
                continue;
            }
            let dt = infer_type_from_str(raw, cfg);
            let val = parse_str_as_type(raw, dt)?;
            let entry = by_dev.entry(dev.clone()).or_default();
            entry.0.push(meas.clone());
            entry.1.push(Some(dt));
            entry.2.push(Some(val));
        }
        for (dev, (meas_list, types, vals)) in by_dev {
            write_tree_row(
                &dev, ts, &meas_list, &types, vals, false, schema, storage, cfg,
            )?;
        }
        rows_imported += 1;
    }

    Ok(rows_imported)
}

/// Validates that a `.tsfile` exists, has at least 12 bytes, and starts & ends with `TsFile` magic.
fn validate_tsfile_integrity(path: &Path) -> Result<()> {
    let magic = tsfile::TsFileConstant::MAGIC_BYTES;
    let bytes = fs::read(path).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::LoadFileError,
            format!("cannot read TsFile '{}': {e}", path.display()),
        )
    })?;
    if bytes.len() < 12 || &bytes[..6] != magic || &bytes[bytes.len() - 6..] != magic {
        return Err(IoTDBError::status(
            TSStatusCode::LoadFileError,
            format!(
                "corrupted or incomplete TsFile '{}' (len={}, invalid TsFile magic header/trailer)",
                path.display(),
                bytes.len()
            ),
        ));
    }
    Ok(())
}

/// RFC-4180 CSV line parser preserving single quotes, escaped double quotes (`""` -> `"`),
/// and commas inside quoted text fields (upstream #19607).
pub fn parse_csv_line(line: &str) -> Vec<String> {
    let mut fields = Vec::new();
    let mut cur = String::new();
    let mut chars = line.chars().peekable();
    let mut in_quotes = false;
    while let Some(c) = chars.next() {
        if in_quotes {
            if c == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    cur.push('"');
                } else {
                    in_quotes = false;
                }
            } else {
                cur.push(c);
            }
        } else if c == '"' && cur.is_empty() {
            in_quotes = true;
        } else if c == ',' {
            fields.push(cur);
            cur = String::new();
        } else {
            cur.push(c);
        }
    }
    fields.push(cur);
    fields
}

fn format_csv_value(v: &TsValue) -> String {
    match v {
        TsValue::Boolean(b) => b.to_string(),
        TsValue::Int32(i) | TsValue::Date(i) => i.to_string(),
        TsValue::Int64(i) | TsValue::Timestamp(i) => i.to_string(),
        TsValue::Float(f) => f.to_string(),
        TsValue::Double(d) => d.to_string(),
        TsValue::Text(b) | TsValue::String(b) | TsValue::Blob(b) => {
            let s = String::from_utf8_lossy(b.values()).to_string();
            if s.contains(',') || s.contains('"') || s.contains('\n') {
                format!("\"{}\"", s.replace('"', "\"\""))
            } else {
                s
            }
        }
    }
}
