// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/storageengine/load/
// - iotdb-client/cli/src/main/java/org/apache/iotdb/tool/data/ExportData.java
// - iotdb-client/cli/src/main/java/org/apache/iotdb/tool/data/ImportData.java

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_query::{execute_tree_advanced_query_sql, TreeDataSource};
use iotdb_schema::SchemaRegion;
use iotdb_storage::DataRegion;
use parking_lot::Mutex;
use tsfile::enums::TSDataType;
use tsfile::reader::{Pagination, TsFileSequenceReader, TsValue};

use crate::storage_engine::StorageEngine;
use crate::tree_write::{infer_type_from_str, parse_str_as_type, write_tree_row, TreeWriteConfig};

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
}

/// Loads a single `.tsfile` (or recursively all `.tsfile` files in a directory) into
/// `SchemaRegion` + `StorageEngine` (`LOAD '<path>'`).
pub fn load_tsfile_into_tree(
    path: impl AsRef<Path>,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<LoadTsFileReport> {
    // Upstream #19534: reject LOAD when target disk is low / node is read-only.
    storage.check_writable()?;

    let path = path.as_ref();
    let mut files = Vec::new();
    if path.is_dir() {
        for entry in fs::read_dir(path).map_err(|e| {
            IoTDBError::status(TSStatusCode::IllegalParameter, format!("read dir: {e}"))
        })? {
            let p = entry
                .map_err(|e| IoTDBError::status(TSStatusCode::IllegalParameter, e.to_string()))?
                .path();
            if p.extension().and_then(|e| e.to_str()) == Some("tsfile") {
                files.push(p);
            }
        }
        files.sort();
    } else {
        files.push(path.to_path_buf());
    }

    let mut report = LoadTsFileReport::default();
    for file_path in files {
        // Upstream #19395: validate TsFile magic header & trailer with clear diagnostics before LOAD.
        validate_tsfile_integrity(&file_path)?;
        let reader = TsFileSequenceReader::open(&file_path)?;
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
                    cfg,
                )?;
            }
        }
    }

    Ok(report)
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
