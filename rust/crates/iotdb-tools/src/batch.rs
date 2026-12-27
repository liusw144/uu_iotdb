//! Batch CLI operations for `iotdb-tools`:
//! - `import-data` (CSV -> Tree or Table REST ingestion)
//! - `export-data` (SQL SELECT -> RFC 4180 CSV file)
//! - `load-tsfile` (`LOAD '<path>'` over REST)
//! - `export-schema` (Tree / Table schema dump to runnable `.sql`)
//! - `import-schema` (replays `.sql` DDL file statement-by-statement)

use std::fs;
use std::path::Path;

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::shell::{base64_encode, http_post_json};

/// Connection target for batch CLI commands.
#[derive(Debug, Clone)]
pub struct BatchConnConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub dialect: String,
    pub database: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImportDataReport {
    pub rows_imported: usize,
    pub statements_executed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportDataReport {
    pub rows_exported: usize,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ImportSchemaReport {
    pub statements_executed: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ExportSchemaReport {
    pub statements_exported: usize,
}

fn rest_exec(cfg: &BatchConnConfig, sql: &str, is_query: bool) -> Result<Value> {
    let dialect = cfg.dialect.trim().to_ascii_lowercase();
    let (path, payload) = if dialect == "table" {
        let mut obj = json!({ "sql": sql });
        if let Some(ref db) = cfg.database {
            obj["database"] = Value::String(db.clone());
        }
        let ep = if is_query {
            "/rest/table/v1/query"
        } else {
            "/rest/table/v1/nonQuery"
        };
        (ep, obj.to_string())
    } else {
        let ep = if is_query {
            "/rest/v2/query"
        } else {
            "/rest/v2/nonQuery"
        };
        (ep, json!({ "sql": sql }).to_string())
    };
    let auth = format!(
        "Basic {}",
        base64_encode(format!("{}:{}", cfg.username, cfg.password).as_bytes())
    );
    let (status, body) = http_post_json(&cfg.host, cfg.port, path, &payload, Some(&auth))?;
    let val: Value = serde_json::from_str(&body)
        .with_context(|| format!("invalid JSON response from HTTP {status} {path}: {body}"))?;
    if status >= 400 {
        return Err(anyhow!("HTTP {status}: {body}"));
    }
    if let Some(code) = val.get("code").and_then(|c| c.as_i64()) {
        if code != 200 {
            let msg = val.get("message").and_then(|m| m.as_str()).unwrap_or("");
            return Err(anyhow!("SQL failed (code={code}): {msg} [sql={sql}]"));
        }
    }
    Ok(val)
}

/// Imports rows from a CSV file into Tree (`Time,root.db.d1.s1,...`) or Table (`time,col1,...`) model.
pub fn import_data_csv(
    cfg: &BatchConnConfig,
    input_csv: &Path,
    table_name: Option<&str>,
) -> Result<ImportDataReport> {
    let content = fs::read_to_string(input_csv)
        .with_context(|| format!("read CSV {}", input_csv.display()))?;
    let mut lines = content.lines().map(str::trim).filter(|l| !l.is_empty());
    let Some(header_line) = lines.next() else {
        return Ok(ImportDataReport {
            rows_imported: 0,
            statements_executed: 0,
        });
    };
    let headers = parse_csv_row(header_line);
    if headers.len() < 2 {
        return Err(anyhow!(
            "CSV header must contain at least Time and one data column"
        ));
    }

    let is_table = cfg.dialect.eq_ignore_ascii_case("table");
    let mut rows_imported = 0usize;
    let mut statements_executed = 0usize;

    if is_table {
        let tbl = table_name
            .ok_or_else(|| anyhow!("--table <name> is required for table-dialect import-data"))?;
        let col_list = headers.join(", ");
        for line in lines {
            let cells = parse_csv_row(line);
            if cells.len() != headers.len() {
                continue;
            }
            let vals: Vec<String> = cells.iter().map(|c| format_sql_literal(c)).collect();
            let sql = format!(
                "INSERT INTO {tbl} ({col_list}) VALUES ({})",
                vals.join(", ")
            );
            rest_exec(cfg, &sql, false)?;
            rows_imported += 1;
            statements_executed += 1;
        }
    } else {
        // Group columns by device path (`root.db.d1.s1` -> device `root.db.d1`, meas `s1`).
        let mut device_cols: Vec<(String, Vec<(usize, String)>)> = Vec::new();
        for (idx, h) in headers.iter().enumerate().skip(1) {
            let Some((dev, meas)) = h.rsplit_once('.') else {
                return Err(anyhow!(
                    "Tree CSV column '{h}' must be a full path like root.db.d1.s1"
                ));
            };
            if let Some((_, list)) = device_cols.iter_mut().find(|(d, _)| d == dev) {
                list.push((idx, meas.to_string()));
            } else {
                device_cols.push((dev.to_string(), vec![(idx, meas.to_string())]));
            }
        }
        for line in lines {
            let cells = parse_csv_row(line);
            if cells.len() != headers.len() {
                continue;
            }
            let ts = cells[0].trim();
            for (dev, cols) in &device_cols {
                let mut m_names = Vec::new();
                let mut m_vals = Vec::new();
                for (c_idx, meas) in cols {
                    let raw = cells[*c_idx].trim();
                    if raw.is_empty() || raw.eq_ignore_ascii_case("null") {
                        continue;
                    }
                    m_names.push(meas.as_str());
                    m_vals.push(format_sql_literal(raw));
                }
                if m_names.is_empty() {
                    continue;
                }
                let sql = format!(
                    "INSERT INTO {dev}(timestamp, {}) VALUES ({ts}, {})",
                    m_names.join(", "),
                    m_vals.join(", ")
                );
                rest_exec(cfg, &sql, false)?;
                statements_executed += 1;
            }
            rows_imported += 1;
        }
    }

    Ok(ImportDataReport {
        rows_imported,
        statements_executed,
    })
}

/// Executes a `SELECT` query over REST and writes the result to an RFC 4180 CSV file.
pub fn export_data_csv(
    cfg: &BatchConnConfig,
    sql: &str,
    output_csv: &Path,
) -> Result<ExportDataReport> {
    let val = rest_exec(cfg, sql, true)?;
    let mut columns = Vec::new();
    let mut rows: Vec<Vec<String>> = Vec::new();

    if let (Some(cols), Some(dataset)) = (
        val.get("column_names").and_then(|v| v.as_array()),
        val.get("dataset").and_then(|v| v.as_array()),
    ) {
        columns = cols.iter().map(cell_to_csv_value).collect();
        for r in dataset {
            if let Some(arr) = r.as_array() {
                rows.push(arr.iter().map(cell_to_csv_value).collect());
            }
        }
    } else if let (Some(exprs), Some(values)) = (
        val.get("expressions").and_then(|v| v.as_array()),
        val.get("values").and_then(|v| v.as_array()),
    ) {
        let timestamps = val
            .get("timestamps")
            .and_then(|v| v.as_array())
            .filter(|t| !t.is_empty());
        if timestamps.is_some() {
            columns.push("Time".to_string());
        }
        columns.extend(exprs.iter().map(cell_to_csv_value));
        let n_rows = timestamps
            .map(|t| t.len())
            .or_else(|| values.first().and_then(|c| c.as_array()).map(|a| a.len()))
            .unwrap_or(0);
        for r in 0..n_rows {
            let mut row = Vec::with_capacity(columns.len());
            if let Some(ts) = timestamps {
                row.push(ts.get(r).map(cell_to_csv_value).unwrap_or_default());
            }
            for col in values {
                row.push(
                    col.as_array()
                        .and_then(|a| a.get(r))
                        .map(cell_to_csv_value)
                        .unwrap_or_default(),
                );
            }
            rows.push(row);
        }
    }

    if let Some(parent) = output_csv.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let mut out = String::new();
    out.push_str(&encode_csv_row(&columns));
    out.push('\n');
    for r in &rows {
        out.push_str(&encode_csv_row(r));
        out.push('\n');
    }
    fs::write(output_csv, out).with_context(|| format!("write CSV {}", output_csv.display()))?;

    Ok(ExportDataReport {
        rows_exported: rows.len(),
        columns,
    })
}

/// Triggers `LOAD '<path>'` on the target DataNode via REST.
pub fn load_tsfile_remote(
    cfg: &BatchConnConfig,
    path: &Path,
    on_success: Option<&str>,
    database_level: Option<usize>,
) -> Result<String> {
    let mut opts = Vec::new();
    if let Some(os) = on_success {
        let escaped_os = os.replace('\'', "''");
        opts.push(format!("'on-success'='{escaped_os}'"));
    }
    if let Some(lvl) = database_level {
        opts.push(format!("'database-level'='{lvl}'"));
    }
    let path_str = path
        .to_string_lossy()
        .replace('\\', "/")
        .replace('\'', "''");
    let sql = if opts.is_empty() {
        format!("LOAD '{path_str}'")
    } else {
        format!("LOAD '{path_str}' WITH ({})", opts.join(", "))
    };
    let val = rest_exec(cfg, &sql, false)?;
    Ok(val
        .get("message")
        .and_then(|m| m.as_str())
        .unwrap_or("EXECUTE_STATEMENT_SUCCESS")
        .to_string())
}

/// Exports Tree or Table schema metadata from DataNode into a runnable `.sql` file.
pub fn export_schema_sql(cfg: &BatchConnConfig, output_sql: &Path) -> Result<ExportSchemaReport> {
    let mut stmts = Vec::new();
    let is_table = cfg.dialect.eq_ignore_ascii_case("table");

    if is_table {
        let dbs = rest_exec(cfg, "SHOW DATABASES", true)?;
        let db_names = extract_first_column(&dbs);
        for db in db_names {
            if db.eq_ignore_ascii_case("information_schema") {
                continue;
            }
            if let Some(ref filter_db) = cfg.database {
                if !db.eq_ignore_ascii_case(filter_db) {
                    continue;
                }
            }
            stmts.push(format!("CREATE DATABASE IF NOT EXISTS {db};"));
            let mut db_cfg = cfg.clone();
            db_cfg.database = Some(db.clone());
            let tbls = rest_exec(&db_cfg, &format!("SHOW TABLES FROM {db}"), true)?;
            for tbl in extract_first_column(&tbls) {
                let desc = rest_exec(&db_cfg, &format!("DESCRIBE {db}.{tbl}"), true)?;
                if let Some(rows) = desc.get("dataset").and_then(|v| v.as_array()) {
                    let mut col_defs = Vec::new();
                    for r in rows {
                        if let Some(arr) = r.as_array() {
                            let cname = arr.first().map(cell_to_csv_value).unwrap_or_default();
                            let ctype = arr.get(1).map(cell_to_csv_value).unwrap_or_default();
                            let ccat = arr.get(2).map(cell_to_csv_value).unwrap_or_default();
                            if !cname.is_empty() && !ctype.is_empty() {
                                col_defs.push(format!("{cname} {ctype} {ccat}"));
                            }
                        }
                    }
                    if !col_defs.is_empty() {
                        stmts.push(format!(
                            "CREATE TABLE IF NOT EXISTS {db}.{tbl} ({});",
                            col_defs.join(", ")
                        ));
                    }
                }
            }
        }
    } else {
        let dbs = rest_exec(cfg, "SHOW DATABASES root.**", true)?;
        for db in extract_first_column(&dbs) {
            stmts.push(format!("CREATE DATABASE {db};"));
        }
        let ts = rest_exec(cfg, "SHOW TIMESERIES root.**", true)?;
        if let (Some(exprs), Some(values)) = (
            ts.get("expressions").and_then(|v| v.as_array()),
            ts.get("values").and_then(|v| v.as_array()),
        ) {
            let find_col = |name: &str| {
                exprs
                    .iter()
                    .position(|e| e.as_str().is_some_and(|s| s.eq_ignore_ascii_case(name)))
            };
            let p_idx = find_col("Timeseries").unwrap_or(0);
            let dt_idx = find_col("DataType").unwrap_or(2);
            let enc_idx = find_col("Encoding");
            let comp_idx = find_col("Compression").or_else(|| find_col("Compressor"));
            let n = values
                .get(p_idx)
                .and_then(|c| c.as_array())
                .map(|a| a.len())
                .unwrap_or(0);
            for i in 0..n {
                let path = col_cell(values, p_idx, i);
                let dt = col_cell(values, dt_idx, i);
                let enc = enc_idx
                    .map(|idx| col_cell(values, idx, i))
                    .unwrap_or_default();
                let comp = comp_idx
                    .map(|idx| col_cell(values, idx, i))
                    .unwrap_or_default();
                if !path.is_empty() && !dt.is_empty() {
                    let mut ddl = format!("CREATE TIMESERIES {path} WITH DATATYPE={dt}");
                    if !enc.is_empty() {
                        ddl.push_str(&format!(", ENCODING={enc}"));
                    }
                    if !comp.is_empty() {
                        ddl.push_str(&format!(", COMPRESSOR={comp}"));
                    }
                    ddl.push(';');
                    stmts.push(ddl);
                }
            }
        }
    }

    if let Some(parent) = output_sql.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    fs::write(output_sql, stmts.join("\n") + "\n")
        .with_context(|| format!("write schema SQL {}", output_sql.display()))?;
    Ok(ExportSchemaReport {
        statements_exported: stmts.len(),
    })
}

/// Imports DDL statements from a `.sql` file into the target DataNode via REST.
pub fn import_schema_sql(cfg: &BatchConnConfig, input_sql: &Path) -> Result<ImportSchemaReport> {
    let raw = fs::read_to_string(input_sql)
        .with_context(|| format!("read schema SQL {}", input_sql.display()))?;
    let mut executed = 0usize;
    let mut buf = String::new();
    for line in raw.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("--") {
            continue;
        }
        if !buf.is_empty() {
            buf.push(' ');
        }
        buf.push_str(trimmed);
        if buf.ends_with(';') {
            let stmt = buf.trim_end_matches(';').trim().to_string();
            buf.clear();
            if !stmt.is_empty() {
                rest_exec(cfg, &stmt, false)?;
                executed += 1;
            }
        }
    }
    let tail = buf.trim().trim_end_matches(';').trim();
    if !tail.is_empty() {
        rest_exec(cfg, tail, false)?;
        executed += 1;
    }
    Ok(ImportSchemaReport {
        statements_executed: executed,
    })
}

fn col_cell(values: &[Value], col_idx: usize, row_idx: usize) -> String {
    values
        .get(col_idx)
        .and_then(|c| c.as_array())
        .and_then(|a| a.get(row_idx))
        .map(cell_to_csv_value)
        .unwrap_or_default()
}

fn extract_first_column(val: &Value) -> Vec<String> {
    if let Some(rows) = val.get("dataset").and_then(|v| v.as_array()) {
        return rows
            .iter()
            .filter_map(|r| r.as_array()?.first())
            .map(cell_to_csv_value)
            .filter(|s| !s.is_empty())
            .collect();
    }
    if let Some(cols) = val.get("values").and_then(|v| v.as_array()) {
        if let Some(first) = cols.first().and_then(|c| c.as_array()) {
            return first
                .iter()
                .map(cell_to_csv_value)
                .filter(|s| !s.is_empty())
                .collect();
        }
    }
    Vec::new()
}

fn format_sql_literal(raw: &str) -> String {
    let t = raw.trim();
    if t.eq_ignore_ascii_case("null") || t.is_empty() {
        return "NULL".to_string();
    }
    if t.eq_ignore_ascii_case("true") || t.eq_ignore_ascii_case("false") {
        return t.to_ascii_lowercase();
    }
    if t.parse::<i64>().is_ok() || t.parse::<f64>().is_ok() {
        return t.to_string();
    }
    format!("'{}'", t.replace('\'', "''"))
}

fn cell_to_csv_value(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn encode_csv_row(cells: &[String]) -> String {
    cells
        .iter()
        .map(|c| {
            if c.contains(',') || c.contains('"') || c.contains('\n') || c.contains('\r') {
                format!("\"{}\"", c.replace('"', "\"\""))
            } else {
                c.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn parse_csv_row(line: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let chars: Vec<char> = line.chars().collect();
    let mut i = 0usize;
    while i < chars.len() {
        let c = chars[i];
        if in_quotes {
            if c == '"' {
                if chars.get(i + 1) == Some(&'"') {
                    cur.push('"');
                    i += 2;
                    continue;
                }
                in_quotes = false;
            } else {
                cur.push(c);
            }
        } else if c == '"' {
            in_quotes = true;
        } else if c == ',' {
            out.push(std::mem::take(&mut cur));
        } else {
            cur.push(c);
        }
        i += 1;
    }
    out.push(cur);
    out
}
