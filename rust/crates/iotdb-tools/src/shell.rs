//! Interactive & single-shot SQL CLI (`iotdb-tools shell`) for UU-IoTDB.
//!
//! Zero external HTTP/TLS crate overhead (uses `std::net::TcpStream` over HTTP/1.1),
//! supporting both Tree (`/rest/v2/*`) and Table (`/rest/table/v1/*`) dialects,
//! ASCII table rendering, execution timing, and REPL meta-commands (`\help`, `\dialect`,
//! `\db`, `\ping`, `\q`).

use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use serde_json::{json, Value};

/// Configuration for [`run_shell`].
#[derive(Debug, Clone)]
pub struct ShellConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub dialect: String,
    pub database: Option<String>,
    pub execute: Option<String>,
}

/// Runs either single-shot SQL (`-e`) or an interactive REPL against a UU-IoTDB REST endpoint.
pub fn run_shell(mut cfg: ShellConfig) -> Result<()> {
    cfg.dialect = normalize_dialect(&cfg.dialect)?;

    if let Some(sql) = cfg.execute.clone() {
        let out = execute_sql_statement(&cfg, &sql)?;
        println!("{out}");
        return Ok(());
    }

    println!(
        "UU-IoTDB Interactive Shell (connected to http://{}:{}, dialect={})",
        cfg.host, cfg.port, cfg.dialect
    );
    println!("Type SQL ending with ';' or meta-commands: \\help, \\dialect tree|table, \\db <name>, \\ping, \\q");

    // Quick connectivity check (non-fatal warning if server starts later).
    match http_get(&cfg.host, cfg.port, "/ping", None) {
        Ok((200, _)) => println!("Server status: OK"),
        Ok((code, body)) => eprintln!("Warning: /ping returned HTTP {code}: {body}"),
        Err(e) => eprintln!(
            "Warning: cannot reach http://{}:{}: {e}",
            cfg.host, cfg.port
        ),
    }

    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let mut buffer = String::new();

    loop {
        if buffer.is_empty() {
            let db_part = cfg
                .database
                .as_deref()
                .map(|d| format!("/{d}"))
                .unwrap_or_default();
            print!("uu-iotdb({}{})> ", cfg.dialect, db_part);
        } else {
            print!("           -> ");
        }
        stdout.flush()?;

        let mut line = String::new();
        let n = stdin.read_line(&mut line)?;
        if n == 0 {
            println!();
            break;
        }
        let trimmed = line.trim();
        if buffer.is_empty() && trimmed.is_empty() {
            continue;
        }

        if buffer.is_empty() {
            match trimmed {
                "\\q" | "quit" | "exit" | "quit;" | "exit;" => break,
                "\\help" | "help" => {
                    println!("Meta-commands:");
                    println!("  \\dialect tree|table   Switch SQL dialect (Tree or Table model)");
                    println!(
                        "  \\db <database>        Set active database for Table model queries"
                    );
                    println!("  \\ping                 Check server connectivity (/ping)");
                    println!("  \\complete <prefix>    Suggest SQL & meta-command completions");
                    println!("  \\q | exit | quit      Exit the shell");
                    continue;
                }
                _ if trimmed.starts_with("\\complete ") => {
                    let pfx = trimmed.trim_start_matches("\\complete ").trim();
                    let matches = complete_shell_input(pfx);
                    if matches.is_empty() {
                        println!("(no completions for '{pfx}')");
                    } else {
                        println!("{}", matches.join("  "));
                    }
                    continue;
                }
                "\\ping" => {
                    match http_get(&cfg.host, cfg.port, "/ping", None) {
                        Ok((code, body)) => println!("HTTP {code}: {body}"),
                        Err(e) => eprintln!("Error: {e}"),
                    }
                    continue;
                }
                _ if trimmed.starts_with("\\dialect ") => {
                    let next = trimmed.trim_start_matches("\\dialect ").trim();
                    match normalize_dialect(next) {
                        Ok(d) => {
                            cfg.dialect = d;
                            println!("Switched dialect to '{}'", cfg.dialect);
                        }
                        Err(e) => eprintln!("Error: {e}"),
                    }
                    continue;
                }
                _ if trimmed.starts_with("\\db ") => {
                    let db = trimmed.trim_start_matches("\\db ").trim();
                    if db.is_empty() {
                        cfg.database = None;
                        println!("Cleared active database");
                    } else {
                        cfg.database = Some(db.to_string());
                        println!("Active database set to '{db}'");
                    }
                    continue;
                }
                _ => {}
            }
        }

        if !buffer.is_empty() {
            buffer.push(' ');
        }
        buffer.push_str(trimmed);

        if buffer.ends_with(';') || !buffer.contains('\n') {
            let stmt = buffer.trim().trim_end_matches(';').trim().to_string();
            buffer.clear();
            if stmt.is_empty() {
                continue;
            }
            let start = Instant::now();
            match execute_sql_statement(&cfg, &stmt) {
                Ok(rendered) => {
                    println!("{rendered}");
                    println!("Cost: {:.2} ms", start.elapsed().as_secs_f64() * 1000.0);
                }
                Err(e) => eprintln!("Error: {e}"),
            }
        }
    }

    Ok(())
}

/// Executes one SQL statement against the configured UU-IoTDB REST endpoint and returns a
/// human-readable ASCII table or status line.
pub fn execute_sql_statement(cfg: &ShellConfig, sql: &str) -> Result<String> {
    let is_query = is_query_sql(sql);
    let (path, payload) = if cfg.dialect == "table" {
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
        .with_context(|| format!("invalid JSON from HTTP {status} {path}: {body}"))?;

    if status >= 400 {
        return Err(anyhow!(
            "HTTP {status}: {}",
            val.get("message").and_then(|m| m.as_str()).unwrap_or(&body)
        ));
    }
    Ok(format_rest_response(&val))
}

/// Returns sorted SQL keyword and REPL meta-command completion suggestions matching `prefix`.
pub fn complete_shell_input(prefix: &str) -> Vec<&'static str> {
    const CANDIDATES: &[&str] = &[
        "\\complete",
        "\\db",
        "\\dialect",
        "\\help",
        "\\ping",
        "\\q",
        "ALTER TABLE",
        "CALL INFERENCE",
        "COUNT TIMESERIES",
        "CREATE CONTINUOUS QUERY",
        "CREATE DATABASE",
        "CREATE FUNCTION",
        "CREATE MODEL",
        "CREATE PIPE",
        "CREATE SCHEMA TEMPLATE",
        "CREATE TABLE",
        "CREATE TIMESERIES",
        "CREATE TOPIC",
        "CREATE TRIGGER",
        "CREATE VIEW",
        "DELETE FROM",
        "DESCRIBE",
        "DROP CONTINUOUS QUERY",
        "DROP DATABASE",
        "DROP FUNCTION",
        "DROP MODEL",
        "DROP PIPE",
        "DROP TABLE",
        "DROP TIMESERIES",
        "DROP TOPIC",
        "DROP TRIGGER",
        "DROP VIEW",
        "EXPLAIN ANALYZE",
        "GRANT",
        "INSERT INTO",
        "LOAD",
        "LOAD CONFIGURATION",
        "LOAD MODEL",
        "REVOKE",
        "SELECT",
        "SELECT LAST",
        "SET SPACE QUOTA",
        "SHOW AINODES",
        "SHOW AI_DEVICES",
        "SHOW CLUSTER",
        "SHOW CONTINUOUS QUERIES",
        "SHOW DATABASES",
        "SHOW DEVICES",
        "SHOW DISK_USAGE",
        "SHOW FUNCTIONS",
        "SHOW LOADED MODELS",
        "SHOW MODELS",
        "SHOW PIPES",
        "SHOW SUBSCRIPTIONS",
        "SHOW TABLES",
        "SHOW TIMESERIES",
        "SHOW TOPICS",
        "SHOW TRIGGERS",
        "START PIPE",
        "STOP PIPE",
        "UNLOAD MODEL",
        "USE",
    ];
    let p = prefix.trim().to_ascii_uppercase();
    CANDIDATES
        .iter()
        .copied()
        .filter(|c| p.is_empty() || c.to_ascii_uppercase().starts_with(&p))
        .collect()
}

/// Returns true for SQL statements that return a tabular result set.
pub fn is_query_sql(sql: &str) -> bool {
    let first = sql
        .split_whitespace()
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    matches!(
        first.as_str(),
        "SELECT" | "SHOW" | "COUNT" | "DESCRIBE" | "DESC" | "EXPLAIN"
    )
}

/// Renders a UU-IoTDB Tree (`/rest/v2/query`), Table (`/rest/table/v1/query`), or nonQuery JSON
/// response into a clean ASCII table or status line.
pub fn format_rest_response(val: &Value) -> String {
    // Table model response: { "column_names": [...], "dataset": [[...], ...] }
    if let (Some(cols), Some(rows)) = (
        val.get("column_names").and_then(|v| v.as_array()),
        val.get("dataset").and_then(|v| v.as_array()),
    ) {
        let headers: Vec<String> = cols.iter().map(json_cell_to_string).collect();
        let data: Vec<Vec<String>> = rows
            .iter()
            .filter_map(|r| r.as_array())
            .map(|row| row.iter().map(json_cell_to_string).collect())
            .collect();
        return render_ascii_table(&headers, &data);
    }

    // Tree model response: { "expressions": [...], "timestamps": [...], "values": [[...], ...] }
    if let (Some(exprs), Some(values)) = (
        val.get("expressions").and_then(|v| v.as_array()),
        val.get("values").and_then(|v| v.as_array()),
    ) {
        let timestamps = val
            .get("timestamps")
            .and_then(|v| v.as_array())
            .filter(|t| !t.is_empty());
        let mut headers = Vec::new();
        if timestamps.is_some() {
            headers.push("Time".to_string());
        }
        headers.extend(exprs.iter().map(json_cell_to_string));

        let row_count = timestamps
            .map(|t| t.len())
            .or_else(|| values.first().and_then(|c| c.as_array()).map(|a| a.len()))
            .unwrap_or(0);
        let mut data = Vec::with_capacity(row_count);
        for r in 0..row_count {
            let mut row = Vec::with_capacity(headers.len());
            if let Some(ts) = timestamps {
                row.push(ts.get(r).map(json_cell_to_string).unwrap_or_default());
            }
            for col in values {
                let cell = col
                    .as_array()
                    .and_then(|a| a.get(r))
                    .map(json_cell_to_string)
                    .unwrap_or_else(|| "null".to_string());
                row.push(cell);
            }
            data.push(row);
        }
        return render_ascii_table(&headers, &data);
    }

    // Standard status response: { "code": 200, "message": "..." }
    if let Some(code) = val.get("code").and_then(|c| c.as_i64()) {
        let msg = val.get("message").and_then(|m| m.as_str()).unwrap_or("OK");
        return format!("Msg: [{code}] {msg}");
    }

    serde_json::to_string_pretty(val).unwrap_or_else(|_| val.to_string())
}

/// Renders headers and string rows as an aligned ASCII grid with row count footer.
pub fn render_ascii_table(headers: &[String], rows: &[Vec<String>]) -> String {
    if headers.is_empty() {
        return "Empty set (0 rows)".to_string();
    }
    let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();
    for row in rows {
        for (idx, cell) in row.iter().enumerate() {
            if let Some(w) = widths.get_mut(idx) {
                *w = (*w).max(cell.chars().count());
            }
        }
    }

    let sep = {
        let mut s = String::from("+");
        for w in &widths {
            s.push_str(&"-".repeat(*w + 2));
            s.push('+');
        }
        s
    };

    let format_row = |cells: &[String]| -> String {
        let mut line = String::from("|");
        for (idx, w) in widths.iter().enumerate() {
            let text = cells.get(idx).map(|s| s.as_str()).unwrap_or("");
            let pad = w.saturating_sub(text.chars().count());
            line.push(' ');
            line.push_str(text);
            line.push_str(&" ".repeat(pad));
            line.push_str(" |");
        }
        line
    };

    let mut out = Vec::with_capacity(rows.len() + 5);
    out.push(sep.clone());
    out.push(format_row(headers));
    out.push(sep.clone());
    for r in rows {
        out.push(format_row(r));
    }
    out.push(sep);
    out.push(format!("Total line number = {}", rows.len()));
    out.join("\n")
}

fn json_cell_to_string(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    }
}

fn normalize_dialect(s: &str) -> Result<String> {
    match s.trim().to_ascii_lowercase().as_str() {
        "tree" => Ok("tree".to_string()),
        "table" => Ok("table".to_string()),
        other => Err(anyhow!(
            "unsupported dialect '{other}' (expected 'tree' or 'table')"
        )),
    }
}

fn http_get(host: &str, port: u16, path: &str, auth: Option<&str>) -> Result<(u16, String)> {
    http_request("GET", host, port, path, None, auth)
}

pub(crate) fn http_post_json(
    host: &str,
    port: u16,
    path: &str,
    body: &str,
    auth: Option<&str>,
) -> Result<(u16, String)> {
    http_request("POST", host, port, path, Some(body), auth)
}

fn http_request(
    method: &str,
    host: &str,
    port: u16,
    path: &str,
    body: Option<&str>,
    auth: Option<&str>,
) -> Result<(u16, String)> {
    let endpoint = iotdb_common::format_host_port(host, port);
    let mut stream =
        TcpStream::connect(&endpoint).with_context(|| format!("connect to {endpoint}"))?;
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    stream.set_write_timeout(Some(Duration::from_secs(15)))?;

    let payload = body.unwrap_or("");
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {endpoint}\r\nConnection: close\r\n");
    if let Some(a) = auth {
        req.push_str(&format!("Authorization: {a}\r\n"));
    }
    if body.is_some() {
        req.push_str("Content-Type: application/json\r\n");
        req.push_str(&format!("Content-Length: {}\r\n", payload.len()));
    }
    req.push_str("\r\n");
    stream.write_all(req.as_bytes())?;
    if !payload.is_empty() {
        stream.write_all(payload.as_bytes())?;
    }
    stream.flush()?;

    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line)?;
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| anyhow!("malformed HTTP status line: {status_line:?}"))?;

    let mut content_length: Option<usize> = None;
    loop {
        let mut h = String::new();
        let n = reader.read_line(&mut h)?;
        if n == 0 || h == "\r\n" || h == "\n" {
            break;
        }
        if let Some((k, v)) = h.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse().ok();
            }
        }
    }

    let mut resp_body = Vec::new();
    if let Some(len) = content_length {
        resp_body.resize(len, 0);
        reader.read_exact(&mut resp_body)?;
    } else {
        reader.read_to_end(&mut resp_body)?;
    }
    Ok((status_code, String::from_utf8_lossy(&resp_body).to_string()))
}

pub(crate) fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((triple >> 6) & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(triple & 0x3F) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_tree_and_table_responses_as_ascii_grid() {
        let tree = json!({
            "expressions": ["root.sg.d1.temp"],
            "timestamps": [1000, 2000],
            "values": [[25.5, 26.8]]
        });
        let rendered_tree = format_rest_response(&tree);
        assert!(rendered_tree.contains("root.sg.d1.temp"));
        assert!(rendered_tree.contains("1000"));
        assert!(rendered_tree.contains("Total line number = 2"));

        let table = json!({
            "column_names": ["device", "cnt"],
            "dataset": [["d1", 2]]
        });
        let rendered_table = format_rest_response(&table);
        assert!(rendered_table.contains("device"));
        assert!(rendered_table.contains("Total line number = 1"));
    }

    #[test]
    fn base64_encodes_root_credentials_accurately() {
        assert_eq!(base64_encode(b"root:root"), "cm9vdDpyb290");
    }
}
