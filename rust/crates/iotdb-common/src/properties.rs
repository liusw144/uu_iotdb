// Ported from: java.util.Properties parsing semantics for IoTDB configuration files.

use std::collections::BTreeMap;
use std::path::Path;

use crate::status::{IoTDBError, Result, TSStatusCode};

/// Parsed `.properties` key/value map.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Properties {
    entries: BTreeMap<String, String>,
}

impl Properties {
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let content = std::fs::read_to_string(path)?;
        Self::parse(&content)
    }

    /// Parses Java `.properties` text (`#`/`!` comments, `=`/`:`/whitespace delimiters, `\` continuation).
    pub fn parse(content: &str) -> Result<Self> {
        let mut entries = BTreeMap::new();
        let mut logical_lines: Vec<String> = Vec::new();
        let mut current = String::new();
        let mut continuing = false;

        for raw_line in content.lines() {
            let line = raw_line.trim_start();
            if !continuing && (line.is_empty() || line.starts_with('#') || line.starts_with('!')) {
                continue;
            }
            // Count trailing backslashes to detect line continuation.
            let trailing_bs = line.chars().rev().take_while(|&c| c == '\\').count();
            if trailing_bs % 2 == 1 {
                current.push_str(&line[..line.len() - 1]);
                continuing = true;
            } else {
                current.push_str(line);
                logical_lines.push(std::mem::take(&mut current));
                continuing = false;
            }
        }
        if !current.is_empty() {
            logical_lines.push(current);
        }

        for line in logical_lines {
            let (k, v) = split_key_value(&line);
            let key = unescape_prop(k.trim())?;
            if !key.is_empty() {
                let val = unescape_prop(v.trim())?;
                entries.insert(key, val);
            }
        }
        Ok(Self { entries })
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.entries.get(key).map(String::as_str)
    }

    pub fn get_bool(&self, key: &str) -> Result<Option<bool>> {
        match self.get(key) {
            None => Ok(None),
            Some(s) => match s.to_ascii_lowercase().as_str() {
                "true" => Ok(Some(true)),
                "false" => Ok(Some(false)),
                _ => Err(IoTDBError::status(
                    TSStatusCode::ConfigurationError,
                    format!("invalid bool for '{key}': {s}"),
                )),
            },
        }
    }

    pub fn get_i64(&self, key: &str) -> Result<Option<i64>> {
        match self.get(key) {
            None => Ok(None),
            Some(s) => s.parse::<i64>().map(Some).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::ConfigurationError,
                    format!("invalid i64 for '{key}': {s}"),
                )
            }),
        }
    }

    pub fn get_usize(&self, key: &str) -> Result<Option<usize>> {
        match self.get(key) {
            None => Ok(None),
            Some(s) => s.parse::<usize>().map(Some).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::ConfigurationError,
                    format!("invalid usize for '{key}': {s}"),
                )
            }),
        }
    }

    pub fn get_f64(&self, key: &str) -> Result<Option<f64>> {
        match self.get(key) {
            None => Ok(None),
            Some(s) => s.parse::<f64>().map(Some).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::ConfigurationError,
                    format!("invalid f64 for '{key}': {s}"),
                )
            }),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

fn split_key_value(line: &str) -> (&str, &str) {
    let mut escaped = false;
    for (idx, ch) in line.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' {
            escaped = true;
            continue;
        }
        if ch == '=' || ch == ':' {
            return (&line[..idx], &line[idx + 1..]);
        }
        if ch.is_ascii_whitespace() {
            let rest = line[idx..].trim_start();
            if let Some(after) = rest.strip_prefix('=').or_else(|| rest.strip_prefix(':')) {
                return (&line[..idx], after);
            }
            return (&line[..idx], rest);
        }
    }
    (line, "")
}

fn unescape_prop(s: &str) -> Result<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('t') => out.push('\t'),
            Some('f') => out.push('\u{000C}'),
            Some('\\') => out.push('\\'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                let code = u32::from_str_radix(&hex, 16).map_err(|_| {
                    IoTDBError::status(
                        TSStatusCode::ConfigurationError,
                        format!("invalid \\u escape: \\u{hex}"),
                    )
                })?;
                if let Some(ch) = char::from_u32(code) {
                    out.push(ch);
                }
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    Ok(out)
}
