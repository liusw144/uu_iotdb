// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/Path.java#Path
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/parser/PathNodesGenerator.java#PathNodesGenerator
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/parser/PathVisitor.java#PathVisitor

use std::cmp::Ordering;
use std::fmt;
use std::io::Write;

use serde::{Deserialize, Serialize};

use crate::constant::TsFileConstant;
use crate::device_id::{compare_java_str, java_string_hash_code, StringArrayDeviceID};
use crate::error::{Result, TsFileError};
use crate::utils::io::{read_opt_string_slice, read_u8_slice, write_opt_string, write_u8};

/// Checks if a string matches TsFile's unquoted `IDENTIFIER_PATTERN`: `[a-zA-Z0-9_\u2E80-\u9FFF]+`.
fn is_plain_identifier(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || ('\u{2E80}'..='\u{9FFF}').contains(&c))
}

/// Checks if a string represents a numeric literal per `PathVisitor.isRealNumber`
/// (`NumberUtils.isCreatable`, e.g. `"123"`, `"0011"`, `"-1.0"`, `"1e5"`, `"123L"`, `"0x1F"`),
/// which must keep backticks when wrapped, while identifiers like `"inf"` or `"nan"` are NOT numbers.
fn is_real_number(raw: &str) -> bool {
    if raw.is_empty() {
        return false;
    }
    let s = if let Some(rest) = raw.strip_prefix(['+', '-']) {
        if rest.starts_with(['+', '-']) || rest.is_empty() {
            return false;
        }
        rest
    } else {
        raw
    };
    let first = s.as_bytes()[0];
    if !first.is_ascii_digit() && first != b'.' {
        return false;
    }
    if s.chars().all(|c| c.is_ascii_digit()) {
        return true;
    }
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        let hex = hex.strip_suffix(['l', 'L']).unwrap_or(hex);
        return !hex.is_empty() && hex.chars().all(|c| c.is_ascii_hexdigit());
    }
    if let Some(int_part) = s.strip_suffix(['l', 'L']) {
        return !int_part.is_empty() && int_part.chars().all(|c| c.is_ascii_digit());
    }
    let float_candidate = s.strip_suffix(['f', 'F', 'd', 'D']).unwrap_or(s);
    if float_candidate == "." {
        return false;
    }
    float_candidate.parse::<f64>().is_ok()
}

/// Checks if a character is a legal `NAME_CHAR` in TsFile's `PathLexer.g4`.
fn is_lexer_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric()
        || matches!(c, '_' | ':' | '@' | '#' | '$' | '{' | '}')
        || ('\u{2E80}'..='\u{9FFF}').contains(&c)
}

/// Checks if an unquoted segment is a legal `nodeName` in `PathLexer.g4` / `PathParser.g4`.
fn is_valid_unquoted_node(seg: &str, is_first: bool) -> bool {
    if seg.is_empty() || seg.contains("::") {
        return false;
    }
    if seg == "*" || seg == "**" {
        return true;
    }
    if is_first && seg.eq_ignore_ascii_case("root") {
        return true;
    }
    // Keywords ROOT / TIME / TIMESTAMP are distinct lexer tokens and not allowed as unquoted nodeName
    if seg.eq_ignore_ascii_case("root")
        || seg.eq_ignore_ascii_case("time")
        || seg.eq_ignore_ascii_case("timestamp")
    {
        return false;
    }
    // Strip optional leading/trailing `*` or `**` wildcard around nodeNameSlice
    let has_wildcard = seg.starts_with('*') || seg.ends_with('*');
    let core = seg.trim_matches('*');
    if core.is_empty() || core.contains('*') {
        return false;
    }
    // Pure digits lex as INTEGER_LITERAL, which is only valid inside wildcard nodeNameSlice (e.g. `*123`)
    if core.chars().all(|c| c.is_ascii_digit()) {
        return has_wildcard;
    }
    core.chars().all(is_lexer_name_char)
}

fn normalize_node(raw_token: &str, is_first: bool) -> Result<String> {
    if raw_token.len() >= 2 && raw_token.starts_with('`') && raw_token.ends_with('`') {
        let unwrapped = &raw_token[1..raw_token.len() - 1];
        if is_real_number(unwrapped) || !is_plain_identifier(unwrapped) {
            return Ok(raw_token.to_string());
        }
        return Ok(unwrapped.to_string());
    }
    if !is_valid_unquoted_node(raw_token, is_first) {
        return Err(TsFileError::InvalidArgument(format!(
            "{raw_token} is not a legal unquoted path node"
        )));
    }
    Ok(raw_token.to_string())
}

/// Splits a TsFile path string into node names respecting backtick-quoted segments (`` `d.1` `` and `` `` `` escapes),
/// matching `PathNodesGenerator.splitPathToNodes(String)`.
pub fn split_path_to_nodes(path: &str) -> Result<Vec<String>> {
    if path.is_empty() {
        return Ok(vec![String::new()]);
    }
    let mut nodes = Vec::new();
    let mut cur = String::new();
    let mut chars = path.chars().peekable();
    let mut in_backtick = false;

    while let Some(ch) = chars.next() {
        if in_backtick {
            cur.push(ch);
            if ch == '`' {
                if chars.peek() == Some(&'`') {
                    // Escaped double backtick `` inside backtick-quoted identifier
                    cur.push(chars.next().unwrap());
                } else {
                    in_backtick = false;
                }
            }
        } else if ch == '`' {
            in_backtick = true;
            cur.push(ch);
        } else if ch == '.' {
            if cur.is_empty() {
                return Err(TsFileError::InvalidArgument(format!(
                    "illegal empty segment in path: {path}"
                )));
            }
            nodes.push(normalize_node(&cur, nodes.is_empty())?);
            cur.clear();
        } else {
            cur.push(ch);
        }
    }

    if in_backtick {
        return Err(TsFileError::InvalidArgument(format!(
            "unclosed backtick in path: {path}"
        )));
    }
    if cur.is_empty() {
        return Err(TsFileError::InvalidArgument(format!(
            "trailing dot in path: {path}"
        )));
    }
    nodes.push(normalize_node(&cur, nodes.is_empty())?);
    Ok(nodes)
}

/// TsFile series path (`org.apache.tsfile.read.common.Path`).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Path {
    measurement: Option<String>,
    device: Option<StringArrayDeviceID>,
    full_path: String,
}

impl Path {
    /// Equivalent to `new Path(String pathSc)` (`needSplit = false`).
    pub fn from_device_str(path_sc: &str) -> Result<Self> {
        Self::new(path_sc, false)
    }

    /// Equivalent to `new Path(String pathSc, boolean needSplit)`.
    pub fn new(path_sc: &str, need_split: bool) -> Result<Self> {
        if !need_split {
            let device = StringArrayDeviceID::from_path_str(path_sc)?;
            return Ok(Self {
                measurement: None,
                device: Some(device),
                full_path: path_sc.to_string(),
            });
        }
        if path_sc.is_empty() {
            return Ok(Self {
                measurement: Some(String::new()),
                device: Some(StringArrayDeviceID::from_path_str("")?),
                full_path: String::new(),
            });
        }
        let nodes = split_path_to_nodes(path_sc)?;
        if nodes.len() > 1 {
            let dev_str = nodes[..nodes.len() - 1].join(TsFileConstant::PATH_SEPARATOR);
            let device = StringArrayDeviceID::from_path_str(&dev_str)?;
            let measurement = nodes[nodes.len() - 1].clone();
            let full_path = format!("{device}.{}", measurement);
            Ok(Self {
                measurement: Some(measurement),
                device: Some(device),
                full_path,
            })
        } else {
            let device = StringArrayDeviceID::from_path_str("")?;
            let measurement = nodes[0].clone();
            let full_path = format!("{device}.{measurement}");
            Ok(Self {
                measurement: Some(measurement),
                device: Some(device),
                full_path,
            })
        }
    }

    /// Equivalent to `new Path(IDeviceID device, String measurement, boolean needCheck)`.
    pub fn from_device_and_measurement(
        device: StringArrayDeviceID,
        measurement: impl Into<String>,
    ) -> Self {
        let m = measurement.into();
        let full_path = format!("{device}.{m}");
        Self {
            measurement: Some(m),
            device: Some(device),
            full_path,
        }
    }

    #[inline]
    pub fn full_path(&self) -> &str {
        &self.full_path
    }

    #[inline]
    pub fn device(&self) -> Option<&StringArrayDeviceID> {
        self.device.as_ref()
    }

    #[inline]
    pub fn measurement(&self) -> Option<&str> {
        self.measurement.as_deref()
    }

    pub fn java_hash_code(&self) -> i32 {
        java_string_hash_code(&self.full_path)
    }

    /// Matches `Path.serialize(OutputStream)` (writes path type byte `3` followed by `serializeWithoutType`).
    pub fn serialize(&self, out: &mut impl Write) -> Result<usize> {
        let mut len = write_u8(3, out)?;
        len += self.serialize_without_type(out)?;
        Ok(len)
    }

    pub fn serialize_without_type(&self, out: &mut impl Write) -> Result<usize> {
        let mut len = 0usize;
        match &self.measurement {
            None => len += write_u8(0, out)?,
            Some(m) => {
                len += write_u8(1, out)?;
                len += write_opt_string(Some(m.as_str()), out)?;
            }
        }
        match &self.device {
            None => len += write_u8(0, out)?,
            Some(dev) => {
                len += write_u8(1, out)?;
                len += dev.serialize(out)?;
            }
        }
        len += write_u8(1, out)?;
        len += write_opt_string(Some(&self.full_path), out)?;
        Ok(len)
    }

    /// Matches `Path.deserialize(ByteBuffer)` (reads `serializeWithoutType` after caller consumed the type byte).
    pub fn deserialize_without_type_slice(buf: &mut &[u8]) -> Result<Self> {
        let m_flag = read_u8_slice(buf)?;
        let measurement = if m_flag == 0 {
            None
        } else {
            read_opt_string_slice(buf)?
        };
        let d_flag = read_u8_slice(buf)?;
        let device = if d_flag == 0 {
            None
        } else {
            Some(StringArrayDeviceID::deserialize_slice(buf)?)
        };
        let f_flag = read_u8_slice(buf)?;
        let full_path = if f_flag == 0 {
            String::new()
        } else {
            read_opt_string_slice(buf)?.unwrap_or_default()
        };
        Ok(Self {
            measurement,
            device,
            full_path,
        })
    }
}

impl Ord for Path {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_java_str(&self.full_path, &other.full_path)
    }
}

impl PartialOrd for Path {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Path {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.full_path)
    }
}
