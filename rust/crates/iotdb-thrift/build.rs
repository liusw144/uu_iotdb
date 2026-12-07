use std::fs;
use std::path::{Path, PathBuf};

fn main() {
    let manifest_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap());
    let repo_root = manifest_dir
        .parent()
        .and_then(|p| p.parent())
        .and_then(|p| p.parent())
        .expect("resolve repo root")
        .to_path_buf();

    let proto_root = repo_root.join("iotdb-protocol");
    let raw_idls = [
        (
            "common.thrift",
            proto_root.join("thrift-commons/src/main/thrift/common.thrift"),
        ),
        (
            "client.thrift",
            proto_root.join("thrift-datanode/src/main/thrift/client.thrift"),
        ),
        (
            "datanode.thrift",
            proto_root.join("thrift-datanode/src/main/thrift/datanode.thrift"),
        ),
        (
            "confignode.thrift",
            proto_root.join("thrift-confignode/src/main/thrift/confignode.thrift"),
        ),
        (
            "iotconsensus.thrift",
            proto_root.join("thrift-consensus/src/main/thrift/iotconsensus.thrift"),
        ),
        (
            "iotconsensusv2.thrift",
            proto_root.join("thrift-consensus/src/main/thrift/iotconsensusv2.thrift"),
        ),
        (
            "ainode.thrift",
            proto_root.join("thrift-ainode/src/main/thrift/ainode.thrift"),
        ),
    ];

    let out_dir = PathBuf::from(std::env::var("OUT_DIR").unwrap());
    let staged_dir = out_dir.join("idls");
    fs::create_dir_all(&staged_dir).unwrap();

    let mut staged_idls = Vec::with_capacity(raw_idls.len());
    for (name, src) in &raw_idls {
        assert!(src.exists(), "Thrift IDL not found: {}", src.display());
        println!("cargo:rerun-if-changed={}", src.display());
        let text = fs::read_to_string(src).unwrap();
        let normalized = normalize_thrift_service_params(&text);
        let dst = staged_dir.join(name);
        fs::write(&dst, normalized).unwrap();
        staged_idls.push(dst);
    }

    let out_file = out_dir.join("iotdb_thrift_gen.rs");
    pilota_build::Builder::thrift()
        .include_dirs(vec![staged_dir])
        .ignore_unused(false)
        .compile(staged_idls, pilota_build::Output::File(out_file));
}

/// Inserts explicit negative field IDs (`-1:`, `-2:`, ...) for service method parameters that omit
/// field IDs (matching Apache Thrift's implicit negative auto-numbering) so `pilota-thrift-parser`
/// can parse all 7 upstream IoTDB 2.0.12 IDLs without modifying `iotdb-protocol/`.
fn normalize_thrift_service_params(src: &str) -> String {
    let mut out = String::with_capacity(src.len() + 1024);
    let mut in_service = false;
    let mut brace_depth: i32 = 0;

    for line in src.lines() {
        let trimmed = line.trim();
        let code_part = strip_line_comment(trimmed);

        if !in_service && code_part.starts_with("service ") {
            in_service = true;
            brace_depth = 0;
        }

        if in_service {
            let open_cnt = code_part.chars().filter(|&c| c == '{').count() as i32;
            let close_cnt = code_part.chars().filter(|&c| c == '}').count() as i32;

            if brace_depth == 1
                && !trimmed.starts_with("//")
                && !trimmed.starts_with("/*")
                && !trimmed.starts_with('*')
                && !code_part.is_empty()
                && code_part.contains('(')
                && code_part.contains(')')
            {
                out.push_str(&fix_method_line(line));
                out.push('\n');
            } else {
                out.push_str(line);
                out.push('\n');
            }

            brace_depth += open_cnt - close_cnt;
            if brace_depth <= 0 && close_cnt > 0 {
                in_service = false;
                brace_depth = 0;
            }
        } else {
            out.push_str(line);
            out.push('\n');
        }
    }
    let _ = Path::new("");
    out
}

fn strip_line_comment(s: &str) -> &str {
    match s.find("//") {
        Some(idx) => s[..idx].trim(),
        None => s,
    }
}

fn fix_method_line(line: &str) -> String {
    let Some(lparen) = line.find('(') else {
        return line.to_string();
    };
    let Some(rparen) = line[lparen..].find(')').map(|i| lparen + i) else {
        return line.to_string();
    };
    let params_str = line[lparen + 1..rparen].trim();
    if params_str.is_empty() {
        return line.to_string();
    }

    // Split top-level comma-separated parameters (respecting `<...>` generics).
    let mut params = Vec::new();
    let mut angle_depth = 0i32;
    let mut start = 0usize;
    for (i, ch) in params_str.char_indices() {
        match ch {
            '<' => angle_depth += 1,
            '>' => angle_depth -= 1,
            ',' if angle_depth == 0 => {
                params.push(params_str[start..i].trim());
                start = i + 1;
            }
            _ => {}
        }
    }
    params.push(params_str[start..].trim());

    let mut next_auto_id: i32 = 1;
    let mut fixed_params = Vec::with_capacity(params.len());
    for p in params {
        if p.is_empty() {
            continue;
        }
        if has_explicit_field_id(p) {
            fixed_params.push(p.to_string());
        } else {
            fixed_params.push(format!("{next_auto_id}:{p}"));
            next_auto_id += 1;
        }
    }

    format!(
        "{}({}){}",
        &line[..lparen],
        fixed_params.join(", "),
        &line[rparen + 1..]
    )
}

fn has_explicit_field_id(param: &str) -> bool {
    let bytes = param.as_bytes();
    let mut i = 0;
    if i < bytes.len() && bytes[i] == b'-' {
        i += 1;
    }
    let start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == start {
        return false;
    }
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i < bytes.len() && bytes[i] == b':'
}
