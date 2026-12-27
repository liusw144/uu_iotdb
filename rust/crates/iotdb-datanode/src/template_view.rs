// Ported from Apache IoTDB 2.0.12:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/statement/metadata/template/
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/statement/metadata/view/
//! Schema Template SQL, Tree Logical View SQL, and Table View DDL + transparent query expansion.

use std::collections::HashSet;

use bytes::Bytes;
use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_schema::{MeasurementSpec, SchemaRegion};
use iotdb_thrift::client::TsExecuteStatementResp;
use iotdb_thrift::common::TsStatus;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::reader::TsValue;
use tsfile::utils::Binary;

use crate::auth::{Authorizer, SystemPrivilege, TablePrivilege, TreePrivilege};
use crate::catalog::{normalize_ident, Catalog};
use crate::session::ClientSession;
use crate::tsblock::{TsBlock, TsColumn};

// ===========================================================================
// 1. Tree Schema Template & Tree Logical View SQL Execution
// ===========================================================================

/// Intercepts Tree-model Schema/Device Template SQL and Tree Logical View SQL.
/// Returns `Ok(Some(resp))` if handled, or `Ok(None)` if the statement is unrelated.
pub fn try_execute_tree_template_or_view_sql(
    raw_sql: &str,
    user: &str,
    auth: &Authorizer,
    schema: &SchemaRegion,
) -> Result<Option<TsExecuteStatementResp>> {
    let trimmed = raw_sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Ok(None);
    }

    let words = split_sql_words_top(trimmed);
    if words.is_empty() {
        return Ok(None);
    }
    let w0 = words[0].to_ascii_uppercase();
    let w1 = words.get(1).map(|s| s.to_ascii_uppercase());
    let w2 = words.get(2).map(|s| s.to_ascii_uppercase());
    let w3 = words.get(3).map(|s| s.to_ascii_uppercase());
    let w4 = words.get(4).map(|s| s.to_ascii_uppercase());

    // -----------------------------------------------------------------------
    // A. Tree Schema / Device Template SQL
    // -----------------------------------------------------------------------

    // `CREATE [SCHEMA|DEVICE] TEMPLATE <name> [ALIGNED] (...)`
    if w0 == "CREATE"
        && ((matches!(w1.as_deref(), Some("SCHEMA" | "DEVICE"))
            && w2.as_deref() == Some("TEMPLATE"))
            || w1.as_deref() == Some("TEMPLATE"))
    {
        check_template_admin_priv(auth, user)?;
        let kw_end = if w1.as_deref() == Some("TEMPLATE") {
            find_keyword_end(trimmed, &["CREATE", "TEMPLATE"])
        } else {
            find_keyword_end(trimmed, &["CREATE", w1.as_deref().unwrap(), "TEMPLATE"])
        }
        .ok_or_else(|| syntax_err("invalid CREATE TEMPLATE syntax"))?;
        let rest = trimmed[kw_end..].trim();
        let lparen = rest
            .find('(')
            .ok_or_else(|| syntax_err("CREATE SCHEMA TEMPLATE missing measurement list '(...)'"))?;
        let rparen = rest
            .rfind(')')
            .ok_or_else(|| syntax_err("CREATE SCHEMA TEMPLATE missing closing ')'"))?;
        let header_tokens: Vec<&str> = rest[..lparen].split_whitespace().collect();
        if header_tokens.is_empty() {
            return Err(syntax_err("CREATE SCHEMA TEMPLATE missing template name"));
        }
        let tpl_name = unquote_ident(header_tokens[0]);
        let is_aligned = header_tokens
            .get(1)
            .is_some_and(|t| t.eq_ignore_ascii_case("ALIGNED"));
        let specs = parse_template_measurement_specs(&rest[lparen + 1..rparen])?;
        schema
            .templates()
            .create_template(tpl_name, is_aligned, specs)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `SHOW [SCHEMA|DEVICE] TEMPLATES`
    if w0 == "SHOW"
        && ((matches!(w1.as_deref(), Some("SCHEMA" | "DEVICE"))
            && matches!(w2.as_deref(), Some("TEMPLATES" | "TEMPLATE")))
            || w1.as_deref() == Some("TEMPLATES"))
    {
        let tpls = schema.templates().show_templates();
        let vals = tpls.into_iter().map(|t| Some(text_val(&t.name))).collect();
        return Ok(Some(build_dataset_resp(
            vec![("template name", TSDataType::Text, vals)],
            true,
        )?));
    }

    // `SHOW NODES IN [SCHEMA|DEVICE] TEMPLATE <name>`
    if w0 == "SHOW" && w1.as_deref() == Some("NODES") && w2.as_deref() == Some("IN") {
        let tpl_name = words
            .last()
            .map(|s| unquote_ident(s))
            .ok_or_else(|| syntax_err("SHOW NODES IN SCHEMA TEMPLATE missing template name"))?;
        let tpl = schema.templates().get_template(&tpl_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UndefinedTemplate,
                format!("template '{tpl_name}' does not exist"),
            )
        })?;
        let mut names = Vec::new();
        let mut dts = Vec::new();
        let mut encs = Vec::new();
        let mut comps = Vec::new();
        for spec in tpl.measurements.values() {
            names.push(Some(text_val(&spec.name)));
            dts.push(Some(text_val(spec.data_type.as_java_name())));
            encs.push(Some(text_val(
                &format!("{:?}", spec.encoding).to_uppercase(),
            )));
            comps.push(Some(text_val(
                &format!("{:?}", spec.compressor).to_uppercase(),
            )));
        }
        return Ok(Some(build_dataset_resp(
            vec![
                ("child nodes", TSDataType::Text, names),
                ("dataType", TSDataType::Text, dts),
                ("encoding", TSDataType::Text, encs),
                ("compression", TSDataType::Text, comps),
            ],
            true,
        )?));
    }

    // `SHOW PATHS SET [SCHEMA|DEVICE] TEMPLATE <name>`
    if w0 == "SHOW"
        && w1.as_deref() == Some("PATHS")
        && w2.as_deref() == Some("SET")
        && (w3.as_deref() == Some("TEMPLATE")
            || (matches!(w3.as_deref(), Some("SCHEMA" | "DEVICE"))
                && w4.as_deref() == Some("TEMPLATE")))
    {
        let tpl_name = words
            .last()
            .map(|s| unquote_ident(s))
            .ok_or_else(|| syntax_err("SHOW PATHS SET SCHEMA TEMPLATE missing template name"))?;
        let paths = schema.templates().show_paths_set_template(&tpl_name);
        let vals = paths.into_iter().map(|p| Some(text_val(&p))).collect();
        return Ok(Some(build_dataset_resp(
            vec![("child paths", TSDataType::Text, vals)],
            true,
        )?));
    }

    // `SHOW PATHS USING [SCHEMA|DEVICE] TEMPLATE <name>`
    if w0 == "SHOW"
        && w1.as_deref() == Some("PATHS")
        && w2.as_deref() == Some("USING")
        && (w3.as_deref() == Some("TEMPLATE")
            || (matches!(w3.as_deref(), Some("SCHEMA" | "DEVICE"))
                && w4.as_deref() == Some("TEMPLATE")))
    {
        let tpl_name = words
            .last()
            .map(|s| unquote_ident(s))
            .ok_or_else(|| syntax_err("SHOW PATHS USING SCHEMA TEMPLATE missing template name"))?;
        let paths = schema.templates().show_paths_using_template(&tpl_name);
        let vals = paths.into_iter().map(|p| Some(text_val(&p))).collect();
        return Ok(Some(build_dataset_resp(
            vec![("child paths", TSDataType::Text, vals)],
            true,
        )?));
    }

    // `SET [SCHEMA|DEVICE] TEMPLATE <name> TO <path>`
    if w0 == "SET"
        && ((matches!(w1.as_deref(), Some("SCHEMA" | "DEVICE"))
            && w2.as_deref() == Some("TEMPLATE"))
            || w1.as_deref() == Some("TEMPLATE"))
    {
        let tpl_idx = if w1.as_deref() == Some("TEMPLATE") {
            2
        } else {
            3
        };
        if words.len() < tpl_idx + 3 || !words[tpl_idx + 1].eq_ignore_ascii_case("TO") {
            return Err(syntax_err(
                "expected: SET SCHEMA TEMPLATE <name> TO <mount_path>",
            ));
        }
        let tpl_name = unquote_ident(&words[tpl_idx]);
        let mount_path = PartialPath::parse(&words[tpl_idx + 2])?;
        auth.check_tree_privilege(user, &mount_path, TreePrivilege::WriteSchema)?;
        schema.templates().set_template(&tpl_name, &mount_path)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `UNSET [SCHEMA|DEVICE] TEMPLATE <name> FROM <path>`
    if w0 == "UNSET"
        && ((matches!(w1.as_deref(), Some("SCHEMA" | "DEVICE"))
            && w2.as_deref() == Some("TEMPLATE"))
            || w1.as_deref() == Some("TEMPLATE"))
    {
        let tpl_idx = if w1.as_deref() == Some("TEMPLATE") {
            2
        } else {
            3
        };
        if words.len() < tpl_idx + 3 || !words[tpl_idx + 1].eq_ignore_ascii_case("FROM") {
            return Err(syntax_err(
                "expected: UNSET SCHEMA TEMPLATE <name> FROM <mount_path>",
            ));
        }
        let tpl_name = unquote_ident(&words[tpl_idx]);
        let mount_path = PartialPath::parse(&words[tpl_idx + 2])?;
        auth.check_tree_privilege(user, &mount_path, TreePrivilege::WriteSchema)?;
        schema.templates().unset_template(&tpl_name, &mount_path)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `DROP [SCHEMA|DEVICE] TEMPLATE <name>`
    if w0 == "DROP"
        && ((matches!(w1.as_deref(), Some("SCHEMA" | "DEVICE"))
            && w2.as_deref() == Some("TEMPLATE"))
            || w1.as_deref() == Some("TEMPLATE"))
    {
        check_template_admin_priv(auth, user)?;
        let tpl_name = words
            .last()
            .map(|s| unquote_ident(s))
            .ok_or_else(|| syntax_err("DROP SCHEMA TEMPLATE missing template name"))?;
        schema.templates().drop_template(&tpl_name)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `ALTER [SCHEMA|DEVICE] TEMPLATE <name> ADD|APPEND (<meas_defs>)`
    if w0 == "ALTER"
        && ((matches!(w1.as_deref(), Some("SCHEMA" | "DEVICE"))
            && w2.as_deref() == Some("TEMPLATE"))
            || w1.as_deref() == Some("TEMPLATE"))
    {
        check_template_admin_priv(auth, user)?;
        let tpl_idx = if w1.as_deref() == Some("TEMPLATE") {
            2
        } else {
            3
        };
        let tpl_name = words
            .get(tpl_idx)
            .map(|s| unquote_ident(s))
            .ok_or_else(|| syntax_err("ALTER SCHEMA TEMPLATE missing template name"))?;
        let lparen = trimmed
            .find('(')
            .ok_or_else(|| syntax_err("ALTER SCHEMA TEMPLATE missing '(...)' measurement list"))?;
        let rparen = trimmed
            .rfind(')')
            .ok_or_else(|| syntax_err("ALTER SCHEMA TEMPLATE missing ')'"))?;
        let specs = parse_template_measurement_specs(&trimmed[lparen + 1..rparen])?;
        schema
            .templates()
            .alter_template_append(&tpl_name, specs, schema)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `CREATE TIMESERIES OF|USING [SCHEMA|DEVICE] TEMPLATE ON <device_path>`
    if w0 == "CREATE"
        && w1.as_deref() == Some("TIMESERIES")
        && matches!(w2.as_deref(), Some("OF" | "USING"))
    {
        let on_pos = words
            .iter()
            .position(|w| w.eq_ignore_ascii_case("ON"))
            .ok_or_else(|| {
                syntax_err("expected: CREATE TIMESERIES USING SCHEMA TEMPLATE ON <device_path>")
            })?;
        let dev_str = words
            .get(on_pos + 1)
            .ok_or_else(|| syntax_err("missing device path after ON"))?;
        let dev_path = PartialPath::parse(dev_str)?;
        auth.check_tree_privilege(user, &dev_path, TreePrivilege::WriteSchema)?;
        schema.templates().activate_template(&dev_path, schema)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `DEACTIVATE [SCHEMA|DEVICE] TEMPLATE <name> FROM <pattern>`
    if w0 == "DEACTIVATE" {
        let from_pos = words
            .iter()
            .position(|w| w.eq_ignore_ascii_case("FROM"))
            .ok_or_else(|| {
                syntax_err("expected: DEACTIVATE SCHEMA TEMPLATE <name> FROM <pattern>")
            })?;
        if from_pos < 2 || from_pos + 1 >= words.len() {
            return Err(syntax_err(
                "expected: DEACTIVATE SCHEMA TEMPLATE <name> FROM <pattern>",
            ));
        }
        let tpl_name = unquote_ident(&words[from_pos - 1]);
        let pat = PartialPath::parse(&words[from_pos + 1])?;
        auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)?;
        schema
            .templates()
            .deactivate_template(&tpl_name, &pat, schema)?;
        return Ok(Some(ok_empty_resp()));
    }

    // -----------------------------------------------------------------------
    // B. Tree Logical View SQL (`CREATE/ALTER/DROP/DELETE/SHOW [LOGICAL] VIEW`)
    // -----------------------------------------------------------------------

    // `CREATE [LOGICAL] VIEW <view_spec> AS <source_spec>`
    if w0 == "CREATE"
        && (w1.as_deref() == Some("VIEW")
            || (w1.as_deref() == Some("LOGICAL") && w2.as_deref() == Some("VIEW")))
    {
        let kw_end = if w1.as_deref() == Some("VIEW") {
            find_keyword_end(trimmed, &["CREATE", "VIEW"])
        } else {
            find_keyword_end(trimmed, &["CREATE", "LOGICAL", "VIEW"])
        }
        .ok_or_else(|| syntax_err("invalid CREATE VIEW syntax"))?;
        let body = trimmed[kw_end..].trim();
        let (lhs, rhs) = split_top_level_kw(body, "AS").ok_or_else(|| {
            syntax_err("expected: CREATE [LOGICAL] VIEW <view_path> AS <source_path>")
        })?;
        let pairs = parse_tree_view_mappings(lhs.trim(), rhs.trim())?;
        for (view_p, src_p) in pairs {
            auth.check_tree_privilege(user, &view_p, TreePrivilege::WriteSchema)?;
            schema.create_logical_view(&view_p, &src_p)?;
        }
        return Ok(Some(ok_empty_resp()));
    }

    // `ALTER [LOGICAL] VIEW <view_path> AS <new_source_path>`
    if w0 == "ALTER"
        && (w1.as_deref() == Some("VIEW")
            || (w1.as_deref() == Some("LOGICAL") && w2.as_deref() == Some("VIEW")))
    {
        let kw_end = if w1.as_deref() == Some("VIEW") {
            find_keyword_end(trimmed, &["ALTER", "VIEW"])
        } else {
            find_keyword_end(trimmed, &["ALTER", "LOGICAL", "VIEW"])
        }
        .ok_or_else(|| syntax_err("invalid ALTER VIEW syntax"))?;
        let body = trimmed[kw_end..].trim();
        let (lhs, rhs) = split_top_level_kw(body, "AS").ok_or_else(|| {
            syntax_err("expected: ALTER [LOGICAL] VIEW <view_path> AS <new_source_path>")
        })?;
        let pairs = parse_tree_view_mappings(lhs.trim(), rhs.trim())?;
        for (view_p, src_p) in pairs {
            auth.check_tree_privilege(user, &view_p, TreePrivilege::WriteSchema)?;
            schema.alter_logical_view(&view_p, &src_p)?;
        }
        return Ok(Some(ok_empty_resp()));
    }

    // `DROP|DELETE [LOGICAL] VIEW <pattern>`
    if matches!(w0.as_str(), "DROP" | "DELETE")
        && (w1.as_deref() == Some("VIEW")
            || (w1.as_deref() == Some("LOGICAL") && w2.as_deref() == Some("VIEW")))
    {
        let pat_str = words
            .last()
            .ok_or_else(|| syntax_err("DROP VIEW missing path pattern"))?;
        let pat = PartialPath::parse(pat_str)?;
        auth.check_tree_privilege(user, &pat, TreePrivilege::WriteSchema)?;
        schema.drop_logical_view(&pat)?;
        return Ok(Some(ok_empty_resp()));
    }

    // `SHOW [LOGICAL] VIEW [<pattern>]`
    if w0 == "SHOW"
        && (matches!(w1.as_deref(), Some("VIEW" | "VIEWS"))
            || (w1.as_deref() == Some("LOGICAL")
                && matches!(w2.as_deref(), Some("VIEW" | "VIEWS"))))
    {
        let kw_count = if w1.as_deref() == Some("LOGICAL") {
            3
        } else {
            2
        };
        let pat_str = words.get(kw_count).map(|s| s.as_str()).unwrap_or("root.**");
        let pat = PartialPath::parse(pat_str)?;
        auth.check_tree_privilege(user, &pat, TreePrivilege::ReadSchema)?;
        let views = schema.show_logical_views(&pat)?;
        let mut ts_col = Vec::with_capacity(views.len());
        let mut db_col = Vec::with_capacity(views.len());
        let mut dt_col = Vec::with_capacity(views.len());
        let mut vt_col = Vec::with_capacity(views.len());
        let mut src_col = Vec::with_capacity(views.len());
        for v in views {
            let src_info = PartialPath::parse(&v.source_path)
                .ok()
                .and_then(|p| schema.show_timeseries(&p, false, None).ok())
                .and_then(|list| list.into_iter().next());
            let db_name = src_info
                .as_ref()
                .map(|i| i.database.clone())
                .unwrap_or_default();
            let dt_name = src_info
                .as_ref()
                .map(|i| i.data_type.as_java_name().to_string())
                .unwrap_or_else(|| "UNKNOWN".to_string());
            ts_col.push(Some(text_val(&v.view_path)));
            db_col.push(Some(text_val(&db_name)));
            dt_col.push(Some(text_val(&dt_name)));
            vt_col.push(Some(text_val("logical")));
            src_col.push(Some(text_val(&v.source_path)));
        }
        return Ok(Some(build_dataset_resp(
            vec![
                ("Timeseries", TSDataType::Text, ts_col),
                ("Database", TSDataType::Text, db_col),
                ("DataType", TSDataType::Text, dt_col),
                ("ViewType", TSDataType::Text, vt_col),
                ("Source", TSDataType::Text, src_col),
            ],
            true,
        )?));
    }

    Ok(None)
}

fn check_template_admin_priv(auth: &Authorizer, user: &str) -> Result<()> {
    if auth
        .check_system_privilege(user, SystemPrivilege::ExtendTemplate)
        .is_ok()
        || auth
            .check_system_privilege(user, SystemPrivilege::Maintain)
            .is_ok()
        || auth
            .check_system_privilege(user, SystemPrivilege::System)
            .is_ok()
    {
        return Ok(());
    }
    Err(IoTDBError::status(
        TSStatusCode::NoPermission,
        format!("User '{user}' lacks EXTEND_TEMPLATE / MAINTAIN privilege"),
    ))
}

fn parse_template_measurement_specs(inner: &str) -> Result<Vec<MeasurementSpec>> {
    let mut specs = Vec::new();
    for raw_item in split_top_level_commas(inner) {
        let item = raw_item.trim();
        if item.is_empty() {
            continue;
        }
        let tokens: Vec<&str> = item.split_whitespace().collect();
        if tokens.len() < 2 {
            return Err(syntax_err(format!(
                "invalid template measurement definition: '{item}'"
            )));
        }
        let name = unquote_ident(tokens[0]);
        let mut dt_opt: Option<TSDataType> = None;
        let mut enc_opt: Option<TSEncoding> = None;
        let mut comp_opt: Option<CompressionType> = None;

        // First token after name may be bare datatype (`s1 FLOAT ...`) or `datatype=FLOAT`.
        for tok in &tokens[1..] {
            let cleaned = tok.trim_end_matches(',');
            if let Some((k, v)) = cleaned.split_once('=') {
                match k.trim().to_ascii_uppercase().as_str() {
                    "DATATYPE" => dt_opt = Some(parse_ts_data_type(v.trim())?),
                    "ENCODING" => enc_opt = Some(parse_ts_encoding(v.trim())?),
                    "COMPRESSION" | "COMPRESSOR" => {
                        comp_opt = Some(parse_ts_compression(v.trim())?)
                    }
                    _ => {}
                }
            } else if dt_opt.is_none() {
                dt_opt = Some(parse_ts_data_type(cleaned)?);
            }
        }
        let dt = dt_opt.ok_or_else(|| {
            syntax_err(format!(
                "missing data type in template measurement '{name}'"
            ))
        })?;
        let enc = enc_opt.unwrap_or_else(|| default_encoding_for(dt));
        let comp = comp_opt.unwrap_or(CompressionType::Snappy);
        specs.push(MeasurementSpec::new(name, dt, enc, comp));
    }
    if specs.is_empty() {
        return Err(syntax_err("template must define at least one measurement"));
    }
    Ok(specs)
}

fn parse_tree_view_mappings(lhs: &str, rhs: &str) -> Result<Vec<(PartialPath, PartialPath)>> {
    // Support `CREATE VIEW root.v.d1.s1 AS SELECT s1 FROM root.sg.d1`
    let rhs_trim = rhs.trim();
    if rhs_trim.len() >= 7 && rhs_trim.as_bytes()[..7].eq_ignore_ascii_case(b"SELECT ") {
        let after_sel = rhs_trim[7..].trim();
        let (sel_part, from_part) = split_top_level_kw(after_sel, "FROM")
            .ok_or_else(|| syntax_err("CREATE VIEW AS SELECT missing FROM clause"))?;
        let sel_items: Vec<&str> = split_top_level_commas(sel_part)
            .into_iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .collect();
        let from_path = from_part.split_whitespace().next().unwrap_or("").trim();
        let lhs_paths = expand_view_path_spec(lhs)?;
        if lhs_paths.len() != sel_items.len() {
            return Err(syntax_err(
                "number of view target paths must match SELECT items",
            ));
        }
        let mut out = Vec::with_capacity(lhs_paths.len());
        for (vp, sel) in lhs_paths.into_iter().zip(sel_items) {
            let full_src = if sel.starts_with("root.") {
                sel.to_string()
            } else {
                format!("{from_path}.{sel}")
            };
            out.push((vp, PartialPath::parse(&full_src)?));
        }
        return Ok(out);
    }

    let lhs_paths = expand_view_path_spec(lhs)?;
    let rhs_paths = expand_view_path_spec(rhs_trim)?;
    if lhs_paths.len() != rhs_paths.len() {
        return Err(syntax_err(format!(
            "view target count ({}) does not match source count ({})",
            lhs_paths.len(),
            rhs_paths.len()
        )));
    }
    Ok(lhs_paths.into_iter().zip(rhs_paths).collect())
}

/// Expands `root.v.d1(s1, s2)` -> `[root.v.d1.s1, root.v.d1.s2]` or `root.v.d1.s1` -> `[root.v.d1.s1]`.
fn expand_view_path_spec(spec: &str) -> Result<Vec<PartialPath>> {
    let trimmed = spec.trim();
    if let Some(lparen) = trimmed.find('(') {
        let rparen = trimmed
            .rfind(')')
            .ok_or_else(|| syntax_err(format!("unterminated '(' in view path '{trimmed}'")))?;
        let prefix = trimmed[..lparen].trim();
        let prefix_path = PartialPath::parse(prefix)?;
        let mut out = Vec::new();
        for item in split_top_level_commas(&trimmed[lparen + 1..rparen]) {
            let name = item.trim();
            if !name.is_empty() {
                out.push(prefix_path.concat_node(name.to_string()));
            }
        }
        if out.is_empty() {
            return Err(syntax_err("empty measurement list in view definition"));
        }
        Ok(out)
    } else {
        Ok(vec![PartialPath::parse(trimmed)?])
    }
}

// ===========================================================================
// 2. Table View DDL & Transparent Query Expansion
// ===========================================================================

/// Handles Table-model View DDL (`CREATE [OR REPLACE] VIEW`, `DROP VIEW [IF EXISTS]`,
/// `SHOW VIEWS`, `SHOW CREATE VIEW`).
pub fn try_execute_table_view_ddl(
    kind: &str,
    raw_sql: &str,
    session: &ClientSession,
    statement_id: i64,
    catalog: &Catalog,
    auth: Option<&Authorizer>,
    is_table: bool,
) -> Result<Option<TsExecuteStatementResp>> {
    let trimmed = raw_sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    let user = &session.username;

    // `CREATE [OR REPLACE] VIEW [db.]<view_name> [(col1, ...)] [COMMENT '...'] AS <SELECT ...>`
    if matches!(kind, "CREATE_VIEW" | "CREATE_OR") {
        let up = trimmed.to_ascii_uppercase();
        if !up.starts_with("CREATE VIEW ") && !up.starts_with("CREATE OR REPLACE VIEW ") {
            return Ok(None);
        }
        let (or_replace, after_kw) = if up.starts_with("CREATE OR REPLACE VIEW ") {
            (true, trimmed["CREATE OR REPLACE VIEW ".len()..].trim())
        } else {
            (false, trimmed["CREATE VIEW ".len()..].trim())
        };

        let (head, query_part) = split_top_level_kw(after_kw, "AS").ok_or_else(|| {
            syntax_err("expected: CREATE [OR REPLACE] VIEW <name> AS <SELECT ...>")
        })?;
        let query_sql = query_part.trim();
        if query_sql.is_empty() {
            return Err(syntax_err("CREATE VIEW missing SELECT query after AS"));
        }
        // Validate inner query parses cleanly as a table-model query.
        let _ = iotdb_sql::parse_sql(query_sql)?;

        let (db_opt, view_name, columns, comment) = parse_table_view_header(head.trim())?;
        let db = resolve_table_db(db_opt.as_deref(), session)?;
        let norm_view = normalize_ident(&view_name);
        if let Some(a) = auth {
            a.check_table_privilege(user, &db, Some(&norm_view), TablePrivilege::Create)?;
        }
        catalog.create_view(
            &db,
            &view_name,
            query_sql.to_string(),
            columns,
            comment,
            or_replace,
        )?;
        return Ok(Some(ok_table_ddl_resp(is_table)));
    }

    // `DROP VIEW [IF EXISTS] [db.]<view_name>`
    if kind == "DROP_VIEW" {
        let mut rest = trimmed["DROP VIEW".len()..].trim();
        let mut if_exists = false;
        let up = rest.to_ascii_uppercase();
        if up.starts_with("IF EXISTS ") {
            if_exists = true;
            rest = rest["IF EXISTS ".len()..].trim();
        }
        let (db_opt, view_name) = parse_qualified_table_ident(rest)?;
        let db = resolve_table_db(db_opt.as_deref(), session)?;
        let norm_view = normalize_ident(&view_name);
        if let Some(a) = auth {
            a.check_table_privilege(user, &db, Some(&norm_view), TablePrivilege::Drop)?;
        }
        catalog.drop_view(&db, &view_name, if_exists)?;
        return Ok(Some(ok_table_ddl_resp(is_table)));
    }

    // `SHOW VIEWS [FROM <db>]` / `SHOW VIEW [FROM <db>]`
    if matches!(kind, "SHOW_VIEWS" | "SHOW_VIEW") {
        let words = split_sql_words_top(trimmed);
        let explicit_db = if words.len() >= 4
            && (words[2].eq_ignore_ascii_case("FROM") || words[2].eq_ignore_ascii_case("IN"))
        {
            Some(unquote_ident(&words[3]))
        } else {
            None
        };
        let db = resolve_table_db(explicit_db.as_deref(), session)?;
        let views = catalog.list_views(&db)?;
        let mut names = Vec::with_capacity(views.len());
        let mut sqls = Vec::with_capacity(views.len());
        for v in views {
            if let Some(a) = auth {
                if a.check_table_privilege(user, &db, Some(&v.name), TablePrivilege::Select)
                    .is_err()
                {
                    continue;
                }
            }
            names.push(Some(string_val(&v.name)));
            sqls.push(Some(string_val(&v.query_sql)));
        }
        return Ok(Some(build_table_query_resp(
            statement_id,
            is_table,
            vec![
                ("ViewName", TSDataType::String),
                ("QuerySql", TSDataType::String),
            ],
            vec![names, sqls],
        )?));
    }

    // `SHOW CREATE VIEW [db.]<view_name>`
    if kind == "SHOW_CREATE" {
        let up = trimmed.to_ascii_uppercase();
        if !up.starts_with("SHOW CREATE VIEW ") {
            return Ok(None);
        }
        let target = trimmed["SHOW CREATE VIEW ".len()..].trim();
        let (db_opt, view_name) = parse_qualified_table_ident(target)?;
        let db = resolve_table_db(db_opt.as_deref(), session)?;
        let view = catalog.get_view(&db, &view_name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("View '{db}.{}' does not exist", normalize_ident(&view_name)),
            )
        })?;
        if let Some(a) = auth {
            a.check_table_privilege(user, &db, Some(&view.name), TablePrivilege::Select)?;
        }
        let col_part = if view.columns.is_empty() {
            String::new()
        } else {
            format!(" ({})", view.columns.join(", "))
        };
        let escaped_name = format_backtick_ident(&view.name);
        let create_sql = format!("CREATE VIEW {escaped_name}{col_part} AS {}", view.query_sql);
        return Ok(Some(build_table_query_resp(
            statement_id,
            is_table,
            vec![
                ("View", TSDataType::Text),
                ("Create View", TSDataType::Text),
            ],
            vec![
                vec![Some(text_val(&view.name))],
                vec![Some(text_val(&create_sql))],
            ],
        )?));
    }

    Ok(None)
}

/// Transparently expands any Table View references inside a table-model SQL query into parenthesized
/// derived subqueries `(<view.query_sql>) [AS "<alias>"]` before DataFusion planning (supporting
/// backtick-quoted view names with special characters and nested views up to depth 8).
pub fn expand_table_views_in_sql(
    sql: &str,
    current_db: Option<&str>,
    catalog: &Catalog,
) -> Result<String> {
    let mut current = sql.to_string();
    let mut expanded_views: HashSet<(String, String)> = HashSet::new();

    for _depth in 0..8 {
        let Some((rep_start, rep_end, replacement, view_key)) =
            find_first_table_view_ref(&current, current_db, catalog)
        else {
            return Ok(current);
        };
        if !expanded_views.insert(view_key.clone()) {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!(
                    "cyclic view definition detected involving '{}.{}'",
                    view_key.0, view_key.1
                ),
            ));
        }
        let mut next = String::with_capacity(current.len() + replacement.len());
        next.push_str(&current[..rep_start]);
        next.push_str(&replacement);
        next.push_str(&current[rep_end..]);
        current = next;
    }

    Ok(current)
}

fn find_first_table_view_ref(
    sql: &str,
    current_db: Option<&str>,
    catalog: &Catalog,
) -> Option<(usize, usize, String, (String, String))> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut quote: Option<u8> = None;

    while i < n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            quote = Some(b);
            i += 1;
            continue;
        }
        if b == b'-' && i + 1 < n && bytes[i + 1] == b'-' {
            while i < n && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < n && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < n && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(n);
            continue;
        }

        let is_from_or_join = i + 4 <= n
            && (bytes[i..i + 4].eq_ignore_ascii_case(b"FROM")
                || bytes[i..i + 4].eq_ignore_ascii_case(b"JOIN"))
            && is_word_boundary(bytes, i, 4);

        if is_from_or_join {
            let start = skip_ws(bytes, i + 4);
            if let Some((first_raw, p1)) = read_ident_or_quoted(sql, start) {
                let (db_opt, view_raw, end_pos) = if p1 < n && bytes[p1] == b'.' {
                    if let Some((second_raw, p2)) = read_ident_or_quoted(sql, p1 + 1) {
                        (Some(first_raw), second_raw, p2)
                    } else {
                        i += 4;
                        continue;
                    }
                } else {
                    (None, first_raw, p1)
                };

                // Skip function calls like `FROM read_tsfile(...)`.
                let after_ws = skip_ws(bytes, end_pos);
                if after_ws < n && bytes[after_ws] == b'(' {
                    i += 4;
                    continue;
                }

                let resolved_db = db_opt
                    .map(normalize_ident)
                    .or_else(|| current_db.map(normalize_ident));
                if let Some(db) = resolved_db {
                    if let Some(view) = catalog.get_view(&db, view_raw) {
                        let has_explicit_alias = has_following_alias(sql, after_ws);
                        let escaped_alias = view.name.replace('"', "\"\"");
                        let replacement = if has_explicit_alias {
                            format!("({})", view.query_sql)
                        } else {
                            format!("({}) AS \"{}\"", view.query_sql, escaped_alias)
                        };
                        return Some((start, end_pos, replacement, (view.database, view.name)));
                    }
                }
            }
            i += 4;
            continue;
        }
        i += 1;
    }

    None
}

fn has_following_alias(sql: &str, pos: usize) -> bool {
    let bytes = sql.as_bytes();
    if pos >= bytes.len() {
        return false;
    }
    let Some((word, _)) = read_ident_or_quoted(sql, pos) else {
        return false;
    };
    if word.eq_ignore_ascii_case("AS") {
        return true;
    }
    !matches!(
        word.to_ascii_uppercase().as_str(),
        "WHERE"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "JOIN"
            | "LEFT"
            | "RIGHT"
            | "INNER"
            | "OUTER"
            | "FULL"
            | "CROSS"
            | "NATURAL"
            | "ASOF"
            | "ON"
            | "USING"
            | "UNION"
            | "INTERSECT"
            | "EXCEPT"
            | "FILL"
            | "WITHIN"
    )
}

type TableViewHeader = (Option<String>, String, Vec<String>, Option<String>);

fn parse_table_view_header(head: &str) -> Result<TableViewHeader> {
    let mut rest = head.trim();
    let mut comment = None;

    // Strip optional trailing `COMMENT '...'`
    if let Some((before, after)) = split_top_level_kw(rest, "COMMENT") {
        rest = before.trim();
        let c = after.trim().trim_matches('\'').replace("''", "'");
        comment = Some(c);
    }

    // Parse optional trailing `(col1, col2, ...)`
    let mut columns = Vec::new();
    if rest.ends_with(')') {
        if let Some(lparen) = find_last_top_level_lparen(rest) {
            let cols_str = &rest[lparen + 1..rest.len() - 1];
            for col in split_top_level_commas(cols_str) {
                let c = unquote_ident(col.trim());
                if !c.is_empty() {
                    columns.push(c);
                }
            }
            rest = rest[..lparen].trim();
        }
    }

    let (db_opt, name) = parse_qualified_table_ident(rest)?;
    Ok((db_opt, name, columns, comment))
}

fn parse_qualified_table_ident(raw: &str) -> Result<(Option<String>, String)> {
    let s = raw.trim();
    let bytes = s.as_bytes();
    let Some((first, p1)) = read_ident_or_quoted(s, 0) else {
        return Err(syntax_err(format!("invalid view identifier: '{raw}'")));
    };
    let p1 = skip_ws(bytes, p1);
    if p1 < bytes.len() && bytes[p1] == b'.' {
        let p2_start = skip_ws(bytes, p1 + 1);
        let Some((second, _)) = read_ident_or_quoted(s, p2_start) else {
            return Err(syntax_err(format!("invalid qualified view name: '{raw}'")));
        };
        Ok((Some(first.to_string()), second.to_string()))
    } else {
        Ok((None, first.to_string()))
    }
}

fn resolve_table_db(explicit: Option<&str>, session: &ClientSession) -> Result<String> {
    if let Some(db) = explicit {
        return Ok(normalize_ident(db));
    }
    session
        .database
        .as_deref()
        .map(normalize_ident)
        .ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SemanticError,
                "database is not specified; run USE <database> first or qualify the view name",
            )
        })
}

fn format_backtick_ident(name: &str) -> String {
    let needs_quote = name.chars().any(|c| !c.is_ascii_alphanumeric() && c != '_');
    if needs_quote {
        format!("`{}`", name.replace('`', "``"))
    } else {
        name.to_string()
    }
}

// ===========================================================================
// Helpers
// ===========================================================================

fn unquote_ident(s: &str) -> String {
    let t = s.trim();
    if (t.starts_with('`') && t.ends_with('`') && t.len() >= 2)
        || (t.starts_with('"') && t.ends_with('"') && t.len() >= 2)
        || (t.starts_with('\'') && t.ends_with('\'') && t.len() >= 2)
    {
        t[1..t.len() - 1].to_string()
    } else {
        t.to_string()
    }
}

fn split_sql_words_top(s: &str) -> Vec<String> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut out = Vec::new();
    let mut i = 0usize;
    let mut depth = 0usize;
    while i < n {
        while i < n && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if i >= n {
            break;
        }
        if bytes[i] == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if bytes[i] == b')' {
            depth = depth.saturating_sub(1);
            i += 1;
            continue;
        }
        if depth > 0 {
            i += 1;
            continue;
        }
        if matches!(bytes[i], b'`' | b'"' | b'\'') {
            let q = bytes[i];
            let start = i;
            i += 1;
            while i < n {
                if bytes[i] == q {
                    if i + 1 < n && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push(s[start..i].to_string());
        } else {
            let start = i;
            while i < n && !bytes[i].is_ascii_whitespace() && bytes[i] != b'(' && bytes[i] != b')' {
                i += 1;
            }
            out.push(s[start..i].to_string());
        }
    }
    out
}

fn find_keyword_end(s: &str, keywords: &[&str]) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut pos = 0usize;
    for &kw in keywords {
        pos = skip_ws(bytes, pos);
        let end = pos + kw.len();
        if end > bytes.len()
            || !bytes[pos..end].eq_ignore_ascii_case(kw.as_bytes())
            || !is_word_boundary(bytes, pos, kw.len())
        {
            return None;
        }
        pos = end;
    }
    Some(pos)
}

fn split_top_level_kw<'a>(s: &'a str, kw: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut i = 0usize;
    while i + kw.len() <= n {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ if depth == 0
                && bytes[i..i + kw.len()].eq_ignore_ascii_case(kw.as_bytes())
                && is_word_boundary(bytes, i, kw.len()) =>
            {
                return Some((&s[..i], &s[i + kw.len()..]));
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                out.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start <= s.len() {
        out.push(&s[start..]);
    }
    out
}

fn find_last_top_level_lparen(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut quote: Option<u8> = None;
    let mut last_lparen = None;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' | b'"' | b'`' => quote = Some(b),
            b'(' => {
                if depth == 0 {
                    last_lparen = Some(i);
                }
                depth += 1;
            }
            b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    last_lparen
}

fn read_ident_or_quoted(sql: &str, start: usize) -> Option<(&str, usize)> {
    let bytes = sql.as_bytes();
    let n = bytes.len();
    if start >= n {
        return None;
    }
    if bytes[start] == b'"' || bytes[start] == b'`' {
        let q = bytes[start];
        let mut i = start + 1;
        while i < n {
            if bytes[i] == q {
                if i + 1 < n && bytes[i + 1] == q {
                    i += 2;
                    continue;
                }
                return Some((&sql[start + 1..i], i + 1));
            }
            i += 1;
        }
        return None;
    }
    if bytes[start].is_ascii_alphabetic() || bytes[start] == b'_' {
        let mut end = start + 1;
        while end < n && is_ident_char(bytes[end]) {
            end += 1;
        }
        return Some((&sql[start..end], end));
    }
    None
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$'
}

fn is_word_boundary(bytes: &[u8], start: usize, len: usize) -> bool {
    let prev_ok = start == 0 || !is_ident_char(bytes[start - 1]);
    let next_ok = start + len >= bytes.len() || !is_ident_char(bytes[start + len]);
    prev_ok && next_ok
}

fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    i
}

fn parse_ts_data_type(s: &str) -> Result<TSDataType> {
    match s.to_ascii_uppercase().as_str() {
        "BOOLEAN" | "BOOL" => Ok(TSDataType::Boolean),
        "INT32" | "INT" => Ok(TSDataType::Int32),
        "INT64" | "LONG" | "BIGINT" => Ok(TSDataType::Int64),
        "FLOAT" => Ok(TSDataType::Float),
        "DOUBLE" => Ok(TSDataType::Double),
        "TEXT" => Ok(TSDataType::Text),
        "STRING" => Ok(TSDataType::String),
        "TIMESTAMP" => Ok(TSDataType::Timestamp),
        "DATE" => Ok(TSDataType::Date),
        "BLOB" => Ok(TSDataType::Blob),
        "OBJECT" => Ok(TSDataType::Object),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unsupported data type '{other}'"),
        )),
    }
}

fn parse_ts_encoding(s: &str) -> Result<TSEncoding> {
    match s.to_ascii_uppercase().as_str() {
        "PLAIN" => Ok(TSEncoding::Plain),
        "DICTIONARY" => Ok(TSEncoding::Dictionary),
        "RLE" => Ok(TSEncoding::Rle),
        "DIFF" => Ok(TSEncoding::Diff),
        "TS_2DIFF" => Ok(TSEncoding::Ts2Diff),
        "BITMAP" => Ok(TSEncoding::Bitmap),
        "GORILLA_V1" => Ok(TSEncoding::GorillaV1),
        "REGULAR" => Ok(TSEncoding::Regular),
        "GORILLA" => Ok(TSEncoding::Gorilla),
        "ZIGZAG" => Ok(TSEncoding::Zigzag),
        "CHIMP" => Ok(TSEncoding::Chimp),
        "SPRINTZ" => Ok(TSEncoding::Sprintz),
        "RLBE" => Ok(TSEncoding::Rlbe),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unsupported encoding '{other}'"),
        )),
    }
}

fn parse_ts_compression(s: &str) -> Result<CompressionType> {
    match s.to_ascii_uppercase().as_str() {
        "UNCOMPRESSED" => Ok(CompressionType::Uncompressed),
        "SNAPPY" => Ok(CompressionType::Snappy),
        "GZIP" => Ok(CompressionType::Gzip),
        "LZ4" => Ok(CompressionType::Lz4),
        "ZSTD" => Ok(CompressionType::Zstd),
        "LZMA2" => Ok(CompressionType::Lzma2),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unsupported compression '{other}'"),
        )),
    }
}

fn default_encoding_for(dt: TSDataType) -> TSEncoding {
    match dt {
        TSDataType::Boolean => TSEncoding::Rle,
        TSDataType::Int32 | TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Date => {
            TSEncoding::Ts2Diff
        }
        TSDataType::Float | TSDataType::Double => TSEncoding::Gorilla,
        _ => TSEncoding::Plain,
    }
}

fn syntax_err(msg: impl Into<String>) -> IoTDBError {
    IoTDBError::status(TSStatusCode::SqlParseError, msg)
}

fn text_val(s: &str) -> TsValue {
    TsValue::Text(Binary::from_str_utf8(s))
}

fn string_val(s: &str) -> TsValue {
    TsValue::String(Binary::from_str_utf8(s))
}

fn ok_empty_resp() -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        ..Default::default()
    }
}

fn ok_table_ddl_resp(is_table: bool) -> TsExecuteStatementResp {
    TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        table_model: Some(is_table),
        ..Default::default()
    }
}

fn build_dataset_resp(
    columns: Vec<(&str, TSDataType, Vec<Option<TsValue>>)>,
    ignore_timestamp: bool,
) -> Result<TsExecuteStatementResp> {
    let row_count = columns.first().map(|(_, _, v)| v.len()).unwrap_or(0);
    let col_names = columns
        .iter()
        .map(|(n, _, _)| (*n).to_string().into())
        .collect();
    let data_types = columns
        .iter()
        .map(|(_, dt, _)| dt.as_java_name().to_string().into())
        .collect();
    let idx_map: Vec<i32> = (0..columns.len() as i32).collect();
    let query_result = if row_count == 0 {
        Vec::new()
    } else {
        let ts_cols: Vec<TsColumn> = columns
            .into_iter()
            .map(|(_, dt, vals)| TsColumn::new(dt, vals))
            .collect();
        let blk = TsBlock::new(vec![0i64; row_count], ts_cols)?;
        vec![Bytes::from(blk.serialize_to_bytes()?)]
    };
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        columns: Some(col_names),
        data_type_list: Some(data_types),
        ignore_time_stamp: Some(ignore_timestamp),
        query_result: Some(query_result),
        more_data: Some(false),
        column_index2_ts_block_column_index_list: Some(idx_map),
        ..Default::default()
    })
}

fn build_table_query_resp(
    query_id: i64,
    is_table: bool,
    headers: Vec<(&str, TSDataType)>,
    columns_data: Vec<Vec<Option<TsValue>>>,
) -> Result<TsExecuteStatementResp> {
    let row_count = columns_data.first().map(|c| c.len()).unwrap_or(0);
    let query_result = if row_count == 0 {
        Vec::new()
    } else {
        let ts_cols: Vec<TsColumn> = headers
            .iter()
            .zip(columns_data)
            .map(|((_, dt), vals)| TsColumn::new(*dt, vals))
            .collect();
        let block = TsBlock::new(vec![0i64; row_count], ts_cols)?;
        vec![Bytes::from(block.serialize_to_bytes()?)]
    };
    let col_names = headers
        .iter()
        .map(|(n, _)| (*n).to_string().into())
        .collect();
    let data_types = headers
        .iter()
        .map(|(_, dt)| dt.as_java_name().to_string().into())
        .collect();
    let idx_map: Vec<i32> = (0..headers.len() as i32).collect();
    Ok(TsExecuteStatementResp {
        status: TsStatus {
            code: TSStatusCode::SuccessStatus.code(),
            ..Default::default()
        },
        query_id: Some(query_id),
        columns: Some(col_names),
        data_type_list: Some(data_types),
        ignore_time_stamp: Some(true),
        query_result: Some(query_result),
        more_data: Some(false),
        table_model: Some(is_table),
        column_index2_ts_block_column_index_list: Some(idx_map),
        ..Default::default()
    })
}
