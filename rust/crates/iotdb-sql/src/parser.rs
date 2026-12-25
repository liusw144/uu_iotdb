// Ported from:
// - iotdb-core/relational-grammar/src/main/antlr4/org/apache/iotdb/db/relational/grammar/sql/RelationalSql.g4
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/parser/SqlParser.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/relational/sql/parser/AstBuilder.java

use std::collections::BTreeMap;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use sqlparser::ast::Statement as SpStatement;
use sqlparser::dialect::Dialect;
use sqlparser::parser::Parser as SpParser;
use tsfile::enums::TSDataType;

use crate::ast::{
    AINodeStatement, AlterTableAction, AstColumnCategory, AstTablePrivilegeKind,
    AstTablePrivilegeScope, AuthHolderType, ColumnDefinition, PreparedLiteral, QualifiedName,
    Statement, TableAuthStatement,
};

/// Custom `sqlparser-rs` dialect for Apache IoTDB 2.0.12 table-model SQL.
#[derive(Debug, Default)]
pub struct IoTDBDialect;

impl Dialect for IoTDBDialect {
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        ch == '"' || ch == '`'
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic() || ch == '_'
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphanumeric() || ch == '_' || ch == '$'
    }

    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }

    fn supports_group_by_expr(&self) -> bool {
        true
    }

    fn supports_window_clause_named_window_reference(&self) -> bool {
        true
    }

    fn supports_from_first_select(&self) -> bool {
        false
    }

    fn supports_named_fn_args_with_expr_name(&self) -> bool {
        true
    }

    fn supports_named_fn_args_with_rarrow_operator(&self) -> bool {
        true
    }
}

/// Parse a single IoTDB 2.0.12 table-model SQL statement.
pub fn parse_sql(sql: &str) -> Result<Statement> {
    let trimmed = sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    if trimmed.is_empty() {
        return Err(syntax_err("empty SQL statement"));
    }

    let tokens = tokenize(trimmed)?;
    if tokens.is_empty() {
        return Err(syntax_err("empty SQL statement"));
    }

    // Dispatch on leading keywords for IoTDB-specific statements.
    let first = tokens[0].upper_word();
    let second = tokens.get(1).and_then(|t| t.upper_word());

    match (first.as_deref(), second.as_deref()) {
        (Some("USE"), _) => parse_use(&tokens),
        (Some("CREATE"), Some("DATABASE")) => parse_create_db(&tokens),
        (Some("ALTER"), Some("DATABASE")) => parse_alter_db(&tokens),
        (Some("DROP"), Some("DATABASE")) => parse_drop_db(&tokens),
        (Some("SHOW"), Some("DATABASES")) => parse_show_db(&tokens),
        (Some("COUNT"), Some("DATABASES")) => parse_count_db(&tokens),
        (Some("CREATE"), Some("TABLE")) => parse_create_table(&tokens, trimmed),
        (Some("ALTER"), Some("TABLE")) => parse_alter_table(&tokens),
        (Some("DROP"), Some("TABLE")) => parse_drop_table(&tokens),
        (Some("SHOW"), Some("TABLES")) => parse_show_tables(&tokens),
        (Some("DESC" | "DESCRIBE"), _) => parse_describe_table(&tokens),
        (Some("SHOW"), Some("CREATE")) => parse_show_create(&tokens, trimmed),
        (Some("SHOW"), Some("DEVICES")) => parse_show_devices(&tokens),
        (Some("COUNT"), Some("DEVICES")) => parse_count_devices(&tokens),
        (Some("SHOW"), Some("VERSION")) => expect_only(&tokens, 2, Statement::ShowVersion),
        (Some("SHOW"), Some("CURRENT_SQL_DIALECT")) => {
            expect_only(&tokens, 2, Statement::ShowCurrentSqlDialect)
        }
        (Some("SHOW"), Some("CURRENT_DATABASE")) => {
            expect_only(&tokens, 2, Statement::ShowCurrentDatabase)
        }
        (Some("SHOW"), Some("CURRENT_USER")) => expect_only(&tokens, 2, Statement::ShowCurrentUser),
        (Some("SHOW"), Some("CURRENT_TIMESTAMP")) => {
            expect_only(&tokens, 2, Statement::ShowCurrentTimestamp)
        }
        (Some("SHOW"), Some("QUERIES")) => Ok(Statement::ShowQueries),
        (Some("SHOW"), Some("VARIABLES")) => Ok(Statement::ShowVariables),
        (Some("SHOW"), Some("CLUSTER")) => Ok(Statement::ShowCluster),
        (Some("FLUSH"), _) => parse_flush(&tokens),
        (Some("EXPLAIN"), _) => parse_explain(&tokens, trimmed),
        (Some("COMMENT"), Some("ON")) => Ok(Statement::IoTDBAdmin {
            kind: "COMMENT".into(),
            raw: trimmed.to_string(),
        }),
        (Some("PREPARE"), _) => parse_prepare(&tokens, trimmed),
        (Some("EXECUTE"), _) => parse_execute_prepared(&tokens),
        (Some("DEALLOCATE"), _) => parse_deallocate_prepare(&tokens),
        _ => {
            if let Some(ai_stmt) = try_parse_ainode_tokens(&tokens)? {
                return Ok(Statement::AINode(ai_stmt));
            }
            if let Some(auth_stmt) = try_parse_table_auth(&tokens) {
                return Ok(Statement::Auth(auth_stmt));
            }
            parse_with_sqlparser_or_iotdb_admin(&tokens, trimmed)
        }
    }
}

fn parse_prepare(tokens: &[Token], trimmed: &str) -> Result<Statement> {
    if tokens.len() < 4 || !tokens[2].is_kw("FROM") {
        return Err(syntax_err("expected: PREPARE <statement_name> FROM <sql>"));
    }
    let name = tokens[1]
        .as_ident()
        .ok_or_else(|| syntax_err("expected prepared statement name after PREPARE"))?
        .to_string();
    // Locate the first `FROM` keyword after `PREPARE <name>` in the original SQL string.
    let upper = trimmed.to_ascii_uppercase();
    let after_prepare = upper
        .find("PREPARE")
        .map(|i| i + "PREPARE".len())
        .unwrap_or(0);
    let rest_after_prepare = &trimmed[after_prepare..];
    let rest_upper = rest_after_prepare.to_ascii_uppercase();
    // Skip whitespace + statement name (possibly quoted).
    let mut idx = 0usize;
    let bytes = rest_after_prepare.as_bytes();
    while idx < bytes.len() && bytes[idx].is_ascii_whitespace() {
        idx += 1;
    }
    if idx < bytes.len() && (bytes[idx] == b'"' || bytes[idx] == b'`') {
        let q = bytes[idx];
        idx += 1;
        while idx < bytes.len() {
            if bytes[idx] == q {
                idx += 1;
                if idx < bytes.len() && bytes[idx] == q {
                    idx += 1;
                } else {
                    break;
                }
            } else {
                idx += 1;
            }
        }
    } else {
        while idx < bytes.len() && !bytes[idx].is_ascii_whitespace() {
            idx += 1;
        }
    }
    let from_rel = rest_upper[idx..]
        .find("FROM")
        .ok_or_else(|| syntax_err("PREPARE missing FROM clause"))?;
    let sql_body = rest_after_prepare[idx + from_rel + "FROM".len()..].trim();
    if sql_body.is_empty() {
        return Err(syntax_err("PREPARE missing SQL body after FROM"));
    }
    Ok(Statement::Prepare {
        name,
        sql: sql_body.to_string(),
    })
}

fn parse_execute_prepared(tokens: &[Token]) -> Result<Statement> {
    if tokens.len() < 2 {
        return Err(syntax_err("expected: EXECUTE <statement_name> [USING ...]"));
    }
    if tokens[1].is_kw("IMMEDIATE") {
        let Some(Token::SingleQuoted(sql)) = tokens.get(2) else {
            return Err(syntax_err(
                "expected single-quoted SQL string after EXECUTE IMMEDIATE",
            ));
        };
        let params = if tokens.len() == 3 {
            Vec::new()
        } else if tokens.get(3).is_some_and(|t| t.is_kw("USING")) {
            parse_prepared_using_list(&tokens[4..])?
        } else {
            return Err(syntax_err(
                "expected USING <expr, ...> after EXECUTE IMMEDIATE '<sql>'",
            ));
        };
        return Ok(Statement::ExecuteImmediate {
            sql: sql.clone(),
            parameters: params,
        });
    }

    let name = tokens[1]
        .as_ident()
        .ok_or_else(|| syntax_err("expected statement name after EXECUTE"))?
        .to_string();
    let params = if tokens.len() == 2 {
        Vec::new()
    } else if tokens[2].is_kw("USING") {
        parse_prepared_using_list(&tokens[3..])?
    } else {
        return Err(syntax_err(
            "expected USING <expr, ...> after EXECUTE <statement_name>",
        ));
    };
    Ok(Statement::ExecutePrepared {
        name,
        parameters: params,
    })
}

fn parse_prepared_using_list(tokens: &[Token]) -> Result<Vec<PreparedLiteral>> {
    if tokens.is_empty() {
        return Err(syntax_err("expected at least one literal after USING"));
    }
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        if pos >= tokens.len() {
            return Err(syntax_err("unexpected end of USING parameter list"));
        }
        let lit = parse_single_prepared_literal(tokens, &mut pos)?;
        out.push(lit);
        if pos >= tokens.len() {
            break;
        }
        if tokens[pos] != Token::Comma {
            return Err(syntax_err("expected ',' between USING parameters"));
        }
        pos += 1;
    }
    Ok(out)
}

fn parse_single_prepared_literal(tokens: &[Token], pos: &mut usize) -> Result<PreparedLiteral> {
    let tok = tokens
        .get(*pos)
        .ok_or_else(|| syntax_err("expected literal in USING list"))?;
    match tok {
        Token::Word(w) if w.eq_ignore_ascii_case("NULL") => {
            *pos += 1;
            Ok(PreparedLiteral::Null)
        }
        Token::Word(w) if w.eq_ignore_ascii_case("TRUE") => {
            *pos += 1;
            Ok(PreparedLiteral::Bool(true))
        }
        Token::Word(w) if w.eq_ignore_ascii_case("FALSE") => {
            *pos += 1;
            Ok(PreparedLiteral::Bool(false))
        }
        Token::Word(w)
            if w.eq_ignore_ascii_case("X")
                && matches!(tokens.get(*pos + 1), Some(Token::SingleQuoted(_))) =>
        {
            if let Some(Token::SingleQuoted(hex)) = tokens.get(*pos + 1) {
                let bytes = decode_hex_literal(hex)?;
                *pos += 2;
                Ok(PreparedLiteral::Blob(bytes))
            } else {
                Err(syntax_err("invalid hex literal in USING list"))
            }
        }
        Token::SingleQuoted(s) => {
            *pos += 1;
            Ok(PreparedLiteral::String(s.clone()))
        }
        Token::Number(n) => {
            *pos += 1;
            parse_number_literal(n, false)
        }
        Token::Minus => {
            *pos += 1;
            let Some(Token::Number(n)) = tokens.get(*pos) else {
                return Err(syntax_err("expected number after '-' in USING list"));
            };
            *pos += 1;
            parse_number_literal(n, true)
        }
        other => Err(syntax_err(format!(
            "unsupported literal {other:?} in EXECUTE USING list"
        ))),
    }
}

fn parse_number_literal(raw: &str, neg: bool) -> Result<PreparedLiteral> {
    let s = if neg {
        format!("-{raw}")
    } else {
        raw.to_string()
    };
    if raw.contains('.') || raw.contains('e') || raw.contains('E') {
        let v = s
            .parse::<f64>()
            .map_err(|_| syntax_err(format!("invalid float literal '{s}'")))?;
        Ok(PreparedLiteral::Float64(v))
    } else {
        let v = s
            .parse::<i64>()
            .map_err(|_| syntax_err(format!("invalid integer literal '{s}'")))?;
        Ok(PreparedLiteral::Int64(v))
    }
}

fn decode_hex_literal(hex: &str) -> Result<Vec<u8>> {
    let trimmed = hex.trim();
    if trimmed.len() % 2 != 0 {
        return Err(syntax_err("hex literal must have even length"));
    }
    let mut out = Vec::with_capacity(trimmed.len() / 2);
    for i in (0..trimmed.len()).step_by(2) {
        let byte = u8::from_str_radix(&trimmed[i..i + 2], 16)
            .map_err(|_| syntax_err(format!("invalid hex literal '{hex}'")))?;
        out.push(byte);
    }
    Ok(out)
}

fn parse_deallocate_prepare(tokens: &[Token]) -> Result<Statement> {
    if tokens.len() != 3 || !tokens[1].is_kw("PREPARE") {
        return Err(syntax_err("expected: DEALLOCATE PREPARE <statement_name>"));
    }
    let name = tokens[2]
        .as_ident()
        .ok_or_else(|| syntax_err("expected statement name after DEALLOCATE PREPARE"))?
        .to_string();
    Ok(Statement::DeallocatePrepare { name })
}

fn token_as_string_or_ident(tok: &Token) -> Option<String> {
    match tok {
        Token::SingleQuoted(s) | Token::Word(s) | Token::QuotedIdent(s) => Some(s.clone()),
        _ => None,
    }
}

fn try_parse_table_auth(tokens: &[Token]) -> Option<TableAuthStatement> {
    let first = tokens.first()?.upper_word()?;
    let second = tokens.get(1).and_then(|t| t.upper_word());

    match (first.as_str(), second.as_deref()) {
        ("CREATE", Some("USER")) if tokens.len() == 4 => Some(TableAuthStatement::CreateUser {
            username: tokens[2].as_ident()?.to_string(),
            password: token_as_string_or_ident(&tokens[3])?,
        }),
        ("DROP", Some("USER")) if tokens.len() == 3 => Some(TableAuthStatement::DropUser {
            username: tokens[2].as_ident()?.to_string(),
        }),
        ("ALTER", Some("USER"))
            if tokens.len() == 6 && tokens[3].is_kw("SET") && tokens[4].is_kw("PASSWORD") =>
        {
            Some(TableAuthStatement::AlterUserPassword {
                username: tokens[2].as_ident()?.to_string(),
                password: token_as_string_or_ident(&tokens[5])?,
            })
        }
        ("CREATE", Some("ROLE")) if tokens.len() == 3 => Some(TableAuthStatement::CreateRole {
            role_name: tokens[2].as_ident()?.to_string(),
        }),
        ("DROP", Some("ROLE")) if tokens.len() == 3 => Some(TableAuthStatement::DropRole {
            role_name: tokens[2].as_ident()?.to_string(),
        }),
        ("GRANT", Some("ROLE")) => {
            // GRANT ROLE <role> TO [USER] <user>
            if tokens.len() == 5 && tokens[3].is_kw("TO") {
                return Some(TableAuthStatement::GrantRole {
                    role_name: tokens[2].as_ident()?.to_string(),
                    username: tokens[4].as_ident()?.to_string(),
                });
            }
            if tokens.len() == 6 && tokens[3].is_kw("TO") && tokens[4].is_kw("USER") {
                return Some(TableAuthStatement::GrantRole {
                    role_name: tokens[2].as_ident()?.to_string(),
                    username: tokens[5].as_ident()?.to_string(),
                });
            }
            None
        }
        ("REVOKE", Some("ROLE")) => {
            // REVOKE ROLE <role> FROM [USER] <user>
            if tokens.len() == 5 && tokens[3].is_kw("FROM") {
                return Some(TableAuthStatement::RevokeRole {
                    role_name: tokens[2].as_ident()?.to_string(),
                    username: tokens[4].as_ident()?.to_string(),
                });
            }
            if tokens.len() == 6 && tokens[3].is_kw("FROM") && tokens[4].is_kw("USER") {
                return Some(TableAuthStatement::RevokeRole {
                    role_name: tokens[2].as_ident()?.to_string(),
                    username: tokens[5].as_ident()?.to_string(),
                });
            }
            None
        }
        ("GRANT", _) => parse_grant_or_revoke(tokens, true),
        ("REVOKE", _) => parse_grant_or_revoke(tokens, false),
        ("LIST", Some("USER" | "USERS")) => {
            if tokens.len() == 2 {
                Some(TableAuthStatement::ListUsers { of_role: None })
            } else if tokens.len() == 5 && tokens[2].is_kw("OF") && tokens[3].is_kw("ROLE") {
                Some(TableAuthStatement::ListUsers {
                    of_role: Some(tokens[4].as_ident()?.to_string()),
                })
            } else {
                None
            }
        }
        ("LIST", Some("ROLE" | "ROLES")) => {
            if tokens.len() == 2 {
                Some(TableAuthStatement::ListRoles { of_user: None })
            } else if tokens.len() == 5 && tokens[2].is_kw("OF") && tokens[3].is_kw("USER") {
                Some(TableAuthStatement::ListRoles {
                    of_user: Some(tokens[4].as_ident()?.to_string()),
                })
            } else {
                None
            }
        }
        ("LIST", Some("PRIVILEGES")) => {
            // LIST PRIVILEGES OF USER <u_name> | LIST PRIVILEGES OF ROLE <r_name>
            if tokens.len() == 5 && tokens[2].is_kw("OF") {
                if tokens[3].is_kw("USER") {
                    return Some(TableAuthStatement::ListUserPrivileges {
                        username: tokens[4].as_ident()?.to_string(),
                    });
                }
                if tokens[3].is_kw("ROLE") {
                    return Some(TableAuthStatement::ListRolePrivileges {
                        role_name: tokens[4].as_ident()?.to_string(),
                    });
                }
            }
            None
        }
        _ => None,
    }
}

fn parse_grant_or_revoke(tokens: &[Token], is_grant: bool) -> Option<TableAuthStatement> {
    let mut pos = 1usize;
    let mut grant_option_for = false;
    if !is_grant
        && tokens.len() > pos + 3
        && tokens[pos].is_kw("GRANT")
        && tokens[pos + 1].is_kw("OPTION")
        && tokens[pos + 2].is_kw("FOR")
    {
        grant_option_for = true;
        pos += 3;
    }

    let prep_kw = if is_grant { "TO" } else { "FROM" };
    let prep_idx = (pos..tokens.len()).find(|&i| tokens[i].is_kw(prep_kw))?;
    if prep_idx <= pos || prep_idx + 2 >= tokens.len() {
        return None;
    }

    let holder_type = if tokens[prep_idx + 1].is_kw("USER") {
        AuthHolderType::User
    } else if tokens[prep_idx + 1].is_kw("ROLE") {
        AuthHolderType::Role
    } else {
        return None;
    };
    let holder_name = tokens[prep_idx + 2].as_ident()?.to_string();

    let mut with_grant_option = false;
    let tail = &tokens[prep_idx + 3..];
    if is_grant {
        if tail.len() == 3
            && tail[0].is_kw("WITH")
            && tail[1].is_kw("GRANT")
            && tail[2].is_kw("OPTION")
        {
            with_grant_option = true;
        } else if !tail.is_empty() {
            return None;
        }
    } else if !tail.is_empty() {
        return None;
    }

    let spec = &tokens[pos..prep_idx];
    let privileges = parse_table_privilege_spec(spec)?;

    if is_grant {
        Some(TableAuthStatement::Grant {
            privileges,
            holder_type,
            holder_name,
            with_grant_option,
        })
    } else {
        Some(TableAuthStatement::Revoke {
            privileges,
            holder_type,
            holder_name,
            grant_option_for,
        })
    }
}

fn parse_table_privilege_spec(spec: &[Token]) -> Option<AstTablePrivilegeKind> {
    if spec.len() == 1 && spec[0].is_kw("ALL") {
        return Some(AstTablePrivilegeKind::AllGlobal);
    }

    if let Some(on_idx) = spec.iter().position(|t| t.is_kw("ON")) {
        let priv_tokens = &spec[..on_idx];
        let scope_tokens = &spec[on_idx + 1..];
        let privs = parse_comma_words(priv_tokens)?;
        let scope = parse_table_privilege_scope(scope_tokens)?;
        return Some(AstTablePrivilegeKind::Object {
            privileges: privs,
            scope,
        });
    }

    // No ON clause: system privilege list (MANAGE_USER, MANAGE_ROLE, SYSTEM, SECURITY, AUDIT, MAINTAIN).
    let sys_privs = parse_comma_words(spec)?;
    Some(AstTablePrivilegeKind::System(sys_privs))
}

fn parse_comma_words(tokens: &[Token]) -> Option<Vec<String>> {
    if tokens.is_empty() {
        return None;
    }
    let mut out = Vec::new();
    let mut expect_word = true;
    for tok in tokens {
        if expect_word {
            let w = tok.upper_word()?;
            out.push(w);
            expect_word = false;
        } else {
            if *tok != Token::Comma {
                return None;
            }
            expect_word = true;
        }
    }
    if expect_word {
        return None;
    }
    Some(out)
}

fn parse_table_privilege_scope(tokens: &[Token]) -> Option<AstTablePrivilegeScope> {
    if tokens.is_empty() {
        return None;
    }
    if tokens.len() == 1 && tokens[0].is_kw("ANY") {
        return Some(AstTablePrivilegeScope::Any);
    }
    if tokens.len() == 2 && tokens[0].is_kw("DATABASE") {
        return Some(AstTablePrivilegeScope::Database(
            tokens[1].as_ident()?.to_string(),
        ));
    }
    // ON TABLE <db>.<tbl> | ON TABLE <tbl> | ON <db>.<tbl>
    let rest = if tokens[0].is_kw("TABLE") {
        &tokens[1..]
    } else {
        tokens
    };
    if rest.len() == 3 && rest[1] == Token::Dot {
        return Some(AstTablePrivilegeScope::Table(QualifiedName {
            database: Some(rest[0].as_ident()?.to_string()),
            name: rest[2].as_ident()?.to_string(),
        }));
    }
    if rest.len() == 1 && tokens[0].is_kw("TABLE") {
        return Some(AstTablePrivilegeScope::Table(QualifiedName {
            database: None,
            name: rest[0].as_ident()?.to_string(),
        }));
    }
    None
}

// ---------------------------------------------------------------------------
// Tokenizer
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum Token {
    Word(String),
    QuotedIdent(String),
    SingleQuoted(String),
    Number(String),
    LParen,
    RParen,
    Comma,
    Dot,
    Eq,
    Minus,
    Other(char),
}

impl Token {
    fn upper_word(&self) -> Option<String> {
        match self {
            Token::Word(w) => Some(w.to_ascii_uppercase()),
            _ => None,
        }
    }

    fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Token::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    fn as_ident(&self) -> Option<&str> {
        match self {
            Token::Word(w) | Token::QuotedIdent(w) => Some(w.as_str()),
            _ => None,
        }
    }
}

fn tokenize(input: &str) -> Result<Vec<Token>> {
    let mut out = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let n = chars.len();
    let mut i = 0;

    while i < n {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        // Line comment --
        if ch == '-' && i + 1 < n && chars[i + 1] == '-' {
            i += 2;
            while i < n && chars[i] != '\n' {
                i += 1;
            }
            continue;
        }
        // Block comment /* ... */
        if ch == '/' && i + 1 < n && chars[i + 1] == '*' {
            i += 2;
            let mut closed = false;
            while i + 1 < n {
                if chars[i] == '*' && chars[i + 1] == '/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return Err(syntax_err("unterminated block comment"));
            }
            continue;
        }
        // Quoted identifier "..." or `...`
        if ch == '"' || ch == '`' {
            let quote = ch;
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < n {
                if chars[i] == quote {
                    if i + 1 < n && chars[i + 1] == quote {
                        s.push(quote);
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err(syntax_err("unterminated quoted identifier"));
            }
            out.push(Token::QuotedIdent(s));
            continue;
        }
        // Single-quoted string '...'
        if ch == '\'' {
            i += 1;
            let mut s = String::new();
            let mut closed = false;
            while i < n {
                if chars[i] == '\'' {
                    if i + 1 < n && chars[i + 1] == '\'' {
                        s.push('\'');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    s.push(chars[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err(syntax_err("unterminated string literal"));
            }
            out.push(Token::SingleQuoted(s));
            continue;
        }
        // Number
        if ch.is_ascii_digit() {
            let start = i;
            while i < n && (chars[i].is_ascii_alphanumeric() || chars[i] == '.') {
                i += 1;
            }
            let s: String = chars[start..i].iter().collect();
            out.push(Token::Number(s));
            continue;
        }
        // Identifier / keyword
        if ch.is_alphabetic() || ch == '_' {
            let start = i;
            while i < n && (chars[i].is_alphanumeric() || chars[i] == '_' || chars[i] == '$') {
                i += 1;
            }
            let s: String = chars[start..i].iter().collect();
            out.push(Token::Word(s));
            continue;
        }

        let tok = match ch {
            '(' => Token::LParen,
            ')' => Token::RParen,
            ',' => Token::Comma,
            '.' => Token::Dot,
            '=' => Token::Eq,
            '-' => Token::Minus,
            other => Token::Other(other),
        };
        out.push(tok);
        i += 1;
    }

    Ok(out)
}

// ---------------------------------------------------------------------------
// Recursive-descent helpers for IoTDB DDL & SHOW
// ---------------------------------------------------------------------------

struct Cursor<'a> {
    tokens: &'a [Token],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(tokens: &'a [Token], pos: usize) -> Self {
        Self { tokens, pos }
    }

    fn peek(&self) -> Option<&'a Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<&'a Token> {
        let tok = self.tokens.get(self.pos)?;
        self.pos += 1;
        Some(tok)
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek().is_some_and(|t| t.is_kw(kw)) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(syntax_err(format!("expected keyword '{kw}'")))
        }
    }

    fn expect_ident(&mut self, what: &str) -> Result<String> {
        match self.next() {
            Some(tok) => tok
                .as_ident()
                .map(|s| s.to_string())
                .ok_or_else(|| syntax_err(format!("expected {what} identifier, got {tok:?}"))),
            None => Err(syntax_err(format!(
                "expected {what} identifier, reached EOF"
            ))),
        }
    }

    fn parse_qualified_name(&mut self, what: &str) -> Result<QualifiedName> {
        let first = self.expect_ident(what)?;
        if matches!(self.peek(), Some(Token::Dot)) {
            self.pos += 1;
            let second = self.expect_ident(what)?;
            Ok(QualifiedName {
                database: Some(first),
                name: second,
            })
        } else {
            Ok(QualifiedName {
                database: None,
                name: first,
            })
        }
    }

    fn expect_eof(&self) -> Result<()> {
        if self.pos < self.tokens.len() {
            Err(syntax_err(format!(
                "unexpected trailing token {:?}",
                self.tokens[self.pos]
            )))
        } else {
            Ok(())
        }
    }

    fn parse_property_value(&mut self) -> Result<Option<String>> {
        match self.next() {
            Some(Token::Word(w)) if w.eq_ignore_ascii_case("DEFAULT") => Ok(None),
            Some(Token::Word(w)) => Ok(Some(w.clone())),
            Some(Token::SingleQuoted(s)) => Ok(Some(s.clone())),
            Some(Token::Number(n)) => Ok(Some(n.clone())),
            Some(Token::Minus) => match self.next() {
                Some(Token::Number(n)) => Ok(Some(format!("-{n}"))),
                other => Err(syntax_err(format!(
                    "expected number after '-', got {other:?}"
                ))),
            },
            other => Err(syntax_err(format!(
                "expected property value, got {other:?}"
            ))),
        }
    }

    fn parse_properties_kv(
        &mut self,
        parenthesized: bool,
    ) -> Result<BTreeMap<String, Option<String>>> {
        if parenthesized && !matches!(self.next(), Some(Token::LParen)) {
            return Err(syntax_err("expected '(' before properties"));
        }
        let mut props = BTreeMap::new();
        loop {
            if parenthesized && matches!(self.peek(), Some(Token::RParen)) {
                self.pos += 1;
                break;
            }
            let key = self.expect_ident("property key")?;
            if !matches!(self.next(), Some(Token::Eq)) {
                return Err(syntax_err(format!("expected '=' after property '{key}'")));
            }
            let val = self.parse_property_value()?;
            props.insert(key, val);

            if matches!(self.peek(), Some(Token::Comma)) {
                self.pos += 1;
                continue;
            }
            if parenthesized && !matches!(self.next(), Some(Token::RParen)) {
                return Err(syntax_err("expected ')' after properties"));
            }
            break;
        }
        Ok(props)
    }
}

fn expect_only(tokens: &[Token], expected_len: usize, stmt: Statement) -> Result<Statement> {
    if tokens.len() != expected_len {
        return Err(syntax_err(format!(
            "unexpected trailing tokens: {:?}",
            &tokens[expected_len..]
        )));
    }
    Ok(stmt)
}

fn parse_use(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 1);
    let database = c.expect_ident("database")?;
    c.expect_eof()?;
    Ok(Statement::Use { database })
}

fn parse_create_db(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let if_not_exists = if c.eat_kw("IF") {
        c.expect_kw("NOT")?;
        c.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let name = c.expect_ident("database")?;
    let properties = if c.eat_kw("WITH") {
        c.parse_properties_kv(true)?
    } else {
        BTreeMap::new()
    };
    c.expect_eof()?;
    Ok(Statement::CreateDB {
        name,
        if_not_exists,
        properties,
    })
}

fn parse_alter_db(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let if_exists = if c.eat_kw("IF") {
        c.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let name = c.expect_ident("database")?;
    c.expect_kw("SET")?;
    c.expect_kw("PROPERTIES")?;
    let properties = c.parse_properties_kv(false)?;
    c.expect_eof()?;
    Ok(Statement::AlterDB {
        name,
        if_exists,
        properties,
    })
}

fn parse_drop_db(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let if_exists = if c.eat_kw("IF") {
        c.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let name = c.expect_ident("database")?;
    c.expect_eof()?;
    Ok(Statement::DropDB { name, if_exists })
}

fn parse_show_db(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let details = c.eat_kw("DETAILS");
    c.expect_eof()?;
    Ok(Statement::ShowDB { details })
}

fn parse_count_db(tokens: &[Token]) -> Result<Statement> {
    expect_only(tokens, 2, Statement::CountDB)
}

fn parse_create_table(tokens: &[Token], raw: &str) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let if_not_exists = if c.eat_kw("IF") {
        c.expect_kw("NOT")?;
        c.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let target = c.parse_qualified_name("table")?;

    // Handle `CREATE TABLE t AS SELECT ...` or `CREATE TABLE t LIKE ...`
    if c.eat_kw("AS") || c.eat_kw("LIKE") {
        return Ok(Statement::IoTDBAdmin {
            kind: "CREATE_TABLE_EXT".into(),
            raw: raw.to_string(),
        });
    }

    if !matches!(c.next(), Some(Token::LParen)) {
        return Err(syntax_err("expected '(' in CREATE TABLE"));
    }

    let mut columns = Vec::new();
    if !matches!(c.peek(), Some(Token::RParen)) {
        loop {
            columns.push(parse_column_def(&mut c)?);
            if matches!(c.peek(), Some(Token::Comma)) {
                c.pos += 1;
                continue;
            }
            break;
        }
    }
    if !matches!(c.next(), Some(Token::RParen)) {
        return Err(syntax_err("expected ')' after column definitions"));
    }

    let mut comment = None;
    let mut properties = BTreeMap::new();
    loop {
        if c.eat_kw("COMMENT") {
            match c.next() {
                Some(Token::SingleQuoted(s)) => comment = Some(s.clone()),
                other => {
                    return Err(syntax_err(format!(
                        "expected string after COMMENT, got {other:?}"
                    )))
                }
            }
        } else if c.eat_kw("WITH") {
            properties = c.parse_properties_kv(true)?;
        } else {
            break;
        }
    }
    c.expect_eof()?;

    Ok(Statement::CreateTable {
        target,
        if_not_exists,
        columns,
        comment,
        properties,
    })
}

fn parse_column_def(c: &mut Cursor<'_>) -> Result<ColumnDefinition> {
    let name = c.expect_ident("column")?;

    // Optional data type, optional category (TIME / TAG / ID / ATTRIBUTE / FIELD), optional COMMENT '...'
    let mut data_type = None;
    let mut category = None;

    if let Some(Token::Word(w)) = c.peek() {
        if let Some(dt) = parse_data_type_kw(w) {
            c.pos += 1;
            data_type = Some(dt);
        }
    }

    if let Some(Token::Word(w)) = c.peek() {
        if let Some(cat) = parse_category_kw(w) {
            c.pos += 1;
            category = Some(cat);
        }
    }

    // Default category & data_type rules matching IoTDB 2.0.12 RelationalSql.g4
    let category = match category {
        Some(cat) => cat,
        None => {
            if data_type.is_some() {
                AstColumnCategory::Field
            } else {
                return Err(syntax_err(format!(
                    "column '{name}' must specify a data type or category"
                )));
            }
        }
    };

    if data_type.is_none() {
        data_type = match category {
            AstColumnCategory::Time => Some(TSDataType::Timestamp),
            AstColumnCategory::Tag | AstColumnCategory::Attribute => Some(TSDataType::String),
            AstColumnCategory::Field => {
                return Err(syntax_err(format!(
                    "FIELD column '{name}' must specify a data type"
                )));
            }
        };
    }

    let comment = if c.eat_kw("COMMENT") {
        match c.next() {
            Some(Token::SingleQuoted(s)) => Some(s.clone()),
            other => {
                return Err(syntax_err(format!(
                    "expected string literal after COMMENT, got {other:?}"
                )))
            }
        }
    } else {
        None
    };

    Ok(ColumnDefinition {
        name,
        data_type,
        category,
        comment,
    })
}

fn parse_data_type_kw(w: &str) -> Option<TSDataType> {
    match w.to_ascii_uppercase().as_str() {
        "BOOLEAN" | "BOOL" => Some(TSDataType::Boolean),
        "INT32" | "INT" | "INTEGER" => Some(TSDataType::Int32),
        "INT64" | "BIGINT" => Some(TSDataType::Int64),
        "FLOAT" => Some(TSDataType::Float),
        "DOUBLE" => Some(TSDataType::Double),
        "TEXT" => Some(TSDataType::Text),
        "STRING" | "VARCHAR" => Some(TSDataType::String),
        "BLOB" | "VARBINARY" => Some(TSDataType::Blob),
        "OBJECT" => Some(TSDataType::Object),
        "TIMESTAMP" => Some(TSDataType::Timestamp),
        "DATE" => Some(TSDataType::Date),
        _ => None,
    }
}

fn parse_category_kw(w: &str) -> Option<AstColumnCategory> {
    match w.to_ascii_uppercase().as_str() {
        "TIME" => Some(AstColumnCategory::Time),
        "TAG" | "ID" => Some(AstColumnCategory::Tag),
        "ATTRIBUTE" => Some(AstColumnCategory::Attribute),
        "FIELD" => Some(AstColumnCategory::Field),
        _ => None,
    }
}

fn parse_alter_table(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let if_exists = if c.eat_kw("IF") {
        c.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let target = c.parse_qualified_name("table")?;

    let action = if c.eat_kw("ADD") {
        c.expect_kw("COLUMN")?;
        let col_if_not_exists = if c.eat_kw("IF") {
            c.expect_kw("NOT")?;
            c.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let column = parse_column_def(&mut c)?;
        AlterTableAction::AddColumn {
            column,
            if_not_exists: col_if_not_exists,
        }
    } else if c.eat_kw("DROP") {
        c.expect_kw("COLUMN")?;
        let col_if_exists = if c.eat_kw("IF") {
            c.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let name = c.expect_ident("column")?;
        AlterTableAction::DropColumn {
            name,
            if_exists: col_if_exists,
        }
    } else if c.eat_kw("SET") {
        c.expect_kw("PROPERTIES")?;
        let properties = c.parse_properties_kv(false)?;
        AlterTableAction::SetProperties { properties }
    } else if c.eat_kw("RENAME") {
        if c.eat_kw("TO") {
            let new_name = c.expect_ident("new table")?;
            AlterTableAction::RenameTable { new_name }
        } else {
            c.expect_kw("COLUMN")?;
            let col_if_exists = if c.eat_kw("IF") {
                c.expect_kw("EXISTS")?;
                true
            } else {
                false
            };
            let old_name = c.expect_ident("old column")?;
            c.expect_kw("TO")?;
            let new_name = c.expect_ident("new column")?;
            AlterTableAction::RenameColumn {
                old_name,
                new_name,
                if_exists: col_if_exists,
            }
        }
    } else if c.eat_kw("ALTER") {
        c.expect_kw("COLUMN")?;
        let col_if_exists = if c.eat_kw("IF") {
            c.expect_kw("EXISTS")?;
            true
        } else {
            false
        };
        let column = c.expect_ident("column")?;
        c.expect_kw("SET")?;
        c.expect_kw("DATA")?;
        c.expect_kw("TYPE")?;
        let type_kw = c.expect_ident("data type")?;
        let data_type = parse_data_type_kw(&type_kw)
            .ok_or_else(|| syntax_err(format!("unknown data type '{type_kw}'")))?;
        AlterTableAction::AlterColumnDataType {
            column,
            data_type,
            if_exists: col_if_exists,
        }
    } else if c.eat_kw("COMMENT") {
        let comment = match c.next() {
            Some(Token::SingleQuoted(s)) => Some(s.clone()),
            Some(Token::Word(w)) if w.eq_ignore_ascii_case("NULL") => None,
            other => {
                return Err(syntax_err(format!(
                    "expected comment string, got {other:?}"
                )))
            }
        };
        AlterTableAction::SetTableComment { comment }
    } else {
        return Err(syntax_err(format!(
            "unsupported ALTER TABLE action at {:?}",
            c.peek()
        )));
    };

    c.expect_eof()?;
    Ok(Statement::AlterTable {
        target,
        if_exists,
        action,
    })
}

fn parse_drop_table(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let if_exists = if c.eat_kw("IF") {
        c.expect_kw("EXISTS")?;
        true
    } else {
        false
    };
    let target = c.parse_qualified_name("table")?;
    c.expect_eof()?;
    Ok(Statement::DropTable { target, if_exists })
}

fn parse_show_tables(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    let details = c.eat_kw("DETAILS");
    let database = if c.eat_kw("FROM") || c.eat_kw("IN") {
        Some(c.expect_ident("database")?)
    } else {
        None
    };
    c.expect_eof()?;
    Ok(Statement::ShowTables { database, details })
}

fn parse_describe_table(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 1);
    let target = c.parse_qualified_name("table")?;
    let details = c.eat_kw("DETAILS");
    c.expect_eof()?;
    Ok(Statement::DescribeTable { target, details })
}

fn parse_show_create(tokens: &[Token], raw: &str) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    if c.eat_kw("DATABASE") {
        let name = c.expect_ident("database")?;
        c.expect_eof()?;
        Ok(Statement::ShowCreateDB { name })
    } else if c.eat_kw("TABLE") {
        let target = c.parse_qualified_name("table")?;
        c.expect_eof()?;
        Ok(Statement::ShowCreateTable { target })
    } else if c.eat_kw("VIEW") || c.eat_kw("PIPE") {
        Ok(Statement::IoTDBAdmin {
            kind: "SHOW_CREATE".into(),
            raw: raw.to_string(),
        })
    } else {
        Err(syntax_err(format!(
            "unexpected SHOW CREATE target: {:?}",
            c.peek()
        )))
    }
}

fn parse_show_devices(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    c.expect_kw("FROM")?;
    let target = c.parse_qualified_name("table")?;
    let mut where_tokens = Vec::new();
    let mut limit = None;
    let mut offset = None;

    if c.eat_kw("WHERE") {
        while let Some(tok) = c.peek() {
            if tok.is_kw("LIMIT") || tok.is_kw("OFFSET") {
                break;
            }
            where_tokens.push(format_token(tok));
            c.pos += 1;
        }
    }
    loop {
        if c.eat_kw("LIMIT") {
            let n = match c.next() {
                Some(Token::Number(s)) => s
                    .parse::<i64>()
                    .map_err(|_| syntax_err(format!("invalid LIMIT value '{s}'")))?,
                other => {
                    return Err(syntax_err(format!(
                        "expected integer after LIMIT, got {other:?}"
                    )))
                }
            };
            limit = Some(n);
        } else if c.eat_kw("OFFSET") {
            let n = match c.next() {
                Some(Token::Number(s)) => s
                    .parse::<i64>()
                    .map_err(|_| syntax_err(format!("invalid OFFSET value '{s}'")))?,
                other => {
                    return Err(syntax_err(format!(
                        "expected integer after OFFSET, got {other:?}"
                    )))
                }
            };
            offset = Some(n);
        } else {
            break;
        }
    }
    c.expect_eof()?;
    Ok(Statement::ShowDevices {
        target,
        where_clause: if where_tokens.is_empty() {
            None
        } else {
            Some(where_tokens.join(" "))
        },
        limit,
        offset,
    })
}

fn parse_count_devices(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 2);
    c.expect_kw("FROM")?;
    let target = c.parse_qualified_name("table")?;
    let mut where_tokens = Vec::new();
    if c.eat_kw("WHERE") {
        while let Some(tok) = c.peek() {
            where_tokens.push(format_token(tok));
            c.pos += 1;
        }
    }
    c.expect_eof()?;
    Ok(Statement::CountDevices {
        target,
        where_clause: if where_tokens.is_empty() {
            None
        } else {
            Some(where_tokens.join(" "))
        },
    })
}

fn parse_flush(tokens: &[Token]) -> Result<Statement> {
    let mut c = Cursor::new(tokens, 1);
    let mut database = None;
    while let Some(tok) = c.next() {
        if tok.is_kw("ON") || tok.is_kw("LOCAL") || tok.is_kw("CLUSTER") {
            continue;
        }
        if let Some(id) = tok.as_ident() {
            database = Some(id.to_string());
        }
    }
    Ok(Statement::Flush { database })
}

fn parse_explain(tokens: &[Token], raw: &str) -> Result<Statement> {
    let mut analyze = false;
    let rest = raw.trim_start();
    let after_explain = rest
        .get(7..)
        .ok_or_else(|| syntax_err("incomplete EXPLAIN"))?
        .trim_start();
    let inner_sql = if tokens.get(1).is_some_and(|t| t.is_kw("ANALYZE")) {
        analyze = true;
        let after_analyze = after_explain.get(7..).unwrap_or("").trim_start();
        if after_analyze
            .get(..7)
            .is_some_and(|w| w.eq_ignore_ascii_case("VERBOSE"))
            && after_analyze
                .as_bytes()
                .get(7)
                .is_none_or(|b| b.is_ascii_whitespace())
        {
            after_analyze[7..].trim_start()
        } else {
            after_analyze
        }
    } else {
        after_explain
    };
    // Strip optional `(FORMAT JSON)` etc.
    let inner_sql = if inner_sql.starts_with('(') {
        if let Some(close) = inner_sql.find(')') {
            inner_sql[close + 1..].trim_start()
        } else {
            inner_sql
        }
    } else {
        inner_sql
    };
    let inner = parse_sql(inner_sql)?;
    Ok(Statement::Explain {
        analyze,
        statement: Box::new(inner),
    })
}

fn parse_with_sqlparser_or_iotdb_admin(tokens: &[Token], raw: &str) -> Result<Statement> {
    let first = tokens[0].upper_word().unwrap_or_default();
    let second = tokens
        .get(1)
        .and_then(|t| t.upper_word())
        .unwrap_or_default();

    // Recognize IoTDB-specific non-standard SQL statements that sqlparser doesn't cover.
    let is_iotdb_admin = matches!(
        (first.as_str(), second.as_str()),
        (
            "CREATE" | "ALTER" | "DROP" | "START" | "STOP",
            "PIPE"
                | "PIPEPLUGIN"
                | "TOPIC"
                | "SUBSCRIPTION"
                | "VIEW"
                | "OR"
                | "USER"
                | "ROLE"
                | "FUNCTION"
                | "MODEL"
                | "SERVICE"
                | "TIMESERIES"
                | "ALIGNED"
                | "SCHEMA"
                | "DEVICE"
        ) | (
            "SHOW",
            "PIPES"
                | "PIPEPLUGINS"
                | "TOPICS"
                | "SUBSCRIPTIONS"
                | "FUNCTIONS"
                | "USERS"
                | "ROLES"
                | "REGIONS"
                | "DATANODES"
                | "CONFIGNODES"
                | "AINODES"
                | "SERVICES"
                | "CONNECTIONS"
                | "DISK_USAGE"
                | "MODELS"
                | "AVAILABLE"
                | "CONFIGURATION"
                | "AUDIT"
                | "PRIVILEGES"
                | "VIEW"
                | "VIEWS"
                | "TIMESERIES"
                | "SCHEMA"
                | "TIMEZONE"
                | "SPACE"
        ) | ("GRANT" | "REVOKE" | "LIST", _)
            | (
                "SET" | "UNSET",
                "CONFIGURATION" | "SYSTEM" | "SQL_DIALECT" | "SCHEMA" | "TTL" | "SPACE"
            )
            | ("KILL", "QUERY" | "ALL")
            | (
                "LOAD" | "COPY" | "REMOVE" | "MIGRATE" | "RECONSTRUCT" | "EXTEND" | "CLEAR",
                _
            )
            | ("PREPARE" | "EXECUTE" | "DEALLOCATE", _)
            | ("DELETE", "DEVICES")
    );

    if is_iotdb_admin {
        return Ok(Statement::IoTDBAdmin {
            kind: format!("{first}_{second}"),
            raw: raw.to_string(),
        });
    }

    let dialect = IoTDBDialect;
    let normalized = preprocess_iotdb_sql_for_sqlparser(raw);
    match SpParser::parse_sql(&dialect, &normalized) {
        Ok(mut stmts) if stmts.len() == 1 => {
            let stmt = stmts.remove(0);
            Ok(match stmt {
                SpStatement::Query(q) => Statement::Query(q),
                SpStatement::Insert(ins) => Statement::Insert(Box::new(ins)),
                SpStatement::Delete(del) => Statement::Delete(Box::new(del)),
                other @ SpStatement::Update { .. } => Statement::Update(Box::new(other)),
                other => Statement::SqlParser(Box::new(other)),
            })
        }
        Ok(_) => Err(syntax_err("expected exactly one SQL statement")),
        Err(err) => {
            // Handle IoTDB-specific query extensions that sqlparser 0.55 may reject:
            // e.g. `FILL METHOD ...`, `ASOF JOIN`, `TABLE(...)` TVF with `PARTITION BY` / `ORDER BY`.
            if matches!(first.as_str(), "SELECT" | "WITH" | "VALUES")
                && contains_iotdb_query_extension(raw)
            {
                return Ok(Statement::IoTDBAdmin {
                    kind: "IOTDB_QUERY_EXT".into(),
                    raw: raw.to_string(),
                });
            }
            Err(syntax_err(format!("SQL syntax error: {err}")))
        }
    }
}

fn contains_iotdb_query_extension(raw: &str) -> bool {
    let up = raw.to_ascii_uppercase();
    up.contains(" FILL ")
        || up.contains("ASOF ")
        || up.contains("ASOF(")
        || up.contains("TABLE(")
        || up.contains("DATE_BIN_GAPFILL")
        || up.contains("KEEP ")
        || up.contains("TIMECOL")
        || up.contains("X'")
        || up.contains("=>")
        || up.contains("READ_TSFILE(")
        || up.contains("M4(")
        || up.contains("TUMBLE(")
        || up.contains("HOP(")
        || up.contains("SESSION(")
        || up.contains("CAPACITY(")
        || up.contains("TREND_MATCH(")
        || up.contains("PATTERN_MATCH(")
        || up.contains("MATCH_TREND(")
        || up.contains("FORECAST(")
}

/// Normalize IoTDB-specific unquoted literals (bare ISO-8601 timestamps like
/// `2000-01-01T00:00:00+08:00`, bare duration literals like `5s` / `1d` / `100ms`,
/// and `ALIGNED VALUES`) into standard SQL syntax for `sqlparser-rs`, while leaving
/// all quoted strings and identifiers untouched.
fn preprocess_iotdb_sql_for_sqlparser(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let n = bytes.len();
    let mut out = String::with_capacity(n + 16);
    let mut i = 0;

    while i < n {
        let b = bytes[i];
        // Preserve single-quoted, double-quoted, and backtick-quoted segments verbatim.
        if b == b'\'' || b == b'"' || b == b'`' {
            let quote = b;
            out.push(b as char);
            i += 1;
            while i < n {
                let c = bytes[i];
                out.push(c as char);
                i += 1;
                if c == quote {
                    if i < n && bytes[i] == quote {
                        out.push(bytes[i] as char);
                        i += 1;
                    } else {
                        break;
                    }
                }
            }
            continue;
        }

        // Bare ISO-8601 timestamp: YYYY-MM-DDTHH:MM:SS...
        if b.is_ascii_digit()
            && is_literal_boundary(out.as_bytes().last().copied())
            && i + 19 <= n
            && bytes[i + 4] == b'-'
            && bytes[i + 7] == b'-'
            && (bytes[i + 10] == b'T' || bytes[i + 10] == b't' || bytes[i + 10] == b' ')
            && bytes[i + 13] == b':'
            && bytes[i + 16] == b':'
        {
            let start = i;
            i += 19;
            while i < n
                && (bytes[i].is_ascii_digit()
                    || matches!(bytes[i], b'.' | b'+' | b'-' | b':' | b'Z' | b'z'))
            {
                i += 1;
            }
            out.push('\'');
            out.push_str(&raw[start..i]);
            out.push('\'');
            continue;
        }

        // Bare IoTDB duration literal: e.g. `5s`, `1d`, `100ms`, `1h30m`, `1mo`, `1y`, `1w`, `10us`, `10ns`
        if b.is_ascii_digit() && is_literal_boundary(out.as_bytes().last().copied()) {
            if let Some(end) = match_duration_literal(bytes, i) {
                out.push('\'');
                out.push_str(&raw[i..end]);
                out.push('\'');
                i = end;
                continue;
            }
        }

        // Strip `ALIGNED` immediately before `VALUES` in `INSERT INTO ... ALIGNED VALUES(...)`
        if (b == b'a' || b == b'A')
            && is_literal_boundary(out.as_bytes().last().copied())
            && i + 7 <= n
            && bytes[i..i + 7].eq_ignore_ascii_case(b"ALIGNED")
            && (i + 7 == n || bytes[i + 7].is_ascii_whitespace())
        {
            let mut j = i + 7;
            while j < n && bytes[j].is_ascii_whitespace() {
                j += 1;
            }
            if j + 6 <= n && bytes[j..j + 6].eq_ignore_ascii_case(b"VALUES") {
                i = j;
                continue;
            }
        }

        // Copy UTF-8 char safely.
        let ch = raw[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }

    out
}

fn is_literal_boundary(prev: Option<u8>) -> bool {
    match prev {
        None => true,
        Some(c) => !c.is_ascii_alphanumeric() && c != b'_' && c != b'.',
    }
}

fn match_duration_literal(bytes: &[u8], start: usize) -> Option<usize> {
    let n = bytes.len();
    let mut i = start;
    let mut matched_unit = false;
    while i < n && bytes[i].is_ascii_digit() {
        while i < n && bytes[i].is_ascii_digit() {
            i += 1;
        }
        // Check unit suffix: y, mo, w, d, h, m, s, ms, us, ns
        let rem = &bytes[i..];
        let unit_len = if rem.len() >= 2
            && (rem[..2].eq_ignore_ascii_case(b"mo")
                || rem[..2].eq_ignore_ascii_case(b"ms")
                || rem[..2].eq_ignore_ascii_case(b"us")
                || rem[..2].eq_ignore_ascii_case(b"ns"))
        {
            2
        } else if !rem.is_empty()
            && matches!(
                rem[0].to_ascii_lowercase(),
                b'y' | b'w' | b'd' | b'h' | b'm' | b's'
            )
        {
            1
        } else {
            return None;
        };
        i += unit_len;
        matched_unit = true;
    }
    if matched_unit && (i == n || (!bytes[i].is_ascii_alphanumeric() && bytes[i] != b'_')) {
        Some(i)
    } else {
        None
    }
}

fn format_token(tok: &Token) -> String {
    match tok {
        Token::Word(w) | Token::Number(w) => w.clone(),
        Token::QuotedIdent(s) => format!("\"{s}\""),
        Token::SingleQuoted(s) => format!("'{s}'"),
        Token::LParen => "(".into(),
        Token::RParen => ")".into(),
        Token::Comma => ",".into(),
        Token::Dot => ".".into(),
        Token::Eq => "=".into(),
        Token::Minus => "-".into(),
        Token::Other(c) => c.to_string(),
    }
}

/// Parses an AINode or AI Model management SQL statement (shared by Tree & Table dialects).
///
/// Supports:
/// - `SHOW AINODES`
/// - `REMOVE AINODE [<id>]`
/// - `SHOW AI_DEVICES`
/// - `CREATE MODEL <id> USING URI '<uri>'`
/// - `DROP MODEL <id>`
/// - `SHOW MODELS [DETAILS] [<id>]`
/// - `LOAD MODEL <id> TO DEVICES '<d1>'[, '<d2>', ...]` (also accepts `'<d1>,<d2>'`)
/// - `UNLOAD MODEL <id> FROM DEVICES '<d1>'[, '<d2>', ...]`
/// - `SHOW LOADED MODELS ['<d1>'[, '<d2>', ...]]`
///
/// Returns `Ok(None)` if `sql` is not one of the 9 AINode management statements.
pub fn parse_ainode_statement(sql: &str) -> Result<Option<AINodeStatement>> {
    let trimmed = sql
        .trim_start_matches('\u{feff}')
        .trim()
        .trim_end_matches(';')
        .trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let Ok(tokens) = tokenize(trimmed) else {
        return Ok(None);
    };
    try_parse_ainode_tokens(&tokens)
}

fn try_parse_ainode_tokens(tokens: &[Token]) -> Result<Option<AINodeStatement>> {
    let first = tokens.first().and_then(|t| t.upper_word());
    let second = tokens.get(1).and_then(|t| t.upper_word());
    let third = tokens.get(2).and_then(|t| t.upper_word());

    match (first.as_deref(), second.as_deref(), third.as_deref()) {
        // `SHOW AINODES`
        (Some("SHOW"), Some("AINODES"), _) => {
            if tokens.len() != 2 {
                return Err(syntax_err("unexpected tokens after SHOW AINODES"));
            }
            Ok(Some(AINodeStatement::ShowAINodes))
        }
        // `REMOVE AINODE [<id>]`
        (Some("REMOVE"), Some("AINODE"), _) => {
            if tokens.len() == 2 {
                return Ok(Some(AINodeStatement::RemoveAINode { node_id: None }));
            }
            if tokens.len() == 3 {
                if let Token::Number(n) = &tokens[2] {
                    let id = n.parse::<i32>().map_err(|_| {
                        syntax_err(format!("invalid AINode id '{n}' in REMOVE AINODE"))
                    })?;
                    return Ok(Some(AINodeStatement::RemoveAINode { node_id: Some(id) }));
                }
            }
            Err(syntax_err("expected `REMOVE AINODE [<ai_node_id>]`"))
        }
        // `SHOW AI_DEVICES` (or `SHOW AIDEVICES`)
        (Some("SHOW"), Some("AI_DEVICES" | "AIDEVICES"), _) => {
            if tokens.len() != 2 {
                return Err(syntax_err("unexpected tokens after SHOW AI_DEVICES"));
            }
            Ok(Some(AINodeStatement::ShowAIDevices))
        }
        // `CREATE MODEL <model_id> USING URI '<uri>'`
        (Some("CREATE"), Some("MODEL"), _) => {
            if tokens.len() < 6 {
                return Err(syntax_err(
                    "expected `CREATE MODEL <model_id> USING URI '<uri>'`",
                ));
            }
            let model_id = extract_ainode_ident(&tokens[2])?;
            if !tokens[3].is_kw("USING") || !tokens[4].is_kw("URI") {
                return Err(syntax_err(
                    "expected `USING URI '<uri>'` in CREATE MODEL statement",
                ));
            }
            let uri = extract_ainode_string(&tokens[5])?;
            if tokens.len() > 6 {
                return Err(syntax_err("unexpected trailing tokens in CREATE MODEL"));
            }
            Ok(Some(AINodeStatement::CreateModel { model_id, uri }))
        }
        // `DROP MODEL <model_id>`
        (Some("DROP"), Some("MODEL"), _) => {
            if tokens.len() != 3 {
                return Err(syntax_err("expected `DROP MODEL <model_id>`"));
            }
            let model_id = extract_ainode_ident(&tokens[2])?;
            Ok(Some(AINodeStatement::DropModel { model_id }))
        }
        // `SHOW MODELS [DETAILS] [<model_id>]`
        (Some("SHOW"), Some("MODELS"), _) => match tokens.len() {
            2 => Ok(Some(AINodeStatement::ShowModels {
                model_id: None,
                details: false,
            })),
            3 => {
                if tokens[2].is_kw("DETAILS") {
                    Ok(Some(AINodeStatement::ShowModels {
                        model_id: None,
                        details: true,
                    }))
                } else {
                    Ok(Some(AINodeStatement::ShowModels {
                        model_id: Some(extract_ainode_ident(&tokens[2])?),
                        details: false,
                    }))
                }
            }
            4 => {
                if tokens[2].is_kw("DETAILS") {
                    Ok(Some(AINodeStatement::ShowModels {
                        model_id: Some(extract_ainode_ident(&tokens[3])?),
                        details: true,
                    }))
                } else if tokens[3].is_kw("DETAILS") {
                    Ok(Some(AINodeStatement::ShowModels {
                        model_id: Some(extract_ainode_ident(&tokens[2])?),
                        details: true,
                    }))
                } else {
                    Err(syntax_err("expected `SHOW MODELS [DETAILS] [<model_id>]`"))
                }
            }
            _ => Err(syntax_err("expected `SHOW MODELS [DETAILS] [<model_id>]`")),
        },
        // `LOAD MODEL <model_id> TO DEVICES '<d1>'[, '<d2>', ...]`
        (Some("LOAD"), Some("MODEL"), _) => {
            if tokens.len() < 6 || !tokens[3].is_kw("TO") || !tokens[4].is_kw("DEVICES") {
                return Err(syntax_err(
                    "expected `LOAD MODEL <model_id> TO DEVICES '<device_id>'[, ...]`",
                ));
            }
            let model_id = extract_ainode_ident(&tokens[2])?;
            let device_ids = parse_device_id_list(&tokens[5..])?;
            Ok(Some(AINodeStatement::LoadModel {
                model_id,
                device_ids,
            }))
        }
        // `UNLOAD MODEL <model_id> FROM DEVICES '<d1>'[, '<d2>', ...]`
        (Some("UNLOAD"), Some("MODEL"), _) => {
            if tokens.len() < 6 || !tokens[3].is_kw("FROM") || !tokens[4].is_kw("DEVICES") {
                return Err(syntax_err(
                    "expected `UNLOAD MODEL <model_id> FROM DEVICES '<device_id>'[, ...]`",
                ));
            }
            let model_id = extract_ainode_ident(&tokens[2])?;
            let device_ids = parse_device_id_list(&tokens[5..])?;
            Ok(Some(AINodeStatement::UnloadModel {
                model_id,
                device_ids,
            }))
        }
        // `SHOW LOADED MODELS ['<d1>'[, '<d2>', ...]]`
        (Some("SHOW"), Some("LOADED"), Some("MODELS")) => {
            if tokens.len() == 3 {
                return Ok(Some(AINodeStatement::ShowLoadedModels {
                    device_ids: Vec::new(),
                }));
            }
            let start = if tokens.len() >= 5
                && (tokens[3].is_kw("ON") || tokens[3].is_kw("FROM") || tokens[3].is_kw("TO"))
                && tokens[4].is_kw("DEVICES")
            {
                5
            } else {
                3
            };
            let device_ids = parse_device_id_list(&tokens[start..])?;
            Ok(Some(AINodeStatement::ShowLoadedModels { device_ids }))
        }
        _ => Ok(None),
    }
}

fn extract_ainode_ident(tok: &Token) -> Result<String> {
    match tok {
        Token::Word(w) | Token::QuotedIdent(w) | Token::SingleQuoted(w) | Token::Number(w) => {
            Ok(w.clone())
        }
        _ => Err(syntax_err(format!(
            "expected identifier, found '{}'",
            format_token(tok)
        ))),
    }
}

fn extract_ainode_string(tok: &Token) -> Result<String> {
    match tok {
        Token::SingleQuoted(s) | Token::QuotedIdent(s) => Ok(s.clone()),
        _ => Err(syntax_err(format!(
            "expected string literal, found '{}'",
            format_token(tok)
        ))),
    }
}

fn parse_device_id_list(tokens: &[Token]) -> Result<Vec<String>> {
    if tokens.is_empty() {
        return Err(syntax_err("expected at least one device id"));
    }
    let mut out = Vec::new();
    let mut expect_value = true;
    for tok in tokens {
        if expect_value {
            let raw = match tok {
                Token::SingleQuoted(s)
                | Token::QuotedIdent(s)
                | Token::Word(s)
                | Token::Number(s) => s.as_str(),
                _ => {
                    return Err(syntax_err(format!(
                        "expected device id literal, found '{}'",
                        format_token(tok)
                    )));
                }
            };
            for part in raw.split(',') {
                let d = part.trim();
                if !d.is_empty() {
                    out.push(d.to_string());
                }
            }
            expect_value = false;
        } else if matches!(tok, Token::Comma) {
            expect_value = true;
        } else {
            return Err(syntax_err(format!(
                "expected ',' between device ids, found '{}'",
                format_token(tok)
            )));
        }
    }
    if expect_value || out.is_empty() {
        return Err(syntax_err("device id list cannot be empty or end with ','"));
    }
    Ok(out)
}

fn syntax_err(msg: impl Into<String>) -> IoTDBError {
    IoTDBError::status(TSStatusCode::SqlParseError, msg)
}
