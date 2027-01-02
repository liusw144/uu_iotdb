// Ported from:
// - iotdb-core/antlr/src/main/antlr4/org/apache/iotdb/db/qp/sql/IoTDBSqlParser.g4
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/parser/ASTVisitor.java

use iotdb_common::{IoTDBError, Result, TSStatusCode};

use super::ast::{
    AlignedMeasurementDef, TreeAlterTimeseriesOp, TreeLiteral, TreeSelectItem, TreeSelectStatement,
    TreeStatement,
};
use super::lexer::{tokenize, Token, TokenKind};

/// Parses a single Apache IoTDB 2.0.12 tree-model SQL statement.
pub fn parse_tree_sql(sql: &str) -> Result<TreeStatement> {
    let trimmed = sql.trim_start_matches('\u{feff}').trim();
    if trimmed.is_empty() {
        return Err(IoTDBError::status(
            TSStatusCode::SqlParseError,
            "empty SQL statement",
        ));
    }
    let tokens = tokenize(trimmed)?;
    let mut parser = TreeParser::new(tokens);
    let stmt = parser.parse_statement()?;
    // Consume optional trailing semicolons.
    while parser.eat(&TokenKind::Semi) {}
    if !parser.at_eof() {
        return Err(parser.err(format!(
            "unexpected trailing token '{}'",
            parser.peek().text()
        )));
    }
    Ok(stmt)
}

struct TreeParser {
    tokens: Vec<Token>,
    pos: usize,
}

impl TreeParser {
    fn new(tokens: Vec<Token>) -> Self {
        Self { tokens, pos: 0 }
    }

    fn peek(&self) -> &Token {
        self.tokens
            .get(self.pos)
            .unwrap_or_else(|| self.tokens.last().unwrap())
    }

    fn peek_n(&self, offset: usize) -> &Token {
        self.tokens
            .get(self.pos + offset)
            .unwrap_or_else(|| self.tokens.last().unwrap())
    }

    fn at_eof(&self) -> bool {
        matches!(self.peek().kind, TokenKind::Eof)
    }

    fn advance(&mut self) -> Token {
        let tok = self.peek().clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    fn eat(&mut self, kind: &TokenKind) -> bool {
        if &self.peek().kind == kind {
            self.advance();
            true
        } else {
            false
        }
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek().is_keyword(kw) {
            self.advance();
            true
        } else {
            false
        }
    }

    fn expect(&mut self, kind: &TokenKind, msg: &str) -> Result<()> {
        if self.eat(kind) {
            Ok(())
        } else {
            Err(self.err(format!("expected {msg}, found '{}'", self.peek().text())))
        }
    }

    fn expect_kw(&mut self, kw: &str) -> Result<()> {
        if self.eat_kw(kw) {
            Ok(())
        } else {
            Err(self.err(format!(
                "expected keyword '{kw}', found '{}'",
                self.peek().text()
            )))
        }
    }

    fn err(&self, msg: impl Into<String>) -> IoTDBError {
        IoTDBError::status(
            TSStatusCode::SqlParseError,
            format!("{} at offset {}", msg.into(), self.peek().pos),
        )
    }

    fn parse_statement(&mut self) -> Result<TreeStatement> {
        let first = match &self.peek().kind {
            TokenKind::Word(w) => w.to_ascii_uppercase(),
            _ => {
                return Err(self.err(format!(
                    "expected SQL statement keyword, found '{}'",
                    self.peek().text()
                )))
            }
        };

        match first.as_str() {
            "CREATE" => self.parse_create(),
            "DELETE" => self.parse_delete(),
            "DROP" => self.parse_drop(),
            "ALTER" => self.parse_alter(),
            "INSERT" => self.parse_insert(),
            "SELECT" => self.parse_select(),
            "SHOW" => self.parse_show(),
            "COUNT" => self.parse_count(),
            "SET" => self.parse_set(),
            "UNSET" => self.parse_unset(),
            "FLUSH" => self.parse_flush(),
            "EXPLAIN" => self.parse_explain(),
            "GRANT" | "REVOKE" | "LIST" | "START" | "STOP" | "LOAD" | "REMOVE" | "ACTIVATE"
            | "DEACTIVATE" | "CLEAR" | "MERGE" | "KILL" | "USE" | "MIGRATE" | "RECONSTRUCT"
            | "EXTEND" | "VERIFY" | "IMPORT" | "EXPORT" | "RENAME" | "UPDATE" | "UNLOAD"
            | "RELOAD" | "SETTLE" | "DEALLOCATE" | "ADD" | "PREPARE" | "EXECUTE" => {
                let verb = self.advance().text().to_ascii_uppercase();
                let rest = self.collect_balanced_until_eof()?;
                Ok(TreeStatement::AdminCommand { verb, rest })
            }
            _ => Err(self.err(format!(
                "unsupported tree SQL statement starting with '{first}'"
            ))),
        }
    }

    fn parse_create(&mut self) -> Result<TreeStatement> {
        self.expect_kw("CREATE")?;
        if self.eat_kw("DATABASE") || self.eat_kw("STORAGE") {
            if self.peek().is_keyword("GROUP") {
                self.advance();
            }
            let if_not_exists = self.eat_if_not_exists()?;
            let path = self.parse_path()?;
            let mut props = Vec::new();
            if self.eat_kw("WITH") {
                props = self.parse_kv_pairs_or_paren()?;
            }
            return Ok(TreeStatement::CreateDatabase {
                path,
                if_not_exists,
                props,
            });
        }
        if self.eat_kw("ALIGNED") {
            self.expect_kw("TIMESERIES")?;
            return self.parse_create_aligned_timeseries();
        }
        if self.eat_kw("TIMESERIES") {
            if self.peek().is_keyword("OF") || self.peek().is_keyword("USING") {
                let rest = self.collect_balanced_until_eof()?;
                return Ok(TreeStatement::AdminCommand {
                    verb: "CREATE TIMESERIES".to_string(),
                    rest,
                });
            }
            return self.parse_create_timeseries();
        }
        if self.peek().is_keyword("FUNCTION")
            || self.peek().is_keyword("TRIGGER")
            || self.peek().is_keyword("STATELESS")
            || self.peek().is_keyword("STATEFUL")
            || self.peek().is_keyword("PIPE")
            || self.peek().is_keyword("PIPEPLUGIN")
            || self.peek().is_keyword("TOPIC")
            || self.peek().is_keyword("SUBSCRIPTION")
            || self.peek().is_keyword("USER")
            || self.peek().is_keyword("ROLE")
            || self.peek().is_keyword("DEVICE")
            || self.peek().is_keyword("SCHEMA")
            || self.peek().is_keyword("TEMPLATE")
            || self.peek().is_keyword("CQ")
            || self.peek().is_keyword("CONTINUOUS")
            || self.peek().is_keyword("VIEW")
            || self.peek().is_keyword("LOGICAL")
            || self.peek().is_keyword("MODEL")
            || self.peek().is_keyword("TABLE")
            || self.peek().is_keyword("OR")
            || self.peek().is_keyword("TEMPORARY")
            || self.peek().is_keyword("EXTERNAL")
            || self.peek().is_keyword("INDEX")
            || self.peek().is_keyword("SHOW")
        {
            let rest = self.collect_balanced_until_eof()?;
            return Ok(TreeStatement::AdminCommand {
                verb: "CREATE".to_string(),
                rest,
            });
        }
        Err(self.err(format!(
            "unexpected target after CREATE: '{}'",
            self.peek().text()
        )))
    }

    fn parse_create_timeseries(&mut self) -> Result<TreeStatement> {
        let path = self.parse_path()?;
        // Optional alias: `root.sg.d1.s1(alias_name)`
        let alias = if self.eat(&TokenKind::LParen) {
            let a = self.parse_ident_or_string()?;
            self.expect(&TokenKind::RParen, "')' after alias")?;
            Some(a)
        } else {
            None
        };

        let mut data_type = String::new();
        let mut encoding = None;
        let mut compressor = None;
        let mut props = Vec::new();
        let mut tags = Vec::new();
        let mut attributes = Vec::new();

        if self.eat_kw("WITH") {
            let kvs = self.parse_kv_list()?;
            for (k, v) in kvs {
                match k.to_ascii_uppercase().as_str() {
                    "DATATYPE" => data_type = v.to_ascii_uppercase(),
                    "ENCODING" => encoding = Some(v.to_ascii_uppercase()),
                    "COMPRESSOR" | "COMPRESSION" => compressor = Some(v.to_ascii_uppercase()),
                    _ => props.push((k, v)),
                }
            }
        } else if !self.at_eof()
            && !self.peek().is_keyword("TAGS")
            && !self.peek().is_keyword("ATTRIBUTES")
            && !matches!(self.peek().kind, TokenKind::Semi)
        {
            // Shorthand: `CREATE TIMESERIES root.sg.d1.s1 INT32 ENCODING=PLAIN COMPRESSOR=SNAPPY`
            data_type = self.parse_ident_or_string()?.to_ascii_uppercase();
            while !self.at_eof()
                && !self.peek().is_keyword("TAGS")
                && !self.peek().is_keyword("ATTRIBUTES")
                && !matches!(self.peek().kind, TokenKind::Semi)
            {
                let _ = self.eat(&TokenKind::Comma);
                if self.peek().is_keyword("TAGS")
                    || self.peek().is_keyword("ATTRIBUTES")
                    || matches!(self.peek().kind, TokenKind::Semi | TokenKind::Eof)
                {
                    break;
                }
                let k = self.parse_ident_or_string()?;
                if self.eat(&TokenKind::Eq) {
                    let v = self.parse_value_as_string()?;
                    match k.to_ascii_uppercase().as_str() {
                        "DATATYPE" => data_type = v.to_ascii_uppercase(),
                        "ENCODING" => encoding = Some(v.to_ascii_uppercase()),
                        "COMPRESSOR" | "COMPRESSION" => compressor = Some(v.to_ascii_uppercase()),
                        _ => props.push((k, v)),
                    }
                } else {
                    props.push((k, String::new()));
                }
            }
        }

        loop {
            if self.eat_kw("TAGS") {
                tags = self.parse_paren_kv_list()?;
            } else if self.eat_kw("ATTRIBUTES") {
                attributes = self.parse_paren_kv_list()?;
            } else {
                break;
            }
        }

        if data_type.is_empty() {
            return Err(self.err("CREATE TIMESERIES missing DATATYPE"));
        }

        Ok(TreeStatement::CreateTimeseries {
            path,
            alias,
            data_type,
            encoding,
            compressor,
            props,
            tags,
            attributes,
        })
    }

    fn parse_create_aligned_timeseries(&mut self) -> Result<TreeStatement> {
        let device_path = self.parse_path()?;
        self.expect(&TokenKind::LParen, "'(' for aligned measurements")?;
        let mut measurements = Vec::new();
        loop {
            let name = self.parse_ident_or_string()?;
            let alias = if self.eat(&TokenKind::LParen) {
                let a = self.parse_ident_or_string()?;
                self.expect(&TokenKind::RParen, "')' after alias")?;
                Some(a)
            } else {
                None
            };
            let mut data_type = String::new();
            let mut encoding = None;
            let mut compressor = None;
            let mut tags = Vec::new();
            let mut attributes = Vec::new();

            if self.eat_kw("WITH") {
                // Rare variant `s1 WITH DATATYPE=...`
                while !matches!(
                    self.peek().kind,
                    TokenKind::Comma | TokenKind::RParen | TokenKind::Eof
                ) {
                    let k = self.parse_ident_or_string()?;
                    self.expect(&TokenKind::Eq, "'='")?;
                    let v = self.parse_value_as_string()?;
                    match k.to_ascii_uppercase().as_str() {
                        "DATATYPE" => data_type = v.to_ascii_uppercase(),
                        "ENCODING" => encoding = Some(v.to_ascii_uppercase()),
                        "COMPRESSOR" | "COMPRESSION" => compressor = Some(v.to_ascii_uppercase()),
                        _ => {}
                    }
                }
            } else {
                data_type = self.parse_ident_or_string()?.to_ascii_uppercase();
                while !matches!(
                    self.peek().kind,
                    TokenKind::Comma | TokenKind::RParen | TokenKind::Eof
                ) {
                    if self.eat_kw("TAGS") {
                        tags = self.parse_paren_kv_list()?;
                        continue;
                    }
                    if self.eat_kw("ATTRIBUTES") {
                        attributes = self.parse_paren_kv_list()?;
                        continue;
                    }
                    let k = self.parse_ident_or_string()?;
                    if self.eat(&TokenKind::Eq) {
                        let v = self.parse_value_as_string()?;
                        match k.to_ascii_uppercase().as_str() {
                            "DATATYPE" => data_type = v.to_ascii_uppercase(),
                            "ENCODING" => encoding = Some(v.to_ascii_uppercase()),
                            "COMPRESSOR" | "COMPRESSION" => {
                                compressor = Some(v.to_ascii_uppercase())
                            }
                            _ => {}
                        }
                    }
                }
            }

            if data_type.is_empty() {
                return Err(self.err("aligned measurement missing data type"));
            }
            measurements.push(AlignedMeasurementDef {
                name,
                alias,
                data_type,
                encoding,
                compressor,
                tags,
                attributes,
            });
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, "')' closing aligned measurements")?;
        Ok(TreeStatement::CreateAlignedTimeseries {
            device_path,
            measurements,
        })
    }

    fn parse_delete(&mut self) -> Result<TreeStatement> {
        self.expect_kw("DELETE")?;
        if self.eat_kw("DATABASE") || self.eat_kw("STORAGE") {
            if self.peek().is_keyword("GROUP") {
                self.advance();
            }
            let patterns = self.parse_path_list()?;
            return Ok(TreeStatement::DeleteDatabase { patterns });
        }
        if self.eat_kw("TIMESERIES") {
            let patterns = self.parse_path_list()?;
            return Ok(TreeStatement::DeleteTimeseries { patterns });
        }
        if self.eat_kw("FROM") {
            let paths = self.parse_path_list()?;
            let where_clause = if self.eat_kw("WHERE") {
                Some(self.collect_balanced_until_eof()?)
            } else {
                None
            };
            return Ok(TreeStatement::DeleteData {
                paths,
                where_clause,
            });
        }
        if self.peek().is_keyword("VIEW") || self.peek().is_keyword("LOGICAL") {
            let rest = self.collect_balanced_until_eof()?;
            return Ok(TreeStatement::AdminCommand {
                verb: "DELETE".to_string(),
                rest,
            });
        }
        Err(self.err(format!(
            "unexpected target after DELETE: '{}'",
            self.peek().text()
        )))
    }

    fn parse_drop(&mut self) -> Result<TreeStatement> {
        self.expect_kw("DROP")?;
        if self.eat_kw("DATABASE") {
            let _ = self.eat_if_exists();
            if self.at_eof() || matches!(self.peek().kind, TokenKind::Semi) {
                return Ok(TreeStatement::DeleteDatabase { patterns: vec![] });
            }
            let patterns = self.parse_path_list()?;
            return Ok(TreeStatement::DeleteDatabase { patterns });
        }
        let rest = self.collect_balanced_until_eof()?;
        Ok(TreeStatement::AdminCommand {
            verb: "DROP".to_string(),
            rest,
        })
    }

    fn parse_alter(&mut self) -> Result<TreeStatement> {
        self.expect_kw("ALTER")?;
        if self.eat_kw("TIMESERIES") {
            let _ = self.eat_if_exists();
            let path = self.parse_path()?;
            let op = if self.eat_kw("RENAME") {
                let old_key = self.parse_ident_or_string()?;
                self.expect_kw("TO")?;
                let new_key = self.parse_ident_or_string()?;
                TreeAlterTimeseriesOp::Rename { old_key, new_key }
            } else if self.eat_kw("SET") {
                let _ = self.eat_kw("STORAGE_PROPERTIES");
                TreeAlterTimeseriesOp::Set(self.parse_kv_list()?)
            } else if self.eat_kw("DROP") {
                let mut keys = Vec::new();
                loop {
                    keys.push(self.parse_ident_or_string()?);
                    if !self.eat(&TokenKind::Comma) {
                        break;
                    }
                }
                TreeAlterTimeseriesOp::Drop(keys)
            } else if self.eat_kw("ADD") {
                if self.eat_kw("TAGS") {
                    TreeAlterTimeseriesOp::AddTags(self.parse_kv_list()?)
                } else if self.eat_kw("ATTRIBUTES") {
                    TreeAlterTimeseriesOp::AddAttributes(self.parse_kv_list()?)
                } else {
                    return Err(self.err("expected TAGS or ATTRIBUTES after ADD"));
                }
            } else if self.eat_kw("UPSERT") {
                let mut alias = None;
                let mut tags = Vec::new();
                let mut attributes = Vec::new();
                while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                    if self.eat_kw("ALIAS") {
                        self.expect(&TokenKind::Eq, "'=' after ALIAS")?;
                        alias = Some(self.parse_ident_or_string()?);
                    } else if self.eat_kw("TAGS") {
                        tags = self.parse_paren_kv_list()?;
                    } else if self.eat_kw("ATTRIBUTES") {
                        attributes = self.parse_paren_kv_list()?;
                    } else {
                        break;
                    }
                }
                TreeAlterTimeseriesOp::Upsert {
                    alias,
                    tags,
                    attributes,
                }
            } else {
                return Err(self.err(format!(
                    "unexpected ALTER TIMESERIES action '{}'",
                    self.peek().text()
                )));
            };
            return Ok(TreeStatement::AlterTimeseries { path, op });
        }
        let rest = self.collect_balanced_until_eof()?;
        Ok(TreeStatement::AdminCommand {
            verb: "ALTER".to_string(),
            rest,
        })
    }

    fn parse_insert(&mut self) -> Result<TreeStatement> {
        self.expect_kw("INSERT")?;
        self.expect_kw("INTO")?;
        let device_path = self.parse_path()?;
        self.expect(&TokenKind::LParen, "'(' for column list")?;
        let mut columns = Vec::new();
        loop {
            columns.push(self.parse_ident_or_string()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        self.expect(&TokenKind::RParen, "')' after column list")?;
        let is_aligned = self.eat_kw("ALIGNED");
        if self.eat_kw("VALUES") || self.eat_kw("VALUE") {
            let mut rows = Vec::new();
            loop {
                self.expect(&TokenKind::LParen, "'(' starting value tuple")?;
                let mut row = Vec::new();
                if !matches!(self.peek().kind, TokenKind::RParen) {
                    loop {
                        row.push(self.parse_literal()?);
                        if !self.eat(&TokenKind::Comma) {
                            break;
                        }
                    }
                }
                self.expect(&TokenKind::RParen, "')' closing value tuple")?;
                rows.push(row);
                if !self.eat(&TokenKind::Comma) {
                    break;
                }
            }
            Ok(TreeStatement::Insert {
                device_path,
                is_aligned,
                columns,
                rows,
            })
        } else {
            Err(self.err("expected VALUES in INSERT INTO statement"))
        }
    }

    fn parse_select(&mut self) -> Result<TreeStatement> {
        self.expect_kw("SELECT")?;
        let mut stmt = TreeSelectStatement::default();
        if self.eat_kw("LAST") {
            stmt.is_last = true;
        }

        // Parse select items up to INTO / FROM.
        let mut item_tokens = Vec::new();
        let mut depth = 0usize;
        while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
            if depth == 0 && (self.peek().is_keyword("FROM") || self.peek().is_keyword("INTO")) {
                break;
            }
            if depth == 0 && matches!(self.peek().kind, TokenKind::Comma) {
                self.advance();
                if !item_tokens.is_empty() {
                    stmt.select_items.push(build_select_item(&item_tokens));
                    item_tokens.clear();
                }
                continue;
            }
            let tok = self.advance();
            update_depth(&tok.kind, &mut depth)?;
            item_tokens.push(tok);
        }
        if depth != 0 {
            return Err(self.err("unbalanced parentheses/brackets in SELECT list"));
        }
        if !item_tokens.is_empty() {
            stmt.select_items.push(build_select_item(&item_tokens));
        }
        if stmt.select_items.is_empty() {
            return Err(self.err("SELECT list cannot be empty"));
        }

        // Optional `INTO ...` before `FROM` (IoTDB supports `SELECT ... INTO ... FROM ...` or `SELECT ... FROM ... INTO ...`).
        if self.eat_kw("INTO") {
            stmt.into_clause = Some(self.collect_until_top_keywords(&["FROM"])?);
        }

        if self.eat_kw("FROM") {
            stmt.from_paths = self.parse_path_list()?;
        } else {
            return Err(self.err("expected FROM clause in tree-model SELECT"));
        }

        // Parse remaining optional clauses in any valid order.
        let clause_stops = [
            "WHERE", "GROUP", "HAVING", "FILL", "ORDER", "LIMIT", "OFFSET", "SLIMIT", "SOFFSET",
            "ALIGN", "DISABLE", "INTO",
        ];
        while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
            if self.eat_kw("WHERE") {
                stmt.where_clause = Some(self.collect_until_top_keywords(&clause_stops)?);
            } else if self.eat_kw("GROUP") {
                self.expect_kw("BY")?;
                stmt.group_by = Some(self.collect_until_top_keywords(&clause_stops)?);
            } else if self.eat_kw("HAVING") {
                stmt.having = Some(self.collect_until_top_keywords(&clause_stops)?);
            } else if self.eat_kw("FILL") {
                stmt.fill = Some(self.collect_until_top_keywords(&clause_stops)?);
            } else if self.eat_kw("ORDER") {
                self.expect_kw("BY")?;
                stmt.order_by = Some(self.collect_until_top_keywords(&clause_stops)?);
            } else if self.eat_kw("LIMIT") {
                stmt.limit = Some(self.parse_i64()?);
            } else if self.eat_kw("OFFSET") {
                stmt.offset = Some(self.parse_i64()?);
            } else if self.eat_kw("SLIMIT") {
                stmt.slimit = Some(self.parse_i64()?);
            } else if self.eat_kw("SOFFSET") {
                stmt.soffset = Some(self.parse_i64()?);
            } else if self.eat_kw("ALIGN") {
                self.expect_kw("BY")?;
                if self.eat_kw("DEVICE") {
                    stmt.align_by_device = true;
                } else if self.eat_kw("TIME") {
                    stmt.align_by_device = false;
                } else {
                    return Err(self.err("expected DEVICE or TIME after ALIGN BY"));
                }
            } else if self.eat_kw("DISABLE") {
                self.expect_kw("ALIGN")?;
                stmt.disable_align = true;
            } else if self.eat_kw("INTO") {
                stmt.into_clause = Some(self.collect_until_top_keywords(&clause_stops)?);
            } else {
                return Err(self.err(format!(
                    "unexpected token '{}' in SELECT statement",
                    self.peek().text()
                )));
            }
        }

        Ok(TreeStatement::Select(stmt))
    }

    fn parse_show(&mut self) -> Result<TreeStatement> {
        self.expect_kw("SHOW")?;
        if self.eat_kw("VERSION") {
            return Ok(TreeStatement::ShowVersion);
        }
        if self.eat_kw("DATABASES") || self.eat_kw("STORAGE") {
            if self.peek().is_keyword("GROUP") {
                self.advance();
            }
            let detailed = self.eat_kw("DETAILS");
            let pattern = if !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                Some(self.parse_path()?)
            } else {
                None
            };
            return Ok(TreeStatement::ShowDatabases { pattern, detailed });
        }
        let latest = self.eat_kw("LATEST");
        if self.eat_kw("TIMESERIES") {
            let pattern = if !self.at_eof()
                && !matches!(self.peek().kind, TokenKind::Semi)
                && !self.peek().is_keyword("WHERE")
                && !self.peek().is_keyword("LIMIT")
                && !self.peek().is_keyword("OFFSET")
            {
                Some(self.parse_path()?)
            } else {
                None
            };
            let mut where_clause = None;
            let mut limit = None;
            let mut offset = None;
            while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                if self.eat_kw("WHERE") {
                    where_clause = Some(self.collect_until_top_keywords(&["LIMIT", "OFFSET"])?);
                } else if self.eat_kw("LIMIT") {
                    limit = Some(self.parse_i64()?);
                } else if self.eat_kw("OFFSET") {
                    offset = Some(self.parse_i64()?);
                } else {
                    break;
                }
            }
            return Ok(TreeStatement::ShowTimeseries {
                pattern,
                latest,
                where_clause,
                limit,
                offset,
            });
        }
        if self.eat_kw("DEVICES") {
            let pattern = if !self.at_eof()
                && !matches!(self.peek().kind, TokenKind::Semi)
                && !self.peek().is_keyword("WITH")
                && !self.peek().is_keyword("WHERE")
                && !self.peek().is_keyword("LIMIT")
                && !self.peek().is_keyword("OFFSET")
            {
                Some(self.parse_path()?)
            } else {
                None
            };
            let mut with_database = false;
            let mut where_clause = None;
            let mut limit = None;
            let mut offset = None;
            while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                if self.eat_kw("WITH") {
                    let _ = self.eat_kw("DATABASE") || self.eat_kw("STORAGE");
                    let _ = self.eat_kw("GROUP");
                    with_database = true;
                } else if self.eat_kw("WHERE") {
                    where_clause = Some(self.collect_until_top_keywords(&["LIMIT", "OFFSET"])?);
                } else if self.eat_kw("LIMIT") {
                    limit = Some(self.parse_i64()?);
                } else if self.eat_kw("OFFSET") {
                    offset = Some(self.parse_i64()?);
                } else {
                    break;
                }
            }
            return Ok(TreeStatement::ShowDevices {
                pattern,
                with_database,
                where_clause,
                limit,
                offset,
            });
        }
        if self.eat_kw("CHILD") {
            if self.eat_kw("PATHS") {
                let pattern = if !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                    Some(self.parse_path()?)
                } else {
                    None
                };
                return Ok(TreeStatement::ShowChildPaths { pattern });
            }
            if self.eat_kw("NODES") {
                let pattern = if !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                    Some(self.parse_path()?)
                } else {
                    None
                };
                return Ok(TreeStatement::ShowChildNodes { pattern });
            }
        }
        if let TokenKind::Word(w) = &self.peek().kind {
            let kind = w.to_ascii_uppercase();
            self.advance();
            let rest = self.collect_balanced_until_eof()?;
            return Ok(TreeStatement::ShowGeneric { kind, rest });
        }
        Err(self.err("expected target after SHOW"))
    }

    fn parse_count(&mut self) -> Result<TreeStatement> {
        self.expect_kw("COUNT")?;
        if self.eat_kw("DATABASES") || self.eat_kw("STORAGE") {
            let _ = self.eat_kw("GROUP");
            let pattern = if !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                Some(self.parse_path()?)
            } else {
                None
            };
            return Ok(TreeStatement::CountDatabases { pattern });
        }
        if self.eat_kw("TIMESERIES") {
            let pattern = if !self.at_eof()
                && !matches!(self.peek().kind, TokenKind::Semi)
                && !self.peek().is_keyword("WHERE")
                && !self.peek().is_keyword("GROUP")
            {
                Some(self.parse_path()?)
            } else {
                None
            };
            let mut where_clause = None;
            let mut group_by_level = None;
            while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
                if self.eat_kw("WHERE") {
                    where_clause = Some(self.collect_until_top_keywords(&["GROUP"])?);
                } else if self.eat_kw("GROUP") {
                    self.expect_kw("BY")?;
                    self.expect_kw("LEVEL")?;
                    self.expect(&TokenKind::Eq, "'='")?;
                    group_by_level = Some(self.parse_i64()? as usize);
                } else {
                    break;
                }
            }
            return Ok(TreeStatement::CountTimeseries {
                pattern,
                group_by_level,
                where_clause,
            });
        }
        if self.eat_kw("DEVICES") {
            let pattern = if !self.at_eof()
                && !matches!(self.peek().kind, TokenKind::Semi)
                && !self.peek().is_keyword("WHERE")
            {
                Some(self.parse_path()?)
            } else {
                None
            };
            if self.eat_kw("WHERE") {
                let _ = self.collect_balanced_until_eof()?;
            }
            return Ok(TreeStatement::CountDevices { pattern });
        }
        if self.eat_kw("NODES") {
            let pattern = self.parse_path()?;
            self.expect_kw("LEVEL")?;
            self.expect(&TokenKind::Eq, "'='")?;
            let level = self.parse_i64()? as usize;
            return Ok(TreeStatement::CountNodes { pattern, level });
        }
        let rest = self.collect_balanced_until_eof()?;
        Ok(TreeStatement::ShowGeneric {
            kind: "COUNT".to_string(),
            rest,
        })
    }

    fn parse_set(&mut self) -> Result<TreeStatement> {
        self.expect_kw("SET")?;
        if self.eat_kw("STORAGE") {
            self.expect_kw("GROUP")?;
            self.expect_kw("TO")?;
            let path = self.parse_path()?;
            return Ok(TreeStatement::CreateDatabase {
                path,
                if_not_exists: false,
                props: Vec::new(),
            });
        }
        if self.eat_kw("TTL") {
            self.expect_kw("TO")?;
            let path = self.parse_path()?;
            let ttl = self.parse_value_as_string()?;
            return Ok(TreeStatement::SetTtl { path, ttl });
        }
        let rest = self.collect_balanced_until_eof()?;
        Ok(TreeStatement::AdminCommand {
            verb: "SET".to_string(),
            rest,
        })
    }

    fn parse_unset(&mut self) -> Result<TreeStatement> {
        self.expect_kw("UNSET")?;
        if self.eat_kw("TTL") {
            let _ = self.eat_kw("TO") || self.eat_kw("FROM");
            let path = self.parse_path()?;
            return Ok(TreeStatement::UnsetTtl { path });
        }
        let rest = self.collect_balanced_until_eof()?;
        Ok(TreeStatement::AdminCommand {
            verb: "UNSET".to_string(),
            rest,
        })
    }

    fn parse_flush(&mut self) -> Result<TreeStatement> {
        self.expect_kw("FLUSH")?;
        let mut paths = Vec::new();
        let mut on_cluster = None;
        while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
            if self.eat_kw("ON") {
                if self.eat_kw("CLUSTER") {
                    on_cluster = Some(true);
                } else if self.eat_kw("LOCAL") {
                    on_cluster = Some(false);
                }
                break;
            }
            if self.peek().is_keyword("TRUE") || self.peek().is_keyword("FALSE") {
                self.advance();
                let _ = self.eat(&TokenKind::Comma);
                continue;
            }
            paths.push(self.parse_path()?);
            let _ = self.eat(&TokenKind::Comma);
        }
        Ok(TreeStatement::Flush { paths, on_cluster })
    }

    fn parse_explain(&mut self) -> Result<TreeStatement> {
        self.expect_kw("EXPLAIN")?;
        let analyze = self.eat_kw("ANALYZE");
        let _ = self.eat_kw("VERBOSE");
        let inner = self.parse_statement()?;
        Ok(TreeStatement::Explain {
            analyze,
            inner: Box::new(inner),
        })
    }

    fn eat_if_not_exists(&mut self) -> Result<bool> {
        if self.eat_kw("IF") {
            self.expect_kw("NOT")?;
            self.expect_kw("EXISTS")?;
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn eat_if_exists(&mut self) -> bool {
        if self.peek().is_keyword("IF") && self.peek_n(1).is_keyword("EXISTS") {
            self.advance();
            self.advance();
            true
        } else {
            false
        }
    }

    /// Parses a tree path such as `root.sg.d1.s1`, ``root.`a.b`.001.*``, `root.**`.
    fn parse_path(&mut self) -> Result<String> {
        let mut out = String::new();
        let first = self.parse_path_segment()?;
        out.push_str(&first);
        while self.eat(&TokenKind::Dot) {
            out.push('.');
            let seg = self.parse_path_segment()?;
            out.push_str(&seg);
        }
        Ok(out)
    }

    fn parse_path_segment(&mut self) -> Result<String> {
        let mut seg = match &self.peek().kind {
            TokenKind::Word(w) => {
                let s = w.clone();
                self.advance();
                s
            }
            TokenKind::BacktickIdent(b) => {
                let s = format!("`{b}`");
                self.advance();
                s
            }
            TokenKind::Number(n) => {
                let s = n.clone();
                self.advance();
                s
            }
            TokenKind::Star => {
                self.advance();
                "*".to_string()
            }
            TokenKind::DoubleStar => {
                self.advance();
                "**".to_string()
            }
            _ => {
                return Err(self.err(format!(
                    "expected path segment, found '{}'",
                    self.peek().text()
                )))
            }
        };
        // Support inline glob segments like `s*` or `*temp*` (adjacent without dot).
        while matches!(self.peek().kind, TokenKind::Star | TokenKind::Word(_))
            && (seg.ends_with('*') || matches!(self.peek().kind, TokenKind::Star))
        {
            // Only glue if immediately adjacent in source offset? Keep safe: only glue `*` or word right after `*`.
            if matches!(self.peek().kind, TokenKind::Star) {
                self.advance();
                seg.push('*');
            } else if seg.ends_with('*') {
                // Only glue if not a SQL clause keyword.
                let next_txt = self.peek().text();
                let upper = next_txt.to_ascii_uppercase();
                if matches!(
                    upper.as_str(),
                    "FROM"
                        | "WHERE"
                        | "WITH"
                        | "AS"
                        | "GROUP"
                        | "ORDER"
                        | "LIMIT"
                        | "OFFSET"
                        | "SLIMIT"
                        | "SOFFSET"
                        | "FILL"
                        | "ALIGN"
                        | "HAVING"
                        | "INTO"
                        | "LEVEL"
                        | "TAGS"
                        | "ATTRIBUTES"
                ) {
                    break;
                }
                self.advance();
                seg.push_str(&next_txt);
            } else {
                break;
            }
        }
        Ok(seg)
    }

    fn parse_path_list(&mut self) -> Result<Vec<String>> {
        let mut out = Vec::new();
        loop {
            out.push(self.parse_path()?);
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(out)
    }

    fn parse_ident_or_string(&mut self) -> Result<String> {
        match &self.peek().kind {
            TokenKind::Word(w) => {
                let s = w.clone();
                self.advance();
                Ok(s)
            }
            TokenKind::BacktickIdent(b) => {
                let s = b.clone();
                self.advance();
                Ok(s)
            }
            TokenKind::SingleQuoted(s) | TokenKind::DoubleQuoted(s) => {
                let s = s.clone();
                self.advance();
                Ok(s)
            }
            TokenKind::Number(n) => {
                let s = n.clone();
                self.advance();
                Ok(s)
            }
            _ => Err(self.err(format!(
                "expected identifier or string, found '{}'",
                self.peek().text()
            ))),
        }
    }

    fn parse_value_as_string(&mut self) -> Result<String> {
        if self.eat(&TokenKind::Minus) {
            let v = self.parse_ident_or_string()?;
            return Ok(format!("-{v}"));
        }
        self.parse_ident_or_string()
    }

    fn parse_kv_list(&mut self) -> Result<Vec<(String, String)>> {
        let mut out = Vec::new();
        loop {
            let k = self.parse_ident_or_string()?;
            self.expect(&TokenKind::Eq, "'='")?;
            let v = self.parse_value_as_string()?;
            out.push((k, v));
            if !self.eat(&TokenKind::Comma) {
                break;
            }
        }
        Ok(out)
    }

    fn parse_paren_kv_list(&mut self) -> Result<Vec<(String, String)>> {
        self.expect(&TokenKind::LParen, "'('")?;
        let mut out = Vec::new();
        if !matches!(self.peek().kind, TokenKind::RParen) {
            out = self.parse_kv_list()?;
        }
        self.expect(&TokenKind::RParen, "')'")?;
        Ok(out)
    }

    fn parse_kv_pairs_or_paren(&mut self) -> Result<Vec<(String, String)>> {
        if matches!(self.peek().kind, TokenKind::LParen) {
            self.parse_paren_kv_list()
        } else {
            self.parse_kv_list()
        }
    }

    fn parse_literal(&mut self) -> Result<TreeLiteral> {
        if self.eat_kw("NULL") {
            return Ok(TreeLiteral::Null);
        }
        if self.eat_kw("TRUE") {
            return Ok(TreeLiteral::Bool(true));
        }
        if self.eat_kw("FALSE") {
            return Ok(TreeLiteral::Bool(false));
        }
        if self.eat(&TokenKind::Minus) {
            return match &self.peek().kind {
                TokenKind::Number(n) => {
                    let s = format!("-{n}");
                    self.advance();
                    if let Ok(i) = s.parse::<i64>() {
                        Ok(TreeLiteral::Int(i))
                    } else if let Ok(f) = s.parse::<f64>() {
                        Ok(TreeLiteral::Float(f))
                    } else {
                        Ok(TreeLiteral::Raw(s))
                    }
                }
                _ => {
                    let t = self.advance().text();
                    Ok(TreeLiteral::Raw(format!("-{t}")))
                }
            };
        }
        if self.eat(&TokenKind::Plus) {
            return self.parse_literal();
        }
        match &self.peek().kind {
            TokenKind::SingleQuoted(s) | TokenKind::DoubleQuoted(s) => {
                let s = s.clone();
                self.advance();
                Ok(TreeLiteral::String(s))
            }
            TokenKind::Number(n) => {
                let s = n.clone();
                self.advance();
                // Handle ISO date/time literals like `2020-01-01T00:00:00` if followed by `-`.
                if matches!(self.peek().kind, TokenKind::Minus) {
                    let mut raw = s;
                    while !matches!(
                        self.peek().kind,
                        TokenKind::Comma | TokenKind::RParen | TokenKind::Eof
                    ) {
                        raw.push_str(&self.advance().text());
                    }
                    return Ok(TreeLiteral::Raw(raw));
                }
                if let Ok(i) = s.parse::<i64>() {
                    Ok(TreeLiteral::Int(i))
                } else if let Ok(f) = s.parse::<f64>() {
                    Ok(TreeLiteral::Float(f))
                } else {
                    Ok(TreeLiteral::Raw(s))
                }
            }
            TokenKind::Word(_) => {
                // Function call like `now()` or `X'0102'` or `NaN` or `Infinity`.
                let mut raw = self.advance().text();
                if self.eat(&TokenKind::LParen) {
                    raw.push('(');
                    let mut depth = 1usize;
                    while !self.at_eof() && depth > 0 {
                        let tok = self.advance();
                        match tok.kind {
                            TokenKind::LParen => depth += 1,
                            TokenKind::RParen => depth -= 1,
                            _ => {}
                        }
                        raw.push_str(&tok.text());
                    }
                } else if matches!(
                    self.peek().kind,
                    TokenKind::SingleQuoted(_) | TokenKind::DoubleQuoted(_)
                ) {
                    // Blob literal `X'CAFE'`
                    raw.push_str(&self.advance().text());
                }
                Ok(TreeLiteral::Raw(raw))
            }
            _ => Err(self.err(format!(
                "expected literal value, found '{}'",
                self.peek().text()
            ))),
        }
    }

    fn parse_i64(&mut self) -> Result<i64> {
        let neg = self.eat(&TokenKind::Minus);
        match &self.peek().kind {
            TokenKind::Number(n) => {
                let val: i64 = n
                    .parse()
                    .map_err(|_| self.err(format!("invalid integer '{n}'")))?;
                self.advance();
                Ok(if neg { -val } else { val })
            }
            _ => Err(self.err(format!("expected integer, found '{}'", self.peek().text()))),
        }
    }

    fn collect_until_top_keywords(&mut self, stop_kws: &[&str]) -> Result<String> {
        let mut parts: Vec<String> = Vec::new();
        let mut prev_allows_unary_minus = true;
        let mut depth = 0usize;
        while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
            if depth == 0 && stop_kws.iter().any(|kw| self.peek().is_keyword(kw)) {
                break;
            }
            let tok = self.advance();
            update_depth(&tok.kind, &mut depth)?;
            if prev_allows_unary_minus && matches!(tok.kind, TokenKind::Minus) {
                if let TokenKind::Number(_) = &self.peek().kind {
                    let num_tok = self.advance();
                    parts.push(format!("-{}", num_tok.text()));
                    prev_allows_unary_minus = false;
                    continue;
                }
            }
            prev_allows_unary_minus = token_allows_unary_minus(&tok.kind);
            parts.push(tok.text());
        }
        if depth != 0 {
            return Err(self.err("unbalanced parentheses/brackets in clause"));
        }
        Ok(parts.join(" "))
    }

    fn collect_balanced_until_eof(&mut self) -> Result<String> {
        let mut parts: Vec<String> = Vec::new();
        let mut prev_allows_unary_minus = true;
        let mut depth = 0usize;
        while !self.at_eof() && !matches!(self.peek().kind, TokenKind::Semi) {
            let tok = self.advance();
            update_depth(&tok.kind, &mut depth)?;
            if prev_allows_unary_minus && matches!(tok.kind, TokenKind::Minus) {
                if let TokenKind::Number(_) = &self.peek().kind {
                    let num_tok = self.advance();
                    parts.push(format!("-{}", num_tok.text()));
                    prev_allows_unary_minus = false;
                    continue;
                }
            }
            prev_allows_unary_minus = token_allows_unary_minus(&tok.kind);
            parts.push(tok.text());
        }
        if depth != 0 {
            return Err(self.err("unbalanced parentheses/brackets in statement"));
        }
        Ok(parts.join(" "))
    }
}

fn token_allows_unary_minus(kind: &TokenKind) -> bool {
    match kind {
        TokenKind::Eq
        | TokenKind::EqEq
        | TokenKind::Neq
        | TokenKind::Lt
        | TokenKind::Le
        | TokenKind::Gt
        | TokenKind::Ge
        | TokenKind::LParen
        | TokenKind::LBracket
        | TokenKind::Comma
        | TokenKind::Plus
        | TokenKind::Minus
        | TokenKind::Star
        | TokenKind::Slash
        | TokenKind::Percent
        | TokenKind::AndAnd
        | TokenKind::OrOr => true,
        TokenKind::Word(w) => {
            w.eq_ignore_ascii_case("AND")
                || w.eq_ignore_ascii_case("OR")
                || w.eq_ignore_ascii_case("NOT")
                || w.eq_ignore_ascii_case("BETWEEN")
                || w.eq_ignore_ascii_case("KEEP")
        }
        _ => false,
    }
}

fn update_depth(kind: &TokenKind, depth: &mut usize) -> Result<()> {
    match kind {
        TokenKind::LParen | TokenKind::LBracket | TokenKind::LBrace => *depth += 1,
        TokenKind::RParen | TokenKind::RBracket | TokenKind::RBrace => {
            if *depth == 0 {
                return Err(IoTDBError::status(
                    TSStatusCode::SqlParseError,
                    "unmatched closing parenthesis/bracket",
                ));
            }
            *depth -= 1;
        }
        _ => {}
    }
    Ok(())
}

fn build_select_item(tokens: &[Token]) -> TreeSelectItem {
    // Check for top-level `AS <alias>` at the end.
    let mut depth = 0usize;
    let mut as_idx = None;
    for (i, tok) in tokens.iter().enumerate() {
        match tok.kind {
            TokenKind::LParen | TokenKind::LBracket | TokenKind::LBrace => depth += 1,
            TokenKind::RParen | TokenKind::RBracket | TokenKind::RBrace => {
                depth = depth.saturating_sub(1);
            }
            _ if depth == 0 && tok.is_keyword("AS") => {
                as_idx = Some(i);
            }
            _ => {}
        }
    }
    if let Some(idx) = as_idx {
        if idx + 1 < tokens.len() {
            let expr = tokens[..idx]
                .iter()
                .map(Token::text)
                .collect::<Vec<_>>()
                .join(" ");
            let alias = tokens[idx + 1..]
                .iter()
                .map(Token::text)
                .collect::<Vec<_>>()
                .join(" ");
            return TreeSelectItem {
                expr,
                alias: Some(alias),
            };
        }
    }
    TreeSelectItem {
        expr: tokens.iter().map(Token::text).collect::<Vec<_>>().join(" "),
        alias: None,
    }
}
