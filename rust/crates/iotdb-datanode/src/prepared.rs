// Ported from:
// - iotdb-client/service-rpc/src/main/java/org/apache/iotdb/rpc/stmt/PreparedParameterSerde.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/execution/config/session/PreparedStatementHelper.java
//! Server-side `PreparedStatement` AST parameter binding and binary parameter codec.

use std::ops::ControlFlow;

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_sql::{parse_sql, PreparedLiteral, Statement};
use sqlparser::ast::{
    Delete, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, Insert,
    JoinConstraint, JoinOperator, Query, SelectItem, SetExpr, Statement as SpStatement,
    TableFactor, TableWithJoins, UnaryOperator, Value,
};
use tsfile::enums::TSDataType;
use tsfile::utils::io::{read_i32_slice, read_i64_slice, read_u8_slice};

/// Validates a SQL template for `PREPARE` / `prepareStatement` and returns its positional `?`
/// placeholder count by walking the parsed AST (never counting `?` inside string literals).
pub fn prepare_sql_template(sql: &str) -> Result<usize> {
    let mut stmt = parse_sql(sql)?;
    if matches!(
        stmt,
        Statement::Prepare { .. }
            | Statement::ExecutePrepared { .. }
            | Statement::ExecuteImmediate { .. }
            | Statement::DeallocatePrepare { .. }
    ) {
        return Err(IoTDBError::status(
            TSStatusCode::SemanticError,
            "cannot PREPARE a PREPARE/EXECUTE/DEALLOCATE statement",
        ));
    }
    let mut count = 0usize;
    visit_statement_exprs_mut(&mut stmt, |expr| {
        if is_positional_placeholder(expr) {
            count += 1;
        }
        ControlFlow::<IoTDBError>::Continue(())
    })?;
    Ok(count)
}

/// Safely binds typed [`PreparedLiteral`] parameters into the parsed SQL AST, replacing `?`
/// [`Value::Placeholder`] nodes with typed AST literal expressions (immune to SQL injection).
pub fn bind_prepared_sql(sql: &str, params: &[PreparedLiteral]) -> Result<String> {
    let mut stmt = parse_sql(sql)?;
    let mut idx = 0usize;
    visit_statement_exprs_mut(&mut stmt, |expr| {
        if is_positional_placeholder(expr) {
            let Some(val) = params.get(idx) else {
                return ControlFlow::Break(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!(
                        "insufficient parameters for prepared statement: provided {}, expected more",
                        params.len()
                    ),
                ));
            };
            match literal_to_ast_expr(val) {
                Ok(bound) => {
                    *expr = bound;
                    idx += 1;
                }
                Err(e) => return ControlFlow::Break(e),
            }
        }
        ControlFlow::Continue(())
    })?;

    if idx != params.len() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!(
                "parameter count mismatch: prepared statement expects {idx}, got {}",
                params.len()
            ),
        ));
    }

    render_bound_statement(&stmt, sql)
}

fn is_positional_placeholder(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Value(v) if matches!(&v.value, Value::Placeholder(p) if p == "?")
    )
}

fn visit_statement_exprs_mut<F>(stmt: &mut Statement, mut f: F) -> Result<()>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    let flow = match stmt {
        Statement::Query(q) => walk_query_mut(q, &mut f),
        Statement::Insert(ins) => walk_insert_mut(ins, &mut f),
        Statement::Update(sp) | Statement::SqlParser(sp) => walk_sp_stmt_mut(sp, &mut f),
        Statement::Delete(del) => walk_delete_mut(del, &mut f),
        Statement::Explain { statement, .. } => return visit_statement_exprs_mut(statement, f),
        _ => ControlFlow::Continue(()),
    };
    match flow {
        ControlFlow::Continue(()) => Ok(()),
        ControlFlow::Break(err) => Err(err),
    }
}

fn walk_sp_stmt_mut<F>(stmt: &mut SpStatement, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    match stmt {
        SpStatement::Query(q) => walk_query_mut(q, f),
        SpStatement::Insert(ins) => walk_insert_mut(ins, f),
        SpStatement::Delete(del) => walk_delete_mut(del, f),
        SpStatement::Update {
            table,
            assignments,
            from,
            selection,
            ..
        } => {
            walk_table_with_joins_mut(table, f)?;
            for a in assignments {
                walk_expr_mut(&mut a.value, f)?;
            }
            if let Some(from_kind) = from {
                let tables = match from_kind {
                    sqlparser::ast::UpdateTableFromKind::BeforeSet(t)
                    | sqlparser::ast::UpdateTableFromKind::AfterSet(t) => t,
                };
                for t in tables {
                    walk_table_with_joins_mut(t, f)?;
                }
            }
            if let Some(sel) = selection {
                walk_expr_mut(sel, f)?;
            }
            ControlFlow::Continue(())
        }
        _ => ControlFlow::Continue(()),
    }
}

fn walk_insert_mut<F>(ins: &mut Insert, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    if let Some(src) = &mut ins.source {
        walk_query_mut(src, f)?;
    }
    ControlFlow::Continue(())
}

fn walk_delete_mut<F>(del: &mut Delete, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    let from_tables = match &mut del.from {
        sqlparser::ast::FromTable::WithFromKeyword(t)
        | sqlparser::ast::FromTable::WithoutKeyword(t) => t,
    };
    for t in from_tables {
        walk_table_with_joins_mut(t, f)?;
    }
    if let Some(sel) = &mut del.selection {
        walk_expr_mut(sel, f)?;
    }
    ControlFlow::Continue(())
}

fn walk_query_mut<F>(q: &mut Query, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    if let Some(with) = &mut q.with {
        for cte in &mut with.cte_tables {
            walk_query_mut(&mut cte.query, f)?;
        }
    }
    walk_set_expr_mut(&mut q.body, f)?;
    if let Some(order_by) = &mut q.order_by {
        if let sqlparser::ast::OrderByKind::Expressions(exprs) = &mut order_by.kind {
            for ob in exprs {
                walk_expr_mut(&mut ob.expr, f)?;
            }
        }
    }
    if let Some(limit) = &mut q.limit {
        walk_expr_mut(limit, f)?;
    }
    if let Some(offset) = &mut q.offset {
        walk_expr_mut(&mut offset.value, f)?;
    }
    ControlFlow::Continue(())
}

fn walk_set_expr_mut<F>(set_expr: &mut SetExpr, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    match set_expr {
        SetExpr::Select(sel) => {
            for item in &mut sel.projection {
                match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        walk_expr_mut(e, f)?;
                    }
                    _ => {}
                }
            }
            for twj in &mut sel.from {
                walk_table_with_joins_mut(twj, f)?;
            }
            if let Some(pred) = &mut sel.selection {
                walk_expr_mut(pred, f)?;
            }
            if let GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
                for e in exprs {
                    walk_expr_mut(e, f)?;
                }
            }
            if let Some(having) = &mut sel.having {
                walk_expr_mut(having, f)?;
            }
            ControlFlow::Continue(())
        }
        SetExpr::Query(sub) => walk_query_mut(sub, f),
        SetExpr::SetOperation { left, right, .. } => {
            walk_set_expr_mut(left, f)?;
            walk_set_expr_mut(right, f)
        }
        SetExpr::Values(vals) => {
            for row in &mut vals.rows {
                for expr in row {
                    walk_expr_mut(expr, f)?;
                }
            }
            ControlFlow::Continue(())
        }
        _ => ControlFlow::Continue(()),
    }
}

fn walk_table_with_joins_mut<F>(twj: &mut TableWithJoins, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    walk_table_factor_mut(&mut twj.relation, f)?;
    for j in &mut twj.joins {
        walk_table_factor_mut(&mut j.relation, f)?;
        match &mut j.join_operator {
            JoinOperator::Join(JoinConstraint::On(e))
            | JoinOperator::Inner(JoinConstraint::On(e))
            | JoinOperator::Left(JoinConstraint::On(e))
            | JoinOperator::LeftOuter(JoinConstraint::On(e))
            | JoinOperator::Right(JoinConstraint::On(e))
            | JoinOperator::RightOuter(JoinConstraint::On(e))
            | JoinOperator::FullOuter(JoinConstraint::On(e))
            | JoinOperator::Semi(JoinConstraint::On(e))
            | JoinOperator::LeftSemi(JoinConstraint::On(e))
            | JoinOperator::RightSemi(JoinConstraint::On(e))
            | JoinOperator::Anti(JoinConstraint::On(e))
            | JoinOperator::LeftAnti(JoinConstraint::On(e))
            | JoinOperator::RightAnti(JoinConstraint::On(e)) => {
                walk_expr_mut(e, f)?;
            }
            _ => {}
        }
    }
    ControlFlow::Continue(())
}

fn walk_table_factor_mut<F>(tf: &mut TableFactor, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    match tf {
        TableFactor::Derived { subquery, .. } => walk_query_mut(subquery, f),
        TableFactor::NestedJoin {
            table_with_joins, ..
        } => walk_table_with_joins_mut(table_with_joins, f),
        _ => ControlFlow::Continue(()),
    }
}

fn walk_expr_mut<F>(expr: &mut Expr, f: &mut F) -> ControlFlow<IoTDBError>
where
    F: FnMut(&mut Expr) -> ControlFlow<IoTDBError>,
{
    f(expr)?;
    match expr {
        Expr::BinaryOp { left, right, .. } => {
            walk_expr_mut(left, f)?;
            walk_expr_mut(right, f)
        }
        Expr::UnaryOp { expr: inner, .. }
        | Expr::Nested(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsNotFalse(inner)
        | Expr::Cast { expr: inner, .. } => walk_expr_mut(inner, f),
        Expr::Between {
            expr: target,
            low,
            high,
            ..
        } => {
            walk_expr_mut(target, f)?;
            walk_expr_mut(low, f)?;
            walk_expr_mut(high, f)
        }
        Expr::InList {
            expr: target, list, ..
        } => {
            walk_expr_mut(target, f)?;
            for item in list {
                walk_expr_mut(item, f)?;
            }
            ControlFlow::Continue(())
        }
        Expr::InSubquery {
            expr: target,
            subquery,
            ..
        } => {
            walk_expr_mut(target, f)?;
            walk_query_mut(subquery, f)
        }
        Expr::Subquery(q) | Expr::Exists { subquery: q, .. } => walk_query_mut(q, f),
        Expr::Like {
            expr: target,
            pattern,
            ..
        }
        | Expr::ILike {
            expr: target,
            pattern,
            ..
        } => {
            walk_expr_mut(target, f)?;
            walk_expr_mut(pattern, f)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
        } => {
            if let Some(op) = operand {
                walk_expr_mut(op, f)?;
            }
            for cw in conditions {
                walk_expr_mut(&mut cw.condition, f)?;
                walk_expr_mut(&mut cw.result, f)?;
            }
            if let Some(el) = else_result {
                walk_expr_mut(el, f)?;
            }
            ControlFlow::Continue(())
        }
        Expr::Function(func) => {
            if let FunctionArguments::List(arg_list) = &mut func.args {
                for arg in &mut arg_list.args {
                    let arg_expr = match arg {
                        FunctionArg::Named { arg, .. }
                        | FunctionArg::ExprNamed { arg, .. }
                        | FunctionArg::Unnamed(arg) => arg,
                    };
                    if let FunctionArgExpr::Expr(e) = arg_expr {
                        walk_expr_mut(e, f)?;
                    }
                }
            }
            if let Some(filter) = &mut func.filter {
                walk_expr_mut(filter, f)?;
            }
            ControlFlow::Continue(())
        }
        Expr::Tuple(items) => {
            for item in items {
                walk_expr_mut(item, f)?;
            }
            ControlFlow::Continue(())
        }
        _ => ControlFlow::Continue(()),
    }
}

fn literal_to_ast_expr(lit: &PreparedLiteral) -> Result<Expr> {
    match lit {
        PreparedLiteral::Null => Ok(Expr::Value(Value::Null.into())),
        PreparedLiteral::Bool(b) => Ok(Expr::Value(Value::Boolean(*b).into())),
        PreparedLiteral::Int64(v) => {
            if *v < 0 {
                Ok(Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: Box::new(Expr::Value(
                        Value::Number(v.unsigned_abs().to_string(), false).into(),
                    )),
                })
            } else {
                Ok(Expr::Value(Value::Number(v.to_string(), false).into()))
            }
        }
        PreparedLiteral::Float64(v) => {
            if !v.is_finite() {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!("non-finite float parameter {v} is not allowed"),
                ));
            }
            if v.is_sign_negative() {
                Ok(Expr::UnaryOp {
                    op: UnaryOperator::Minus,
                    expr: Box::new(Expr::Value(
                        Value::Number(v.abs().to_string(), false).into(),
                    )),
                })
            } else {
                Ok(Expr::Value(Value::Number(v.to_string(), false).into()))
            }
        }
        PreparedLiteral::String(s) => Ok(Expr::Value(Value::SingleQuotedString(s.clone()).into())),
        PreparedLiteral::Blob(bytes) => Ok(Expr::Value(
            Value::HexStringLiteral(bytes_to_hex(bytes)).into(),
        )),
    }
}

fn render_bound_statement(stmt: &Statement, original_sql: &str) -> Result<String> {
    match stmt {
        Statement::Query(q) => Ok(q.to_string()),
        Statement::Insert(ins) => Ok(ins.to_string()),
        Statement::Update(sp) => Ok(sp.to_string()),
        Statement::Delete(del) => Ok(del.to_string()),
        Statement::SqlParser(sp) => Ok(sp.to_string()),
        Statement::Explain { analyze, statement } => {
            let inner = render_bound_statement(statement, original_sql)?;
            if *analyze {
                Ok(format!("EXPLAIN ANALYZE {inner}"))
            } else {
                Ok(format!("EXPLAIN {inner}"))
            }
        }
        _ => Ok(original_sql.to_string()),
    }
}

fn bytes_to_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0F) as usize] as char);
    }
    out
}

/// Serializes typed parameters into the Java `PreparedParameterSerde` binary wire format.
pub fn encode_prepared_parameters(params: &[PreparedLiteral]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + params.len() * 12);
    out.extend_from_slice(&(params.len() as i32).to_be_bytes());
    for p in params {
        match p {
            PreparedLiteral::Null => out.push(TSDataType::Unknown.serialize()),
            PreparedLiteral::Bool(b) => {
                out.push(TSDataType::Boolean.serialize());
                out.push(u8::from(*b));
            }
            PreparedLiteral::Int64(v) => {
                out.push(TSDataType::Int64.serialize());
                out.extend_from_slice(&v.to_be_bytes());
            }
            PreparedLiteral::Float64(v) => {
                out.push(TSDataType::Double.serialize());
                out.extend_from_slice(&v.to_bits().to_be_bytes());
            }
            PreparedLiteral::String(s) => {
                out.push(TSDataType::String.serialize());
                out.extend_from_slice(&(s.len() as i32).to_be_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            PreparedLiteral::Blob(b) => {
                out.push(TSDataType::Blob.serialize());
                out.extend_from_slice(&(b.len() as i32).to_be_bytes());
                out.extend_from_slice(b);
            }
        }
    }
    out
}

/// Deserializes Java `PreparedParameterSerde` binary parameters (`TSExecutePreparedReq.parameters`).
pub fn decode_prepared_parameters(buf: &[u8]) -> Result<Vec<PreparedLiteral>> {
    if buf.is_empty() {
        return Ok(Vec::new());
    }
    let mut cur = buf;
    let count = read_i32_slice(&mut cur).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid prepared parameters header: {e}"),
        )
    })?;
    if count < 0 || (count as usize) > cur.len() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid prepared parameter count {count}"),
        ));
    }
    let mut out = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let tag = read_u8_slice(&mut cur).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("truncated prepared parameter type tag: {e}"),
            )
        })?;
        let dt = TSDataType::deserialize(tag).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown prepared parameter TSDataType tag {tag}"),
            )
        })?;
        let lit = match dt {
            TSDataType::Unknown => PreparedLiteral::Null,
            TSDataType::Boolean => PreparedLiteral::Bool(read_u8_slice(&mut cur)? != 0),
            TSDataType::Int32 | TSDataType::Date => {
                PreparedLiteral::Int64(read_i32_slice(&mut cur)? as i64)
            }
            TSDataType::Int64 | TSDataType::Timestamp => {
                PreparedLiteral::Int64(read_i64_slice(&mut cur)?)
            }
            TSDataType::Float => {
                let bits = read_i32_slice(&mut cur)? as u32;
                PreparedLiteral::Float64(f32::from_bits(bits) as f64)
            }
            TSDataType::Double => {
                let bits = read_i64_slice(&mut cur)? as u64;
                PreparedLiteral::Float64(f64::from_bits(bits))
            }
            TSDataType::Text | TSDataType::String => {
                let len = read_i32_slice(&mut cur)?;
                if len == -1 {
                    PreparedLiteral::Null
                } else if len < 0 || (len as usize) > cur.len() {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid string length {len} in prepared parameters"),
                    ));
                } else {
                    let bytes = &cur[..len as usize];
                    cur = &cur[len as usize..];
                    let s = String::from_utf8(bytes.to_vec()).map_err(|e| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid UTF-8 string parameter: {e}"),
                        )
                    })?;
                    PreparedLiteral::String(s)
                }
            }
            TSDataType::Blob | TSDataType::Object => {
                let len = read_i32_slice(&mut cur)?;
                if len == -1 {
                    PreparedLiteral::Null
                } else if len < 0 || (len as usize) > cur.len() {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid blob length {len} in prepared parameters"),
                    ));
                } else {
                    let bytes = cur[..len as usize].to_vec();
                    cur = &cur[len as usize..];
                    PreparedLiteral::Blob(bytes)
                }
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported prepared parameter type {other:?}"),
                ));
            }
        };
        out.push(lit);
    }
    Ok(out)
}
