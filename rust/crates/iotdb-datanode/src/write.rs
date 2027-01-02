// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/ClientRPCServiceImpl.java#insertTablet
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/schema/TableHeaderSchemaValidator.java
// - iotdb-client/session/src/main/java/org/apache/iotdb/session/util/SessionUtils.java#getValueBuffer

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use iotdb_plan_serde::{
    InsertTabletNode, RelationalInsertTabletNode, TsTableColumnCategory, WritePlanNode,
};
use iotdb_plugin_host::TriggerEvent;
use iotdb_thrift::client::TsInsertTabletReq;
use sqlparser::ast::{Expr, Insert, SetExpr, UnaryOperator, Value as SqlValue};
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::io::{read_i32_slice, read_i64_slice, read_u8_slice};
use tsfile::utils::Binary;

use crate::catalog::{normalize_ident, Catalog, ColumnCategory, ColumnSchema, TableMeta};
use crate::session::ClientSession;
use crate::storage_engine::StorageEngine;

/// One column of incoming table-model write data.
#[derive(Debug, Clone)]
pub struct IncomingColumn {
    pub name: String,
    pub data_type: TSDataType,
    pub category: ColumnCategory,
    pub values: Vec<Option<TsValue>>,
}

/// Write a batch of table-model rows into `Catalog` (schema evolution + devices/attributes)
/// and `StorageEngine` (`DataRegion` WAL + MemTable + TsFile flush).
pub fn write_table_batch(
    database: &str,
    table: &str,
    times: Vec<i64>,
    mut columns: Vec<IncomingColumn>,
    catalog: &Catalog,
    storage: &StorageEngine,
) -> Result<()> {
    storage.check_writable()?;
    let db_name = normalize_ident(database);
    storage.check_database_space_quota(&db_name)?;
    let tbl_name = normalize_ident(table);
    let db_meta = catalog.get_database(&db_name).ok_or_else(|| {
        IoTDBError::status(
            TSStatusCode::DatabaseNotExist,
            format!("Database {db_name} doesn't exist"),
        )
    })?;

    let row_count = times.len();
    if row_count == 0 {
        return Ok(());
    }

    // 1. Validate / auto-create table and evolve missing columns.
    let table_meta = match catalog.get_table(&db_name, &tbl_name) {
        None => {
            let schemas: Vec<ColumnSchema> = columns
                .iter()
                .map(|c| ColumnSchema {
                    name: normalize_ident(&c.name),
                    data_type: c.data_type,
                    category: c.category,
                    comment: None,
                })
                .collect();
            catalog.create_table(&db_name, &tbl_name, schemas, BTreeMap::new(), None, true)?
        }
        Some(mut existing) => {
            for col in &mut columns {
                let col_norm = normalize_ident(&col.name);
                if let Some(existing_col) = existing.column(&col_norm) {
                    if !is_compatible_type(existing_col.data_type, col.data_type) {
                        return Err(IoTDBError::status(
                            TSStatusCode::MetadataError,
                            format!(
                                "data type is not consistent for column '{col_norm}': expected {:?}, got {:?}",
                                existing_col.data_type, col.data_type
                            ),
                        ));
                    }
                    col.category = existing_col.category;
                    // Align value variants to existing column type if needed (e.g. TEXT <-> STRING)
                    if col.data_type != existing_col.data_type {
                        col.values = coerce_column_values(&col.values, existing_col.data_type)?;
                        col.data_type = existing_col.data_type;
                    }
                } else {
                    let new_col = ColumnSchema {
                        name: col_norm,
                        data_type: col.data_type,
                        category: col.category,
                        comment: None,
                    };
                    if let Some(updated) =
                        catalog.alter_table_add_column(&db_name, &tbl_name, new_col, false, true)?
                    {
                        existing = updated;
                    }
                }
            }
            existing
        }
    };

    // 2. Upsert device entries (TAG tuple -> DeviceID + ATTRIBUTE values).
    upsert_devices_for_batch(&table_meta, row_count, &columns, catalog)?;

    // 3. Build RelationalInsertTabletNode and write into DataRegion.
    let mut schemas = Vec::with_capacity(columns.len());
    let mut categories = Vec::with_capacity(columns.len());
    let mut col_values = Vec::with_capacity(columns.len());
    for col in columns {
        if col.category == ColumnCategory::Time {
            continue;
        }
        schemas.push(MeasurementSchema::new(
            normalize_ident(&col.name),
            col.data_type,
            default_table_encoding(col.data_type),
            default_table_compression(col.data_type),
            None,
        ));
        categories.push(match col.category {
            ColumnCategory::Tag => TsTableColumnCategory::Tag,
            ColumnCategory::Attribute => TsTableColumnCategory::Attribute,
            ColumnCategory::Time => TsTableColumnCategory::Time,
            ColumnCategory::Field => TsTableColumnCategory::Field,
        });
        col_values.push(col.values);
    }

    if !schemas.is_empty() {
        let trigger_capture = storage.triggers.has_triggers().then(|| {
            let names: Vec<String> = schemas.iter().map(|s| s.measurement_name.clone()).collect();
            (names, times.clone(), col_values.clone())
        });
        if let Some((ref names, ref ts_ref, ref cols_ref)) = trigger_capture {
            storage.triggers.fire_table_write(
                TriggerEvent::BeforeInsert,
                &db_name,
                &tbl_name,
                names,
                ts_ref,
                cols_ref,
            )?;
        }
        let node = RelationalInsertTabletNode {
            inner: InsertTabletNode {
                plan_node_id: "0".to_string(),
                search_index: 0,
                device_path: tbl_name.clone(),
                schemas,
                times,
                columns: col_values,
                is_aligned: true,
            },
            column_categories: categories,
        };
        let region = storage.get_or_open_region(&db_meta)?;
        iotdb_storage::DataRegion::write_with_group_commit(
            &region,
            &WritePlanNode::RelationalInsertTablet(node),
        )?;
        let _ = storage.maybe_auto_flush_throttled();
        if let Some((ref names, ref ts_ref, ref cols_ref)) = trigger_capture {
            storage.triggers.fire_table_write(
                TriggerEvent::AfterInsert,
                &db_name,
                &tbl_name,
                names,
                ts_ref,
                cols_ref,
            )?;
        }
    }

    Ok(())
}

/// Decode and execute a table-model `insertTablet` Thrift RPC request (`SessionUtils.getValueBuffer`).
pub fn handle_insert_tablet_rpc(
    req: &TsInsertTabletReq,
    session: &ClientSession,
    catalog: &Catalog,
    storage: &StorageEngine,
) -> Result<()> {
    let row_count = req.size.max(0) as usize;
    if row_count == 0 {
        return Ok(());
    }

    // Resolve database and table name.
    let (db_name, tbl_name) = if let Some((db, tbl)) = req.prefix_path.split_once('.') {
        (normalize_ident(db), normalize_ident(tbl))
    } else {
        let db = session.database.as_deref().ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::SemanticError,
                "database is not set on session for insertTablet",
            )
        })?;
        (normalize_ident(db), normalize_ident(&req.prefix_path))
    };

    // Decode timestamps (row_count * 8 bytes BE).
    let mut ts_cursor: &[u8] = &req.timestamps;
    let mut times = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        times.push(read_i64_slice(&mut ts_cursor)?);
    }

    let col_count = req.measurements.len();
    if req.types.len() != col_count {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!(
                "insertTablet measurements len ({col_count}) != types len ({})",
                req.types.len()
            ),
        ));
    }

    // Decode column values sequentially from req.values.
    let mut val_cursor: &[u8] = &req.values;
    let mut raw_cols: Vec<(TSDataType, Vec<Option<TsValue>>)> = Vec::with_capacity(col_count);
    for &raw_type in &req.types {
        let dt = TSDataType::deserialize(raw_type as u8).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown TSDataType code in insertTablet: {raw_type}"),
            )
        })?;
        let mut vals = Vec::with_capacity(row_count);
        match dt {
            TSDataType::Boolean => {
                for _ in 0..row_count {
                    vals.push(Some(TsValue::Boolean(read_u8_slice(&mut val_cursor)? != 0)));
                }
            }
            TSDataType::Int32 => {
                for _ in 0..row_count {
                    vals.push(Some(TsValue::Int32(read_i32_slice(&mut val_cursor)?)));
                }
            }
            TSDataType::Date => {
                for _ in 0..row_count {
                    vals.push(Some(TsValue::Date(read_i32_slice(&mut val_cursor)?)));
                }
            }
            TSDataType::Float => {
                for _ in 0..row_count {
                    let bits = read_i32_slice(&mut val_cursor)? as u32;
                    vals.push(Some(TsValue::Float(f32::from_bits(bits))));
                }
            }
            TSDataType::Int64 => {
                for _ in 0..row_count {
                    vals.push(Some(TsValue::Int64(read_i64_slice(&mut val_cursor)?)));
                }
            }
            TSDataType::Timestamp => {
                for _ in 0..row_count {
                    vals.push(Some(TsValue::Timestamp(read_i64_slice(&mut val_cursor)?)));
                }
            }
            TSDataType::Double => {
                for _ in 0..row_count {
                    let bits = read_i64_slice(&mut val_cursor)? as u64;
                    vals.push(Some(TsValue::Double(f64::from_bits(bits))));
                }
            }
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                for _ in 0..row_count {
                    let len = read_i32_slice(&mut val_cursor)?;
                    if len < 0 || val_cursor.len() < len as usize {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid binary length {len} in insertTablet"),
                        ));
                    }
                    let (head, rest) = val_cursor.split_at(len as usize);
                    val_cursor = rest;
                    let bin = Binary::new(head.to_vec());
                    let v = match dt {
                        TSDataType::String => TsValue::String(bin),
                        TSDataType::Blob | TSDataType::Object => TsValue::Blob(bin),
                        _ => TsValue::Text(bin),
                    };
                    vals.push(Some(v));
                }
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported insertTablet column type: {other:?}"),
                ));
            }
        }
        raw_cols.push((dt, vals));
    }

    // Optional trailing null bitmaps (SessionUtils.java lines 75-83).
    if !val_cursor.is_empty() {
        let bitmap_len = row_count.div_ceil(8);
        for (_, vals) in &mut raw_cols {
            if val_cursor.is_empty() {
                break;
            }
            let has_null = read_u8_slice(&mut val_cursor)? != 0;
            if has_null {
                if val_cursor.len() < bitmap_len {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        "truncated null bitmap in insertTablet",
                    ));
                }
                let (bm, rest) = val_cursor.split_at(bitmap_len);
                val_cursor = rest;
                for (row_idx, slot) in vals.iter_mut().enumerate() {
                    if (bm[row_idx / 8] & (1u8 << (row_idx % 8))) != 0 {
                        *slot = None;
                    }
                }
            }
        }
    }

    let mut incoming = Vec::with_capacity(col_count);
    for (idx, (dt, vals)) in raw_cols.into_iter().enumerate() {
        let name = normalize_ident(&req.measurements[idx]);
        let category = req
            .column_categories
            .as_ref()
            .and_then(|cats| cats.get(idx))
            .map(|&b| match b {
                0 => ColumnCategory::Tag,
                1 => ColumnCategory::Attribute,
                2 => ColumnCategory::Time,
                _ => ColumnCategory::Field,
            })
            .unwrap_or(ColumnCategory::Field);
        incoming.push(IncomingColumn {
            name,
            data_type: dt,
            category,
            values: vals,
        });
    }

    write_table_batch(&db_name, &tbl_name, times, incoming, catalog, storage)
}

/// Execute a table-model `INSERT INTO [db.]table [(cols...)] VALUES (...), (...)` SQL statement.
pub fn execute_insert_sql(
    insert: &Insert,
    session: &ClientSession,
    catalog: &Catalog,
    storage: &StorageEngine,
) -> Result<()> {
    // 1. Resolve [db.]table from ObjectName.
    let idents: Vec<String> = insert
        .table
        .to_string()
        .split('.')
        .map(|s| normalize_ident(s.trim_matches('"').trim_matches('`')))
        .collect();
    let (db_name, tbl_name) = match idents.as_slice() {
        [tbl] => {
            let db = session.database.as_deref().ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::SemanticError,
                    "database is not specified; run USE <database> first or qualify the table name",
                )
            })?;
            (normalize_ident(db), tbl.clone())
        }
        [db, tbl] => (db.clone(), tbl.clone()),
        _ => {
            return Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("invalid table target in INSERT: {}", insert.table),
            ));
        }
    };

    let existing_table = catalog.get_table(&db_name, &tbl_name);

    // 2. Determine target column names.
    let col_names: Vec<String> = if !insert.columns.is_empty() {
        insert
            .columns
            .iter()
            .map(|id| normalize_ident(&id.value))
            .collect()
    } else if let Some(ref tbl) = existing_table {
        tbl.columns.iter().map(|c| c.name.clone()).collect()
    } else {
        return Err(IoTDBError::status(
            TSStatusCode::TableNotExists,
            format!("Table '{db_name}.{tbl_name}' does not exist"),
        ));
    };

    // 3. Extract VALUES rows.
    let Some(source) = insert.source.as_ref() else {
        return Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "INSERT without VALUES source is not supported",
        ));
    };
    let SetExpr::Values(values) = source.body.as_ref() else {
        return Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            "only INSERT ... VALUES is currently supported",
        ));
    };

    let row_count = values.rows.len();
    if row_count == 0 {
        return Ok(());
    }

    let time_col_name = existing_table
        .as_ref()
        .and_then(|t| t.time_column())
        .map(|c| c.name.as_str())
        .unwrap_or("time");
    let time_pos = col_names.iter().position(|c| c == time_col_name);

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);

    let mut times = Vec::with_capacity(row_count);
    let mut col_raw: Vec<Vec<Option<LiteralVal>>> =
        vec![Vec::with_capacity(row_count); col_names.len()];

    for (row_idx, row_exprs) in values.rows.iter().enumerate() {
        if row_exprs.len() != col_names.len() {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!(
                    "INSERT row {row_idx} has {} values, expected {}",
                    row_exprs.len(),
                    col_names.len()
                ),
            ));
        }
        for (c_idx, expr) in row_exprs.iter().enumerate() {
            let lit = eval_literal_expr(expr)?;
            col_raw[c_idx].push(lit);
        }
        let ts = match time_pos {
            Some(tp) => match &col_raw[tp][row_idx] {
                Some(LiteralVal::Int(v)) => *v,
                Some(LiteralVal::Str(s)) => parse_timestamp_str(s)?,
                other => {
                    return Err(IoTDBError::status(
                        TSStatusCode::DataTypeMismatch,
                        format!("invalid timestamp value in INSERT: {other:?}"),
                    ));
                }
            },
            None => now_ms + row_idx as i64,
        };
        times.push(ts);
    }

    // 4. Convert each non-time column to typed `IncomingColumn`.
    let mut incoming = Vec::new();
    for (c_idx, cname) in col_names.iter().enumerate() {
        if Some(c_idx) == time_pos {
            continue;
        }
        let (target_dt, category) =
            if let Some(col_meta) = existing_table.as_ref().and_then(|t| t.column(cname)) {
                (col_meta.data_type, col_meta.category)
            } else {
                (infer_data_type(&col_raw[c_idx]), ColumnCategory::Field)
            };
        let typed_vals = col_raw[c_idx]
            .iter()
            .map(|opt| match opt {
                None => Ok(None),
                Some(lit) => coerce_literal_to_tsvalue(lit, target_dt).map(Some),
            })
            .collect::<Result<Vec<_>>>()?;

        incoming.push(IncomingColumn {
            name: cname.clone(),
            data_type: target_dt,
            category,
            values: typed_vals,
        });
    }

    write_table_batch(&db_name, &tbl_name, times, incoming, catalog, storage)
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn upsert_devices_for_batch(
    table_meta: &TableMeta,
    row_count: usize,
    columns: &[IncomingColumn],
    catalog: &Catalog,
) -> Result<()> {
    let tag_cols = table_meta.tag_columns();
    let attr_cols = table_meta.attribute_columns();
    if tag_cols.is_empty() && attr_cols.is_empty() {
        return Ok(());
    }

    // Map incoming column name -> index
    let col_idx_map: BTreeMap<String, usize> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| (normalize_ident(&c.name), i))
        .collect();

    // Deduplicate device upserts within the batch while preserving latest attribute values.
    let mut batch_devices: BTreeMap<Vec<Option<String>>, BTreeMap<String, Option<String>>> =
        BTreeMap::new();
    for r in 0..row_count {
        let mut tags = Vec::with_capacity(tag_cols.len());
        for tc in &tag_cols {
            let val = col_idx_map
                .get(&tc.name)
                .and_then(|&ci| columns[ci].values.get(r))
                .and_then(|v| v.as_ref())
                .map(tsvalue_to_string);
            tags.push(val);
        }
        let attrs = batch_devices.entry(tags).or_default();
        for ac in &attr_cols {
            if let Some(&ci) = col_idx_map.get(&ac.name) {
                if let Some(Some(v)) = columns[ci].values.get(r) {
                    attrs.insert(ac.name.clone(), Some(tsvalue_to_string(v)));
                }
            }
        }
    }

    for (tags, attrs) in batch_devices {
        catalog.upsert_device(&table_meta.database, &table_meta.name, tags, attrs)?;
    }
    Ok(())
}

fn tsvalue_to_string(v: &TsValue) -> String {
    match v {
        TsValue::String(b) | TsValue::Text(b) | TsValue::Blob(b) => {
            String::from_utf8_lossy(b.values()).into_owned()
        }
        TsValue::Boolean(b) => b.to_string(),
        TsValue::Int32(x) | TsValue::Date(x) => x.to_string(),
        TsValue::Int64(x) | TsValue::Timestamp(x) => x.to_string(),
        TsValue::Float(x) => x.to_string(),
        TsValue::Double(x) => x.to_string(),
    }
}

fn is_compatible_type(expected: TSDataType, actual: TSDataType) -> bool {
    if expected == actual {
        return true;
    }
    matches!(
        (expected, actual),
        (TSDataType::String, TSDataType::Text)
            | (TSDataType::Text, TSDataType::String)
            | (TSDataType::Timestamp, TSDataType::Int64)
            | (TSDataType::Int64, TSDataType::Int32)
            | (TSDataType::Double, TSDataType::Float)
    )
}

fn coerce_column_values(
    vals: &[Option<TsValue>],
    target: TSDataType,
) -> Result<Vec<Option<TsValue>>> {
    vals.iter()
        .map(|opt| match opt {
            None => Ok(None),
            Some(v) => Ok(Some(match (target, v) {
                (TSDataType::String, TsValue::Text(b)) => TsValue::String(b.clone()),
                (TSDataType::Text, TsValue::String(b)) => TsValue::Text(b.clone()),
                (TSDataType::Timestamp, TsValue::Int64(x)) => TsValue::Timestamp(*x),
                (TSDataType::Int64, TsValue::Int32(x)) => TsValue::Int64(*x as i64),
                (TSDataType::Double, TsValue::Float(x)) => TsValue::Double(*x as f64),
                (_, other) => other.clone(),
            })),
        })
        .collect()
}

#[derive(Debug, Clone)]
enum LiteralVal {
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
    Blob(Vec<u8>),
}

fn eval_literal_expr(expr: &Expr) -> Result<Option<LiteralVal>> {
    match expr {
        Expr::Value(v) => match &v.value {
            SqlValue::Null => Ok(None),
            SqlValue::Boolean(b) => Ok(Some(LiteralVal::Bool(*b))),
            SqlValue::Number(s, _) => {
                if let Ok(i) = s.parse::<i64>() {
                    Ok(Some(LiteralVal::Int(i)))
                } else if let Ok(f) = s.parse::<f64>() {
                    Ok(Some(LiteralVal::Float(f)))
                } else {
                    Err(IoTDBError::status(
                        TSStatusCode::SqlParseError,
                        format!("invalid numeric literal '{s}'"),
                    ))
                }
            }
            SqlValue::SingleQuotedString(s) | SqlValue::DoubleQuotedString(s) => {
                Ok(Some(LiteralVal::Str(s.clone())))
            }
            SqlValue::HexStringLiteral(hex) => {
                let clean = hex.trim();
                if clean.len() % 2 != 0 {
                    return Err(IoTDBError::status(
                        TSStatusCode::SqlParseError,
                        format!("hex literal X'{clean}' must have an even number of digits"),
                    ));
                }
                let mut bytes = Vec::with_capacity(clean.len() / 2);
                for i in (0..clean.len()).step_by(2) {
                    let b = u8::from_str_radix(&clean[i..i + 2], 16).map_err(|_| {
                        IoTDBError::status(
                            TSStatusCode::SqlParseError,
                            format!("invalid hex literal X'{clean}'"),
                        )
                    })?;
                    bytes.push(b);
                }
                Ok(Some(LiteralVal::Blob(bytes)))
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported INSERT literal value: {other:?}"),
            )),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => match eval_literal_expr(inner)? {
            Some(LiteralVal::Int(i)) => Ok(Some(LiteralVal::Int(-i))),
            Some(LiteralVal::Float(f)) => Ok(Some(LiteralVal::Float(-f))),
            other => Err(IoTDBError::status(
                TSStatusCode::SqlParseError,
                format!("cannot negate {other:?}"),
            )),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => eval_literal_expr(inner),
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("unsupported expression in INSERT VALUES: {other}"),
        )),
    }
}

fn infer_data_type(vals: &[Option<LiteralVal>]) -> TSDataType {
    if let Some(v) = vals.iter().flatten().next() {
        return match v {
            LiteralVal::Bool(_) => TSDataType::Boolean,
            LiteralVal::Int(_) => TSDataType::Int64,
            LiteralVal::Float(_) => TSDataType::Double,
            LiteralVal::Str(_) => TSDataType::String,
            LiteralVal::Blob(_) => TSDataType::Blob,
        };
    }
    TSDataType::String
}

fn coerce_literal_to_tsvalue(lit: &LiteralVal, target: TSDataType) -> Result<TsValue> {
    match (target, lit) {
        (TSDataType::Boolean, LiteralVal::Bool(b)) => Ok(TsValue::Boolean(*b)),
        (TSDataType::Int32, LiteralVal::Int(i)) => Ok(TsValue::Int32(*i as i32)),
        (TSDataType::Int64, LiteralVal::Int(i)) => Ok(TsValue::Int64(*i)),
        (TSDataType::Timestamp, LiteralVal::Int(i)) => Ok(TsValue::Timestamp(*i)),
        (TSDataType::Timestamp, LiteralVal::Str(s)) => {
            Ok(TsValue::Timestamp(parse_timestamp_str(s)?))
        }
        (TSDataType::Float, LiteralVal::Int(i)) => Ok(TsValue::Float(*i as f32)),
        (TSDataType::Float, LiteralVal::Float(f)) => Ok(TsValue::Float(*f as f32)),
        (TSDataType::Double, LiteralVal::Int(i)) => Ok(TsValue::Double(*i as f64)),
        (TSDataType::Double, LiteralVal::Float(f)) => Ok(TsValue::Double(*f)),
        (TSDataType::String, LiteralVal::Str(s)) => Ok(TsValue::String(Binary::from(s.as_str()))),
        (TSDataType::String, LiteralVal::Int(i)) => {
            Ok(TsValue::String(Binary::from(i.to_string().as_str())))
        }
        (TSDataType::String, LiteralVal::Float(f)) => {
            Ok(TsValue::String(Binary::from(f.to_string().as_str())))
        }
        (TSDataType::String, LiteralVal::Bool(b)) => {
            Ok(TsValue::String(Binary::from(b.to_string().as_str())))
        }
        (TSDataType::Text, LiteralVal::Str(s)) => Ok(TsValue::Text(Binary::from(s.as_str()))),
        (TSDataType::Blob | TSDataType::Object, LiteralVal::Str(s)) => {
            Ok(TsValue::Blob(Binary::from(s.as_str())))
        }
        (TSDataType::Blob | TSDataType::Object, LiteralVal::Blob(bytes)) => {
            Ok(TsValue::Blob(Binary::new(bytes.clone())))
        }
        (TSDataType::Date, LiteralVal::Int(i)) => Ok(TsValue::Date(*i as i32)),
        (TSDataType::Date, LiteralVal::Str(s)) => Ok(TsValue::Date(parse_date_str(s)?)),
        _ => Err(IoTDBError::status(
            TSStatusCode::MetadataError,
            format!("data type is not consistent: cannot coerce {lit:?} into {target:?}"),
        )),
    }
}

/// Minimal ISO-8601 timestamp parser (`YYYY-MM-DD[T| ]HH:MM:SS[.fff][Z|+HH:MM|-HH:MM]`) -> epoch ms.
fn parse_timestamp_str(s: &str) -> Result<i64> {
    if let Ok(n) = s.trim().parse::<i64>() {
        return Ok(n);
    }
    let b = s.trim().as_bytes();
    if b.len() < 19 || b[4] != b'-' || b[7] != b'-' || b[13] != b':' || b[16] != b':' {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid timestamp literal '{s}'"),
        ));
    }
    let year: i64 = s[0..4].parse().map_err(|_| bad_ts(s))?;
    let month: i64 = s[5..7].parse().map_err(|_| bad_ts(s))?;
    let day: i64 = s[8..10].parse().map_err(|_| bad_ts(s))?;
    let hour: i64 = s[11..13].parse().map_err(|_| bad_ts(s))?;
    let min: i64 = s[14..16].parse().map_err(|_| bad_ts(s))?;
    let sec: i64 = s[17..19].parse().map_err(|_| bad_ts(s))?;

    let days = days_from_civil(year, month, day);
    let mut ms = (((days * 24 + hour) * 60 + min) * 60 + sec) * 1000;

    let mut rest = &s.trim()[19..];
    if let Some(after_dot) = rest.strip_prefix('.') {
        let digits: String = after_dot
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect();
        rest = &after_dot[digits.len()..];
        let mut frac = digits.clone();
        while frac.len() < 3 {
            frac.push('0');
        }
        let millis: i64 = frac[..3].parse().unwrap_or(0);
        ms += millis;
    }
    if rest.starts_with('+') || rest.starts_with('-') {
        let sign: i64 = if rest.starts_with('+') { 1 } else { -1 };
        let tz = &rest[1..];
        let (th, tm) = if let Some((h, m)) = tz.split_once(':') {
            (h.parse::<i64>().unwrap_or(0), m.parse::<i64>().unwrap_or(0))
        } else if tz.len() >= 2 {
            (tz[..2].parse::<i64>().unwrap_or(0), 0)
        } else {
            (0, 0)
        };
        ms -= sign * (th * 60 + tm) * 60 * 1000;
    }
    Ok(ms)
}

fn parse_date_str(s: &str) -> Result<i32> {
    let parts: Vec<&str> = s.trim().split('-').collect();
    if parts.len() != 3 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid DATE literal '{s}'"),
        ));
    }
    let y: i32 = parts[0].parse().map_err(|_| bad_ts(s))?;
    let m: i32 = parts[1].parse().map_err(|_| bad_ts(s))?;
    let d: i32 = parts[2].parse().map_err(|_| bad_ts(s))?;
    Ok(y * 10000 + m * 100 + d)
}

/// Howard Hinnant's civil-to-days algorithm (days since 1970-01-01).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}

fn bad_ts(s: &str) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::IllegalParameter,
        format!("invalid timestamp/date literal '{s}'"),
    )
}

/// Default TsFile column encoding for table-model fields by data type (mirrors IoTDB defaults).
pub(crate) fn default_table_encoding(dt: TSDataType) -> TSEncoding {
    match dt {
        TSDataType::Int32 | TSDataType::Int64 => TSEncoding::Ts2Diff,
        TSDataType::Float | TSDataType::Double => TSEncoding::Gorilla,
        TSDataType::Boolean => TSEncoding::Rle,
        _ => TSEncoding::Plain,
    }
}

/// Default TsFile column compression for table-model fields (`LZ4`, the IoTDB 2.x default).
pub(crate) fn default_table_compression(_dt: TSDataType) -> CompressionType {
    CompressionType::Lz4
}
