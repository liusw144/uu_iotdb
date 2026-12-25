// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/InsertRowNode.java#serializeToWAL
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/InsertTabletNode.java#serializeToWAL
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/InsertRowsNode.java#serializeToWAL
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/RelationalInsertRowNode.java#subSerialize
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/RelationalInsertTabletNode.java#subSerialize
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/planner/plan/node/write/DeleteDataNode.java#serializeToWAL

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::enums::TSDataType;
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::binary::Binary;
use tsfile::utils::bitmap::BitMap;
use tsfile::utils::io::{
    read_bool_slice, read_data_type_slice, read_f32_slice, read_f64_slice, read_i16_slice,
    read_i32_slice, read_i64_slice, read_opt_string_slice, read_u8_slice, write_bool,
    write_data_type, write_f32, write_f64, write_i16, write_i32, write_i64, write_opt_string,
    write_u8,
};

use crate::types::{
    DeleteDataNode, InsertRowNode, InsertRowsNode, InsertTabletNode, PlanNodeType,
    RelationalInsertRowNode, RelationalInsertRowsNode, RelationalInsertTabletNode,
    TsTableColumnCategory, WritePlanNode,
};

const TYPE_NULL_WITHOUT_TYPE: i8 = -2;
const TYPE_NULL_WITH_TYPE: i8 = -3;

/// Serializes any supported `WritePlanNode` in Apache IoTDB 2.0.12 WAL wire format.
pub fn serialize_to_wal(node: &WritePlanNode, out: &mut Vec<u8>) -> Result<()> {
    match node {
        WritePlanNode::InsertRow(n) => {
            write_i16(PlanNodeType::InsertRow.code(), out)?;
            write_i64(n.search_index, out)?;
            sub_serialize_insert_row_wal(n, out)
        }
        WritePlanNode::InsertTablet(n) => {
            write_i16(PlanNodeType::InsertTablet.code(), out)?;
            sub_serialize_insert_tablet_wal(n, out)
        }
        WritePlanNode::InsertRows(n) => {
            write_i16(PlanNodeType::InsertRows.code(), out)?;
            write_i64(n.search_index, out)?;
            write_i32(n.rows.len() as i32, out)?;
            for row in &n.rows {
                sub_serialize_insert_row_wal(row, out)?;
            }
            Ok(())
        }
        WritePlanNode::RelationalInsertRow(n) => {
            write_i16(PlanNodeType::RelationalInsertRow.code(), out)?;
            write_i64(n.inner.search_index, out)?;
            sub_serialize_relational_insert_row_wal(n, out)
        }
        WritePlanNode::RelationalInsertTablet(n) => {
            write_i16(PlanNodeType::RelationalInsertTablet.code(), out)?;
            sub_serialize_insert_tablet_wal(&n.inner, out)?;
            for &cat in &n.column_categories {
                write_u8(cat.as_u8(), out)?;
            }
            Ok(())
        }
        WritePlanNode::RelationalInsertRows(n) => {
            write_i16(PlanNodeType::RelationalInsertRows.code(), out)?;
            write_i64(n.search_index, out)?;
            write_i32(n.rows.len() as i32, out)?;
            for row in &n.rows {
                sub_serialize_relational_insert_row_wal(row, out)?;
            }
            Ok(())
        }
        WritePlanNode::DeleteData(n) => {
            write_i16(PlanNodeType::DeleteData.code(), out)?;
            write_i64(n.search_index, out)?;
            write_i32(n.paths.len() as i32, out)?;
            for p in &n.paths {
                write_opt_string(Some(p), out)?;
            }
            write_i64(n.start_time, out)?;
            write_i64(n.end_time, out)?;
            Ok(())
        }
    }
}

/// Deserializes a `WritePlanNode` from Apache IoTDB 2.0.12 WAL wire format.
pub fn deserialize_from_wal(buf: &mut &[u8]) -> Result<WritePlanNode> {
    let type_code = read_i16_slice(buf)?;
    let node_type = PlanNodeType::from_code(type_code)?;
    deserialize_from_wal_body(node_type, buf)
}

/// Deserializes a `WritePlanNode` body when the 2-byte `PlanNodeType` code has already been read.
pub fn deserialize_from_wal_body(
    node_type: PlanNodeType,
    buf: &mut &[u8],
) -> Result<WritePlanNode> {
    match node_type {
        PlanNodeType::InsertRow => {
            let search_index = read_i64_slice(buf)?;
            let mut row = sub_deserialize_insert_row_wal(buf)?;
            row.search_index = search_index;
            Ok(WritePlanNode::InsertRow(row))
        }
        PlanNodeType::InsertTablet => {
            let tab = sub_deserialize_insert_tablet_wal(buf)?;
            Ok(WritePlanNode::InsertTablet(tab))
        }
        PlanNodeType::InsertRows => {
            let search_index = read_i64_slice(buf)?;
            let count = read_bounded_count(buf, 12, "InsertRows count")?;
            let mut rows = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                rows.push(sub_deserialize_insert_row_wal(buf)?);
            }
            Ok(WritePlanNode::InsertRows(InsertRowsNode {
                plan_node_id: String::new(),
                search_index,
                rows,
            }))
        }
        PlanNodeType::RelationalInsertRow => {
            let search_index = read_i64_slice(buf)?;
            let mut r = sub_deserialize_relational_insert_row_wal(buf)?;
            r.inner.search_index = search_index;
            Ok(WritePlanNode::RelationalInsertRow(r))
        }
        PlanNodeType::RelationalInsertTablet => {
            let inner = sub_deserialize_insert_tablet_wal(buf)?;
            if inner.schemas.len() > buf.len() {
                return Err(IoTDBError::status(
                    TSStatusCode::WalError,
                    "truncated RelationalInsertTablet column categories",
                ));
            }
            let mut cats = Vec::with_capacity(inner.schemas.len().min(1024));
            for _ in 0..inner.schemas.len() {
                cats.push(TsTableColumnCategory::from_u8(read_u8_slice(buf)?)?);
            }
            Ok(WritePlanNode::RelationalInsertTablet(
                RelationalInsertTabletNode {
                    inner,
                    column_categories: cats,
                },
            ))
        }
        PlanNodeType::RelationalInsertRows => {
            let search_index = read_i64_slice(buf)?;
            let count = read_bounded_count(buf, 12, "RelationalInsertRows count")?;
            let mut rows = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                rows.push(sub_deserialize_relational_insert_row_wal(buf)?);
            }
            Ok(WritePlanNode::RelationalInsertRows(
                RelationalInsertRowsNode {
                    plan_node_id: String::new(),
                    search_index,
                    rows,
                },
            ))
        }
        PlanNodeType::DeleteData => {
            let search_index = read_i64_slice(buf)?;
            let count = read_bounded_count(buf, 4, "DeleteData path count")?;
            let mut paths = Vec::with_capacity(count.min(1024));
            for _ in 0..count {
                paths.push(read_opt_string_slice(buf)?.unwrap_or_default());
            }
            let start_time = read_i64_slice(buf)?;
            let end_time = read_i64_slice(buf)?;
            Ok(WritePlanNode::DeleteData(DeleteDataNode {
                plan_node_id: String::new(),
                search_index,
                paths,
                start_time,
                end_time,
            }))
        }
        other => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("WAL deserialization not implemented for {other:?}"),
        )),
    }
}

fn sub_serialize_insert_row_wal(n: &InsertRowNode, out: &mut Vec<u8>) -> Result<()> {
    if n.schemas.len() != n.values.len() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "InsertRowNode schemas.len() != values.len()",
        ));
    }
    write_i64(n.time, out)?;
    write_opt_string(Some(&n.device_path), out)?;
    write_i32(n.schemas.len() as i32, out)?;
    for s in &n.schemas {
        s.serialize(out)?;
    }
    for (s, val_opt) in n.schemas.iter().zip(n.values.iter()) {
        match val_opt {
            None => {
                write_u8(TYPE_NULL_WITH_TYPE as u8, out)?;
                write_data_type(s.data_type, out)?;
            }
            Some(v) => {
                write_data_type(s.data_type, out)?;
                write_wal_scalar(s.data_type, v, out)?;
            }
        }
    }
    write_u8(u8::from(n.is_aligned), out)?;
    Ok(())
}

fn read_bounded_count(buf: &mut &[u8], min_bytes_per_item: usize, label: &str) -> Result<usize> {
    let raw = read_i32_slice(buf)?;
    if raw < 0 {
        return Err(IoTDBError::status(
            TSStatusCode::WalError,
            format!("negative {label}: {raw}"),
        ));
    }
    let n = raw as usize;
    if n.saturating_mul(min_bytes_per_item) > buf.len() {
        return Err(IoTDBError::status(
            TSStatusCode::WalError,
            format!(
                "{label} ({n}) exceeds remaining buffer ({} bytes)",
                buf.len()
            ),
        ));
    }
    Ok(n)
}

fn sub_deserialize_insert_row_wal(buf: &mut &[u8]) -> Result<InsertRowNode> {
    let time = read_i64_slice(buf)?;
    let device_path = read_opt_string_slice(buf)?.unwrap_or_default();
    let m_count = read_bounded_count(buf, 4, "InsertRow measurement count")?;
    let mut schemas = Vec::with_capacity(m_count.min(1024));
    for _ in 0..m_count {
        schemas.push(MeasurementSchema::deserialize_slice(buf)?);
    }
    let mut values = Vec::with_capacity(m_count.min(1024));
    for _ in 0..m_count {
        let type_byte = read_u8_slice(buf)? as i8;
        if type_byte == TYPE_NULL_WITHOUT_TYPE {
            values.push(None);
        } else if type_byte == TYPE_NULL_WITH_TYPE {
            let _ = read_data_type_slice(buf)?;
            values.push(None);
        } else {
            let dt = TSDataType::deserialize(type_byte as u8)?;
            values.push(Some(read_wal_scalar(dt, buf)?));
        }
    }
    let is_aligned = read_u8_slice(buf)? == 1;
    Ok(InsertRowNode {
        plan_node_id: String::new(),
        search_index: 0,
        time,
        device_path,
        schemas,
        values,
        is_aligned,
    })
}

fn sub_serialize_relational_insert_row_wal(
    n: &RelationalInsertRowNode,
    out: &mut Vec<u8>,
) -> Result<()> {
    sub_serialize_insert_row_wal(&n.inner, out)?;
    for &cat in &n.column_categories {
        write_u8(cat.as_u8(), out)?;
    }
    Ok(())
}

fn sub_deserialize_relational_insert_row_wal(buf: &mut &[u8]) -> Result<RelationalInsertRowNode> {
    let inner = sub_deserialize_insert_row_wal(buf)?;
    let mut cats = Vec::with_capacity(inner.schemas.len());
    for _ in 0..inner.schemas.len() {
        cats.push(TsTableColumnCategory::from_u8(read_u8_slice(buf)?)?);
    }
    Ok(RelationalInsertRowNode {
        inner,
        column_categories: cats,
    })
}

fn sub_serialize_insert_tablet_wal(n: &InsertTabletNode, out: &mut Vec<u8>) -> Result<()> {
    let row_count = n.times.len();
    if n.schemas.len() != n.columns.len() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "InsertTabletNode schemas.len() != columns.len()",
        ));
    }
    write_i64(n.search_index, out)?;
    write_opt_string(Some(&n.device_path), out)?;
    write_i32(n.schemas.len() as i32, out)?;
    for s in &n.schemas {
        s.serialize(out)?;
    }
    write_i32(row_count as i32, out)?;
    for &t in &n.times {
        write_i64(t, out)?;
    }

    // BitMaps: check if any column has any null.
    let col_has_null: Vec<bool> = n
        .columns
        .iter()
        .map(|col| col.iter().any(|v| v.is_none()))
        .collect();
    let any_bitmap = col_has_null.iter().any(|&b| b);
    write_bool(any_bitmap, out)?;
    if any_bitmap {
        for (c, &has_null) in col_has_null.iter().enumerate() {
            if !has_null {
                write_bool(false, out)?;
            } else {
                write_bool(true, out)?;
                let mut bm = BitMap::new(row_count);
                for (r, v) in n.columns[c].iter().enumerate() {
                    if v.is_none() {
                        bm.mark(r);
                    }
                }
                out.extend_from_slice(bm.byte_array());
            }
        }
    }

    // Values per column (null positions write type-appropriate default 0 / empty bytes).
    for (c, s) in n.schemas.iter().enumerate() {
        for val_opt in &n.columns[c] {
            match val_opt {
                Some(v) => write_wal_scalar(s.data_type, v, out)?,
                None => write_wal_default_scalar(s.data_type, out)?,
            }
        }
    }

    write_u8(u8::from(n.is_aligned), out)?;
    Ok(())
}

fn sub_deserialize_insert_tablet_wal(buf: &mut &[u8]) -> Result<InsertTabletNode> {
    let search_index = read_i64_slice(buf)?;
    let device_path = read_opt_string_slice(buf)?.unwrap_or_default();
    let m_count = read_bounded_count(buf, 4, "InsertTablet measurement count")?;
    let mut schemas = Vec::with_capacity(m_count.min(1024));
    for _ in 0..m_count {
        schemas.push(MeasurementSchema::deserialize_slice(buf)?);
    }
    let row_count = read_bounded_count(buf, 8, "InsertTablet row count")?;
    let mut times = Vec::with_capacity(row_count.min(1024));
    for _ in 0..row_count {
        times.push(read_i64_slice(buf)?);
    }

    let has_bitmaps = read_bool_slice(buf)?;
    let mut bitmaps: Vec<Option<BitMap>> = vec![None; m_count];
    if has_bitmaps {
        let bm_bytes = BitMap::size_of_bytes(row_count);
        for bm_slot in &mut bitmaps {
            let col_has_bm = read_bool_slice(buf)?;
            if col_has_bm {
                if buf.len() < bm_bytes {
                    return Err(IoTDBError::TsFile(tsfile::TsFileError::UnexpectedEof {
                        needed: bm_bytes,
                        remaining: buf.len(),
                    }));
                }
                let raw = buf[..bm_bytes].to_vec();
                *buf = &buf[bm_bytes..];
                *bm_slot = Some(BitMap::from_bytes(row_count, raw));
            }
        }
    }

    let mut columns = Vec::with_capacity(m_count.min(1024));
    for (c, s) in schemas.iter().enumerate() {
        let mut col = Vec::with_capacity(row_count.min(1024));
        for r in 0..row_count {
            let v = read_wal_scalar(s.data_type, buf)?;
            let is_null = bitmaps[c].as_ref().is_some_and(|bm| bm.is_marked(r));
            if is_null {
                col.push(None);
            } else {
                col.push(Some(v));
            }
        }
        columns.push(col);
    }

    let is_aligned = read_u8_slice(buf)? == 1;
    Ok(InsertTabletNode {
        plan_node_id: String::new(),
        search_index,
        device_path,
        schemas,
        times,
        columns,
        is_aligned,
    })
}

fn write_wal_scalar(dt: TSDataType, v: &TsValue, out: &mut Vec<u8>) -> Result<()> {
    match (dt, v) {
        (TSDataType::Boolean, TsValue::Boolean(x)) => write_bool(*x, out)?,
        (TSDataType::Int32, TsValue::Int32(x))
        | (TSDataType::Date, TsValue::Date(x))
        | (TSDataType::Date, TsValue::Int32(x)) => write_i32(*x, out)?,
        (TSDataType::Int64, TsValue::Int64(x))
        | (TSDataType::Timestamp, TsValue::Timestamp(x))
        | (TSDataType::Timestamp, TsValue::Int64(x)) => write_i64(*x, out)?,
        (TSDataType::Float, TsValue::Float(x)) => write_f32(*x, out)?,
        (TSDataType::Double, TsValue::Double(x)) => write_f64(*x, out)?,
        (TSDataType::Text, TsValue::Text(b))
        | (TSDataType::String, TsValue::String(b))
        | (TSDataType::Text, TsValue::String(b))
        | (TSDataType::String, TsValue::Text(b))
        | (TSDataType::Blob | TSDataType::Object, TsValue::Blob(b))
        | (TSDataType::Object, TsValue::Text(b))
        | (TSDataType::Object, TsValue::String(b)) => {
            write_i32(b.len() as i32, out)?;
            out.extend_from_slice(b.values());
            4 + b.len()
        }
        _ => {
            return Err(IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                format!("cannot write WAL scalar {v:?} as {dt:?}"),
            ));
        }
    };
    Ok(())
}

fn write_wal_default_scalar(dt: TSDataType, out: &mut Vec<u8>) -> Result<()> {
    match dt {
        TSDataType::Boolean => {
            write_bool(false, out)?;
        }
        TSDataType::Int32 | TSDataType::Date => {
            write_i32(0, out)?;
        }
        TSDataType::Int64 | TSDataType::Timestamp => {
            write_i64(0, out)?;
        }
        TSDataType::Float => {
            write_f32(0.0, out)?;
        }
        TSDataType::Double => {
            write_f64(0.0, out)?;
        }
        TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
            write_i32(0, out)?;
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                format!("unsupported WAL column type: {other:?}"),
            ));
        }
    }
    Ok(())
}

fn read_wal_scalar(dt: TSDataType, buf: &mut &[u8]) -> Result<TsValue> {
    Ok(match dt {
        TSDataType::Boolean => TsValue::Boolean(read_bool_slice(buf)?),
        TSDataType::Int32 => TsValue::Int32(read_i32_slice(buf)?),
        TSDataType::Date => TsValue::Date(read_i32_slice(buf)?),
        TSDataType::Int64 => TsValue::Int64(read_i64_slice(buf)?),
        TSDataType::Timestamp => TsValue::Timestamp(read_i64_slice(buf)?),
        TSDataType::Float => TsValue::Float(read_f32_slice(buf)?),
        TSDataType::Double => TsValue::Double(read_f64_slice(buf)?),
        TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
            let len = read_i32_slice(buf)?;
            if len < 0 || (len as usize) > buf.len() {
                return Err(IoTDBError::TsFile(tsfile::TsFileError::UnexpectedEof {
                    needed: len.max(0) as usize,
                    remaining: buf.len(),
                }));
            }
            let bytes = buf[..len as usize].to_vec();
            *buf = &buf[len as usize..];
            let bin = Binary::new(bytes);
            match dt {
                TSDataType::Text => TsValue::Text(bin),
                TSDataType::String => TsValue::String(bin),
                _ => TsValue::Blob(bin),
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                format!("unsupported WAL scalar type: {other:?}"),
            ));
        }
    })
}
