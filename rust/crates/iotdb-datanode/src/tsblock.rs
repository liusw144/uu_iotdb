// Ported from:
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/block/column/TsBlockSerde.java#TsBlockSerde
// - rust/third_party/tsfile/java/common/src/main/java/org/apache/tsfile/block/column/ColumnEncoding.java#ColumnEncoding
// - rust/third_party/tsfile/java/tsfile/src/main/java/org/apache/tsfile/read/common/block/column/*ColumnEncoder.java

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use tsfile::enums::TSDataType;
use tsfile::reader::TsValue;
use tsfile::utils::io::{
    read_i32_slice, read_i64_slice, read_u8_slice, write_i32, write_i64, write_u8,
};
use tsfile::utils::Binary;

/// `org.apache.tsfile.block.column.ColumnEncoding`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ColumnEncoding {
    ByteArray = 0,
    Int32Array = 1,
    Int64Array = 2,
    BinaryArray = 3,
    Rle = 4,
    Dictionary = 5,
}

impl ColumnEncoding {
    pub fn from_byte(b: u8) -> Result<Self> {
        match b {
            0 => Ok(Self::ByteArray),
            1 => Ok(Self::Int32Array),
            2 => Ok(Self::Int64Array),
            3 => Ok(Self::BinaryArray),
            4 => Ok(Self::Rle),
            5 => Ok(Self::Dictionary),
            other => Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("unknown ColumnEncoding byte: {other}"),
            )),
        }
    }

    pub fn for_data_type(dt: TSDataType) -> Result<Self> {
        match dt {
            TSDataType::Boolean => Ok(Self::ByteArray),
            TSDataType::Int32 | TSDataType::Date | TSDataType::Float => Ok(Self::Int32Array),
            TSDataType::Int64 | TSDataType::Timestamp | TSDataType::Double => Ok(Self::Int64Array),
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                Ok(Self::BinaryArray)
            }
            other => Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported TsBlock column data type: {other:?}"),
            )),
        }
    }
}

/// One value column inside a [`TsBlock`].
#[derive(Debug, Clone, PartialEq)]
pub struct TsColumn {
    pub data_type: TSDataType,
    pub values: Vec<Option<TsValue>>,
}

impl TsColumn {
    pub fn new(data_type: TSDataType, values: Vec<Option<TsValue>>) -> Self {
        Self { data_type, values }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    pub fn may_have_null(&self) -> bool {
        self.values.iter().any(Option::is_none)
    }
}

/// Columnar query result batch matching Apache TsFile / IoTDB 2.0.12 `TsBlock` (`TsBlockSerde.java`).
#[derive(Debug, Clone, PartialEq)]
pub struct TsBlock {
    pub times: Vec<i64>,
    pub columns: Vec<TsColumn>,
}

impl TsBlock {
    pub fn new(times: Vec<i64>, columns: Vec<TsColumn>) -> Result<Self> {
        let pos_cnt = times.len();
        for (i, col) in columns.iter().enumerate() {
            if col.len() != pos_cnt {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    format!(
                        "TsBlock column {i} length {} != position_count {pos_cnt}",
                        col.len()
                    ),
                ));
            }
        }
        Ok(Self { times, columns })
    }

    pub fn position_count(&self) -> usize {
        self.times.len()
    }

    pub fn value_column_count(&self) -> usize {
        self.columns.len()
    }

    /// Serializes to IoTDB 2.0.12 `TsBlockSerde` binary wire format.
    pub fn serialize_to_bytes(&self) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(64 + self.times.len() * 16);
        let val_col_cnt = self.columns.len();
        let pos_cnt = self.times.len();

        // 1. Value column count
        write_i32(val_col_cnt as i32, &mut out)?;

        // 2. Value column wire TSDataTypes
        // Note: TsBlockSerde maps DATE -> INT32 (Python compat) and STRING/BLOB -> TEXT (BinaryArrayColumnEncoder).
        for col in &self.columns {
            let wire_dt = wire_column_data_type(col.data_type);
            write_u8(wire_dt.serialize(), &mut out)?;
        }

        // 3. Position count
        write_i32(pos_cnt as i32, &mut out)?;

        // 4. Column encodings: [time_col_encoding, value_col_encodings...]
        write_u8(ColumnEncoding::Int64Array as u8, &mut out)?;
        for col in &self.columns {
            let enc = ColumnEncoding::for_data_type(col.data_type)?;
            write_u8(enc as u8, &mut out)?;
        }

        // 5. Time column (never has nulls -> mayHaveNull = 0, followed by raw i64 BE)
        write_u8(0, &mut out)?;
        for &t in &self.times {
            write_i64(t, &mut out)?;
        }

        // 6. Value columns
        for col in &self.columns {
            write_value_column(col, &mut out)?;
        }

        Ok(out)
    }

    /// Deserializes from IoTDB 2.0.12 `TsBlockSerde` binary wire format.
    pub fn deserialize_from_bytes(data: &[u8]) -> Result<Self> {
        let mut cur = data;
        let val_col_cnt = read_i32_slice(&mut cur)?;
        if val_col_cnt < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("negative TsBlock valueColumnCount: {val_col_cnt}"),
            ));
        }
        let val_col_cnt = val_col_cnt as usize;

        let mut data_types = Vec::with_capacity(val_col_cnt);
        for _ in 0..val_col_cnt {
            let b = read_u8_slice(&mut cur)?;
            data_types.push(TSDataType::deserialize(b)?);
        }

        let pos_cnt = read_i32_slice(&mut cur)?;
        if pos_cnt < 0 {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("negative TsBlock positionCount: {pos_cnt}"),
            ));
        }
        let pos_cnt = pos_cnt as usize;

        let time_enc = ColumnEncoding::from_byte(read_u8_slice(&mut cur)?)?;
        let mut col_encs = Vec::with_capacity(val_col_cnt);
        for _ in 0..val_col_cnt {
            col_encs.push(ColumnEncoding::from_byte(read_u8_slice(&mut cur)?)?);
        }

        // Time column
        let time_col = read_column(&mut cur, time_enc, TSDataType::Int64, pos_cnt)?;
        let mut times = Vec::with_capacity(pos_cnt);
        for v in time_col.values {
            match v {
                Some(TsValue::Int64(t)) | Some(TsValue::Timestamp(t)) => times.push(t),
                None => times.push(0),
                other => {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("unexpected value in TsBlock time column: {other:?}"),
                    ));
                }
            }
        }

        // Value columns
        let mut columns = Vec::with_capacity(val_col_cnt);
        for i in 0..val_col_cnt {
            columns.push(read_column(&mut cur, col_encs[i], data_types[i], pos_cnt)?);
        }

        Ok(Self { times, columns })
    }
}

fn wire_column_data_type(dt: TSDataType) -> TSDataType {
    match dt {
        TSDataType::Date => TSDataType::Int32,
        TSDataType::String | TSDataType::Blob | TSDataType::Object => TSDataType::Text,
        other => other,
    }
}

fn write_packed_booleans(bits: &[bool], out: &mut Vec<u8>) {
    let n = bits.len();
    let full_bytes = n / 8;
    for byte_idx in 0..full_bytes {
        let base = byte_idx * 8;
        let mut b = 0u8;
        for bit in 0..8 {
            if bits[base + bit] {
                b |= 1u8 << (7 - bit);
            }
        }
        out.push(b);
    }
    let rem = n % 8;
    if rem > 0 {
        let base = full_bytes * 8;
        let mut b = 0u8;
        for bit in 0..rem {
            if bits[base + bit] {
                b |= 1u8 << (7 - bit);
            }
        }
        out.push(b);
    }
}

fn read_packed_booleans(cursor: &mut &[u8], count: usize) -> Result<Vec<bool>> {
    let byte_len = count.div_ceil(8);
    let raw = take_bytes(cursor, byte_len)?;
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let b = raw[i / 8];
        let mask = 1u8 << (7 - (i % 8));
        out.push((b & mask) != 0);
    }
    Ok(out)
}

fn write_value_column(col: &TsColumn, out: &mut Vec<u8>) -> Result<()> {
    let may_have_null = col.may_have_null();
    write_u8(u8::from(may_have_null), out)?;
    if may_have_null {
        let nulls: Vec<bool> = col.values.iter().map(Option::is_none).collect();
        write_packed_booleans(&nulls, out);
    }

    match col.data_type {
        TSDataType::Boolean => {
            let bits: Vec<bool> = col
                .values
                .iter()
                .map(|v| matches!(v, Some(TsValue::Boolean(true))))
                .collect();
            write_packed_booleans(&bits, out);
        }
        TSDataType::Int32 | TSDataType::Date => {
            for v in col.values.iter().flatten() {
                match v {
                    TsValue::Int32(x) | TsValue::Date(x) => {
                        write_i32(*x, out)?;
                    }
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::DataTypeMismatch,
                            format!("expected INT32/DATE, got {other:?}"),
                        ));
                    }
                }
            }
        }
        TSDataType::Float => {
            for v in col.values.iter().flatten() {
                match v {
                    TsValue::Float(x) => {
                        write_i32(x.to_bits() as i32, out)?;
                    }
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::DataTypeMismatch,
                            format!("expected FLOAT, got {other:?}"),
                        ));
                    }
                }
            }
        }
        TSDataType::Int64 | TSDataType::Timestamp => {
            for v in col.values.iter().flatten() {
                match v {
                    TsValue::Int64(x) | TsValue::Timestamp(x) => {
                        write_i64(*x, out)?;
                    }
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::DataTypeMismatch,
                            format!("expected INT64/TIMESTAMP, got {other:?}"),
                        ));
                    }
                }
            }
        }
        TSDataType::Double => {
            for v in col.values.iter().flatten() {
                match v {
                    TsValue::Double(x) => {
                        write_i64(x.to_bits() as i64, out)?;
                    }
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::DataTypeMismatch,
                            format!("expected DOUBLE, got {other:?}"),
                        ));
                    }
                }
            }
        }
        TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
            for v in col.values.iter().flatten() {
                match v {
                    TsValue::Text(b) | TsValue::String(b) | TsValue::Blob(b) => {
                        write_i32(b.len() as i32, out)?;
                        out.extend_from_slice(b.values());
                    }
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::DataTypeMismatch,
                            format!("expected TEXT/STRING/BLOB, got {other:?}"),
                        ));
                    }
                }
            }
        }
        other => {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported TsBlock column type: {other:?}"),
            ));
        }
    }
    Ok(())
}

fn read_column(
    cursor: &mut &[u8],
    encoding: ColumnEncoding,
    data_type: TSDataType,
    pos_cnt: usize,
) -> Result<TsColumn> {
    if encoding == ColumnEncoding::Rle {
        let sub_enc = ColumnEncoding::from_byte(read_u8_slice(cursor)?)?;
        let single = read_column(cursor, sub_enc, data_type, 1)?;
        let val = single.values.into_iter().next().flatten();
        return Ok(TsColumn::new(data_type, vec![val; pos_cnt]));
    }

    let may_have_null = read_u8_slice(cursor)? != 0;
    let nulls = if may_have_null {
        Some(read_packed_booleans(cursor, pos_cnt)?)
    } else {
        None
    };

    let mut values = Vec::with_capacity(pos_cnt);
    match encoding {
        ColumnEncoding::ByteArray => {
            let bits = read_packed_booleans(cursor, pos_cnt)?;
            for (i, b) in bits.into_iter().enumerate() {
                if nulls.as_ref().is_some_and(|n| n[i]) {
                    values.push(None);
                } else {
                    values.push(Some(TsValue::Boolean(b)));
                }
            }
        }
        ColumnEncoding::Int32Array => {
            for i in 0..pos_cnt {
                if nulls.as_ref().is_some_and(|n| n[i]) {
                    values.push(None);
                } else {
                    let raw = read_i32_slice(cursor)?;
                    let v = match data_type {
                        TSDataType::Float => TsValue::Float(f32::from_bits(raw as u32)),
                        TSDataType::Date => TsValue::Date(raw),
                        _ => TsValue::Int32(raw),
                    };
                    values.push(Some(v));
                }
            }
        }
        ColumnEncoding::Int64Array => {
            for i in 0..pos_cnt {
                if nulls.as_ref().is_some_and(|n| n[i]) {
                    values.push(None);
                } else {
                    let raw = read_i64_slice(cursor)?;
                    let v = match data_type {
                        TSDataType::Double => TsValue::Double(f64::from_bits(raw as u64)),
                        TSDataType::Timestamp => TsValue::Timestamp(raw),
                        _ => TsValue::Int64(raw),
                    };
                    values.push(Some(v));
                }
            }
        }
        ColumnEncoding::BinaryArray => {
            for i in 0..pos_cnt {
                if nulls.as_ref().is_some_and(|n| n[i]) {
                    values.push(None);
                } else {
                    let len = read_i32_slice(cursor)?;
                    if len < 0 {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("negative binary length in TsBlock: {len}"),
                        ));
                    }
                    let raw = take_bytes(cursor, len as usize)?;
                    let bin = Binary::new(raw.to_vec());
                    let v = match data_type {
                        TSDataType::String => TsValue::String(bin),
                        TSDataType::Blob | TSDataType::Object => TsValue::Blob(bin),
                        _ => TsValue::Text(bin),
                    };
                    values.push(Some(v));
                }
            }
        }
        ColumnEncoding::Dictionary => {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                "DICTIONARY ColumnEncoding decode not yet implemented",
            ));
        }
        ColumnEncoding::Rle => unreachable!(),
    }

    Ok(TsColumn::new(data_type, values))
}

fn take_bytes<'a>(cursor: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    if cursor.len() < len {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!(
                "unexpected EOF reading {len} bytes from TsBlock (remaining {})",
                cursor.len()
            ),
        ));
    }
    let (head, rest) = cursor.split_at(len);
    *cursor = rest;
    Ok(head)
}
