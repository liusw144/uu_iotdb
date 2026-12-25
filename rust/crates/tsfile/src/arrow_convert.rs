// Ported from: Apache Arrow interop layer for TsFile 2.5.0 (T1.18)

use std::sync::Arc;

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Date32Builder, Float32Builder, Float64Builder, Int32Builder,
    Int64Builder, StringBuilder, TimestampMicrosecondBuilder, TimestampMillisecondBuilder,
    TimestampNanosecondBuilder,
};
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float32Array, Float64Array,
    Int32Array, Int64Array, RecordBatch, StringArray, TimestampMicrosecondArray,
    TimestampMillisecondArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::enums::{ColumnCategory, CompressionType, TSDataType, TSEncoding};
use crate::error::{Result, TsFileError};
use crate::metadata::MeasurementSchema;
use crate::reader::{AlignedBatchData, BatchData, TableResultSet, TsValue};
use crate::utils::binary::Binary;
use crate::utils::date::{parse_int_to_ymd, ymd_to_date_int};
use crate::writer::Tablet;

/// Converts a TsFile `YYYYMMDD` date integer into Arrow `Date32` (days since 1970-01-01).
/// Uses Howard Hinnant's civil-to-days algorithm (exact across Gregorian calendar).
pub fn tsfile_date_to_arrow_date32(yyyymmdd: i32) -> Result<i32> {
    let (y, m, d) = parse_int_to_ymd(yyyymmdd)?;
    let y = y as i64 - if m <= 2 { 1 } else { 0 };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (m as i64) + if m > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + (d as i64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Ok(days as i32)
}

/// Converts Arrow `Date32` (days since 1970-01-01) into TsFile `YYYYMMDD` integer.
pub fn arrow_date32_to_tsfile_date(days: i32) -> Result<i32> {
    let z = (days as i64) + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = mp + if mp < 10 { 3 } else { -9 };
    let year = y + if m <= 2 { 1 } else { 0 };
    ymd_to_date_int(year as i32, m as i32, d as i32)
}

/// Maps `TSDataType` to Arrow `DataType`.
///
/// `timestamp_unit` controls how `TSDataType::Timestamp` is mapped:
/// - `Some(unit)` -> `DataType::Timestamp(unit, None)` (default `TimeUnit::Millisecond`)
/// - `None` -> `DataType::Int64`
pub fn ts_data_type_to_arrow(dt: TSDataType, timestamp_unit: Option<TimeUnit>) -> Result<DataType> {
    match dt {
        TSDataType::Boolean => Ok(DataType::Boolean),
        TSDataType::Int32 => Ok(DataType::Int32),
        TSDataType::Int64 => Ok(DataType::Int64),
        TSDataType::Float => Ok(DataType::Float32),
        TSDataType::Double => Ok(DataType::Float64),
        TSDataType::Text | TSDataType::String => Ok(DataType::Utf8),
        TSDataType::Blob | TSDataType::Object => Ok(DataType::Binary),
        TSDataType::Date => Ok(DataType::Date32),
        TSDataType::Timestamp => match timestamp_unit {
            Some(u) => Ok(DataType::Timestamp(u, None)),
            None => Ok(DataType::Int64),
        },
        other => Err(TsFileError::InvalidArgument(format!(
            "unsupported TSDataType for Arrow conversion: {other:?}"
        ))),
    }
}

/// Maps an Arrow `DataType` back to `TSDataType`.
pub fn arrow_to_ts_data_type(dt: &DataType) -> Result<TSDataType> {
    match dt {
        DataType::Boolean => Ok(TSDataType::Boolean),
        DataType::Int32 => Ok(TSDataType::Int32),
        DataType::Int64 => Ok(TSDataType::Int64),
        DataType::Float32 => Ok(TSDataType::Float),
        DataType::Float64 => Ok(TSDataType::Double),
        DataType::Utf8 => Ok(TSDataType::String),
        DataType::Binary => Ok(TSDataType::Blob),
        DataType::Date32 => Ok(TSDataType::Date),
        DataType::Timestamp(_, _) => Ok(TSDataType::Timestamp),
        other => Err(TsFileError::InvalidArgument(format!(
            "unsupported Arrow DataType for TsFile conversion: {other:?}"
        ))),
    }
}

fn build_arrow_column(
    data_type: TSDataType,
    values: &[Option<TsValue>],
    timestamp_unit: Option<TimeUnit>,
) -> Result<ArrayRef> {
    match data_type {
        TSDataType::Boolean => {
            let mut b = BooleanBuilder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(TsValue::Boolean(x)) => b.append_value(*x),
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Boolean, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Int32 => {
            let mut b = Int32Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(TsValue::Int32(x)) => b.append_value(*x),
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Int32, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Int64 => {
            let mut b = Int64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(TsValue::Int64(x)) => b.append_value(*x),
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Int64, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Timestamp => match timestamp_unit {
            Some(TimeUnit::Millisecond) => {
                let mut b = TimestampMillisecondBuilder::with_capacity(values.len());
                for v in values {
                    match v {
                        Some(TsValue::Timestamp(x)) | Some(TsValue::Int64(x)) => b.append_value(*x),
                        None => b.append_null(),
                        Some(other) => {
                            return Err(TsFileError::InvalidArgument(format!(
                                "expected Timestamp, got {other:?}"
                            )));
                        }
                    }
                }
                Ok(Arc::new(b.finish()))
            }
            Some(TimeUnit::Microsecond) => {
                let mut b = TimestampMicrosecondBuilder::with_capacity(values.len());
                for v in values {
                    match v {
                        Some(TsValue::Timestamp(x)) | Some(TsValue::Int64(x)) => b.append_value(*x),
                        None => b.append_null(),
                        Some(other) => {
                            return Err(TsFileError::InvalidArgument(format!(
                                "expected Timestamp, got {other:?}"
                            )));
                        }
                    }
                }
                Ok(Arc::new(b.finish()))
            }
            Some(TimeUnit::Nanosecond) => {
                let mut b = TimestampNanosecondBuilder::with_capacity(values.len());
                for v in values {
                    match v {
                        Some(TsValue::Timestamp(x)) | Some(TsValue::Int64(x)) => b.append_value(*x),
                        None => b.append_null(),
                        Some(other) => {
                            return Err(TsFileError::InvalidArgument(format!(
                                "expected Timestamp, got {other:?}"
                            )));
                        }
                    }
                }
                Ok(Arc::new(b.finish()))
            }
            _ => {
                let mut b = Int64Builder::with_capacity(values.len());
                for v in values {
                    match v {
                        Some(TsValue::Timestamp(x)) | Some(TsValue::Int64(x)) => b.append_value(*x),
                        None => b.append_null(),
                        Some(other) => {
                            return Err(TsFileError::InvalidArgument(format!(
                                "expected Timestamp, got {other:?}"
                            )));
                        }
                    }
                }
                Ok(Arc::new(b.finish()))
            }
        },
        TSDataType::Date => {
            let mut b = Date32Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(TsValue::Date(x)) | Some(TsValue::Int32(x)) => {
                        b.append_value(tsfile_date_to_arrow_date32(*x)?);
                    }
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Date, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Float => {
            let mut b = Float32Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(TsValue::Float(x)) => b.append_value(*x),
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Float, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Double => {
            let mut b = Float64Builder::with_capacity(values.len());
            for v in values {
                match v {
                    Some(TsValue::Double(x)) => b.append_value(*x),
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Double, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Text | TSDataType::String => {
            let mut b = StringBuilder::new();
            for v in values {
                match v {
                    Some(TsValue::Text(x)) | Some(TsValue::String(x)) => {
                        let s = std::str::from_utf8(x.values()).map_err(|e| {
                            TsFileError::InvalidArgument(format!("invalid UTF-8 string: {e}"))
                        })?;
                        b.append_value(s);
                    }
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Text/String, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        TSDataType::Blob | TSDataType::Object => {
            let mut b = BinaryBuilder::new();
            for v in values {
                match v {
                    Some(TsValue::Blob(x)) => b.append_value(x.values()),
                    None => b.append_null(),
                    Some(other) => {
                        return Err(TsFileError::InvalidArgument(format!(
                            "expected Blob/Object, got {other:?}"
                        )));
                    }
                }
            }
            Ok(Arc::new(b.finish()))
        }
        other => Err(TsFileError::InvalidArgument(format!(
            "unsupported TSDataType: {other:?}"
        ))),
    }
}

fn extract_ts_column(array: &ArrayRef, target_type: TSDataType) -> Result<Vec<Option<TsValue>>> {
    let len = array.len();
    let mut out = Vec::with_capacity(len);
    match target_type {
        TSDataType::Boolean => {
            let arr = array
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected BooleanArray".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Boolean(arr.value(i)))
                });
            }
        }
        TSDataType::Int32 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int32Array>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected Int32Array".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Int32(arr.value(i)))
                });
            }
        }
        TSDataType::Int64 => {
            let arr = array
                .as_any()
                .downcast_ref::<Int64Array>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected Int64Array".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Int64(arr.value(i)))
                });
            }
        }
        TSDataType::Timestamp => {
            if let Some(arr) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
                for i in 0..len {
                    out.push(if arr.is_null(i) {
                        None
                    } else {
                        Some(TsValue::Timestamp(arr.value(i)))
                    });
                }
            } else if let Some(arr) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
                for i in 0..len {
                    out.push(if arr.is_null(i) {
                        None
                    } else {
                        Some(TsValue::Timestamp(arr.value(i)))
                    });
                }
            } else if let Some(arr) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
                for i in 0..len {
                    out.push(if arr.is_null(i) {
                        None
                    } else {
                        Some(TsValue::Timestamp(arr.value(i)))
                    });
                }
            } else if let Some(arr) = array.as_any().downcast_ref::<Int64Array>() {
                for i in 0..len {
                    out.push(if arr.is_null(i) {
                        None
                    } else {
                        Some(TsValue::Timestamp(arr.value(i)))
                    });
                }
            } else {
                return Err(TsFileError::InvalidArgument(
                    "expected Timestamp*Array or Int64Array for Timestamp".into(),
                ));
            }
        }
        TSDataType::Date => {
            let arr = array
                .as_any()
                .downcast_ref::<Date32Array>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected Date32Array".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Date(arrow_date32_to_tsfile_date(arr.value(i))?))
                });
            }
        }
        TSDataType::Float => {
            let arr = array
                .as_any()
                .downcast_ref::<Float32Array>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected Float32Array".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Float(arr.value(i)))
                });
            }
        }
        TSDataType::Double => {
            let arr = array
                .as_any()
                .downcast_ref::<Float64Array>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected Float64Array".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Double(arr.value(i)))
                });
            }
        }
        TSDataType::Text => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected StringArray".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Text(Binary::from_str_utf8(arr.value(i))))
                });
            }
        }
        TSDataType::String => {
            let arr = array
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected StringArray".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::String(Binary::from_str_utf8(arr.value(i))))
                });
            }
        }
        TSDataType::Blob | TSDataType::Object => {
            let arr = array
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| TsFileError::InvalidArgument("expected BinaryArray".into()))?;
            for i in 0..len {
                out.push(if arr.is_null(i) {
                    None
                } else {
                    Some(TsValue::Blob(Binary::new(arr.value(i).to_vec())))
                });
            }
        }
        other => {
            return Err(TsFileError::InvalidArgument(format!(
                "unsupported target TSDataType: {other:?}"
            )));
        }
    }
    Ok(out)
}

/// Converts a non-aligned `BatchData` into an Arrow `RecordBatch` with columns `["time", measurement]`.
pub fn batch_data_to_record_batch(
    measurement: &str,
    batch: &BatchData,
    timestamp_unit: Option<TimeUnit>,
) -> Result<RecordBatch> {
    let time_field = Field::new("time", DataType::Int64, false);
    let val_field = Field::new(
        measurement,
        ts_data_type_to_arrow(batch.data_type, timestamp_unit)?,
        true,
    );
    let schema = Arc::new(Schema::new(vec![time_field, val_field]));
    let time_arr: ArrayRef = Arc::new(Int64Array::from(batch.times.clone()));
    let val_arr = build_arrow_column(batch.data_type, &batch.values, timestamp_unit)?;
    RecordBatch::try_new(schema, vec![time_arr, val_arr])
        .map_err(|e| TsFileError::InvalidArgument(format!("arrow RecordBatch error: {e}")))
}

/// Converts an `AlignedBatchData` into an Arrow `RecordBatch` with columns `["time", ...measurements]`.
pub fn aligned_batch_to_record_batch(
    measurements: &[String],
    batch: &AlignedBatchData,
    timestamp_unit: Option<TimeUnit>,
) -> Result<RecordBatch> {
    if measurements.len() != batch.columns.len() {
        return Err(TsFileError::InvalidArgument(format!(
            "measurements len ({}) != aligned batch column count ({})",
            measurements.len(),
            batch.columns.len()
        )));
    }
    let mut fields = Vec::with_capacity(1 + measurements.len());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(1 + measurements.len());
    fields.push(Field::new("time", DataType::Int64, false));
    arrays.push(Arc::new(Int64Array::from(batch.times.clone())));

    for (i, name) in measurements.iter().enumerate() {
        let dt = batch.data_types[i].unwrap_or(TSDataType::String);
        fields.push(Field::new(
            name,
            ts_data_type_to_arrow(dt, timestamp_unit)?,
            true,
        ));
        arrays.push(build_arrow_column(dt, &batch.columns[i], timestamp_unit)?);
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays)
        .map_err(|e| TsFileError::InvalidArgument(format!("arrow RecordBatch error: {e}")))
}

/// Converts a `TableResultSet` into an Arrow `RecordBatch` with columns `["time", ...projected_columns]`.
pub fn table_result_set_to_record_batch(
    rs: &TableResultSet,
    timestamp_unit: Option<TimeUnit>,
) -> Result<RecordBatch> {
    let meta = rs.metadata();
    let row_cnt = rs.len();
    let mut times = Vec::with_capacity(row_cnt);
    let mut cols: Vec<Vec<Option<TsValue>>> = (0..meta.column_count())
        .map(|_| Vec::with_capacity(row_cnt))
        .collect();
    for row in rs.rows() {
        times.push(row.time);
        for (c, v) in row.values.iter().enumerate() {
            cols[c].push(v.clone());
        }
    }

    let mut fields = Vec::with_capacity(1 + meta.column_count());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(1 + meta.column_count());
    fields.push(Field::new("time", DataType::Int64, false));
    arrays.push(Arc::new(Int64Array::from(times)));

    for (c, col) in cols.iter().enumerate() {
        let dt = meta.data_types[c];
        fields.push(Field::new(
            &meta.column_names[c],
            ts_data_type_to_arrow(dt, timestamp_unit)?,
            true,
        ));
        arrays.push(build_arrow_column(dt, col, timestamp_unit)?);
    }

    let schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(schema, arrays)
        .map_err(|e| TsFileError::InvalidArgument(format!("arrow RecordBatch error: {e}")))
}

/// Converts a `Tablet` into an Arrow `RecordBatch` with column 0 = `"time"` (`Int64`) followed by all tablet columns.
pub fn tablet_to_record_batch(
    tablet: &Tablet,
    timestamp_unit: Option<TimeUnit>,
) -> Result<RecordBatch> {
    let mut fields = Vec::with_capacity(1 + tablet.col_count());
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(1 + tablet.col_count());
    fields.push(Field::new("time", DataType::Int64, false));
    arrays.push(Arc::new(Int64Array::from(tablet.timestamps.clone())));

    for (c, schema) in tablet.schemas.iter().enumerate() {
        fields.push(Field::new(
            &schema.measurement_name,
            ts_data_type_to_arrow(schema.data_type, timestamp_unit)?,
            true,
        ));
        arrays.push(build_arrow_column(
            schema.data_type,
            &tablet.columns[c],
            timestamp_unit,
        )?);
    }

    let arrow_schema = Arc::new(Schema::new(fields));
    RecordBatch::try_new(arrow_schema, arrays)
        .map_err(|e| TsFileError::InvalidArgument(format!("arrow RecordBatch error: {e}")))
}

/// Converts an Arrow `RecordBatch` (whose column 0 is `"time"` as `Int64` or `Timestamp`) into a `Tablet`.
///
/// If `schemas` is provided, preserves exact `TSDataType` (e.g. distinguishing `TEXT` vs `STRING`),
/// encoding, and compression; otherwise infers `TSDataType` via `arrow_to_ts_data_type`.
pub fn record_batch_to_tablet(
    target_name: impl Into<String>,
    batch: &RecordBatch,
    schemas: Option<&[MeasurementSchema]>,
    categories: Option<&[ColumnCategory]>,
) -> Result<Tablet> {
    if batch.num_columns() == 0 {
        return Err(TsFileError::InvalidArgument(
            "RecordBatch must have at least a 'time' column".into(),
        ));
    }
    let time_col = batch.column(0);
    let timestamps: Vec<i64> = if let Some(arr) = time_col.as_any().downcast_ref::<Int64Array>() {
        (0..arr.len()).map(|i| arr.value(i)).collect()
    } else if let Some(arr) = time_col
        .as_any()
        .downcast_ref::<TimestampMillisecondArray>()
    {
        (0..arr.len()).map(|i| arr.value(i)).collect()
    } else if let Some(arr) = time_col
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
    {
        (0..arr.len()).map(|i| arr.value(i)).collect()
    } else if let Some(arr) = time_col.as_any().downcast_ref::<TimestampNanosecondArray>() {
        (0..arr.len()).map(|i| arr.value(i)).collect()
    } else {
        return Err(TsFileError::InvalidArgument(
            "column 0 of RecordBatch must be Int64 or Timestamp for time".into(),
        ));
    };

    let data_col_count = batch.num_columns() - 1;
    let arrow_schema = batch.schema();
    let out_schemas: Vec<MeasurementSchema> = match schemas {
        Some(s) => {
            if s.len() != data_col_count {
                return Err(TsFileError::InvalidArgument(format!(
                    "provided schemas len ({}) != data columns ({data_col_count})",
                    s.len()
                )));
            }
            s.to_vec()
        }
        None => {
            let mut v = Vec::with_capacity(data_col_count);
            for i in 0..data_col_count {
                let f = arrow_schema.field(i + 1);
                let dt = arrow_to_ts_data_type(f.data_type())?;
                v.push(MeasurementSchema::new(
                    f.name(),
                    dt,
                    TSEncoding::Plain,
                    CompressionType::Lz4,
                    None,
                ));
            }
            v
        }
    };

    let out_cats = match categories {
        Some(c) => {
            if c.len() != data_col_count {
                return Err(TsFileError::InvalidArgument(format!(
                    "provided categories len ({}) != data columns ({data_col_count})",
                    c.len()
                )));
            }
            c.to_vec()
        }
        None => vec![ColumnCategory::Field; data_col_count],
    };

    let mut columns = Vec::with_capacity(data_col_count);
    for (i, sc) in out_schemas.iter().enumerate() {
        columns.push(extract_ts_column(batch.column(i + 1), sc.data_type)?);
    }

    Ok(Tablet {
        insert_target_name: target_name.into(),
        schemas: out_schemas,
        column_categories: out_cats,
        timestamps,
        columns,
    })
}
