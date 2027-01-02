// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/protocol/thrift/impl/ClientRPCServiceImpl.java
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/queryengine/plan/analyze/schema/AutoCreateSchemaExecutor.java
// - iotdb-client/session/src/main/java/org/apache/iotdb/session/util/SessionUtils.java

use std::collections::BTreeMap;

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use iotdb_plan_serde::{DeleteDataNode, InsertRowNode, InsertTabletNode, WritePlanNode};
use iotdb_plugin_host::TriggerEvent;
use iotdb_query::TreeLastCache;
use iotdb_schema::{AlterTimeseriesOp, MeasurementSpec, SchemaRegion};
use iotdb_sql::{parse_tree_sql, TreeAlterTimeseriesOp, TreeLiteral, TreeStatement};
use iotdb_thrift::client::{
    TsCreateAlignedTimeseriesReq, TsCreateMultiTimeseriesReq, TsCreateTimeseriesReq,
    TsInsertRecordReq, TsInsertRecordsOfOneDeviceReq, TsInsertRecordsReq, TsInsertStringRecordReq,
    TsInsertStringRecordsOfOneDeviceReq, TsInsertStringRecordsReq, TsInsertTabletReq,
    TsInsertTabletsReq,
};
use iotdb_thrift::common::TsStatus;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::metadata::MeasurementSchema;
use tsfile::reader::TsValue;
use tsfile::utils::io::{read_i32_slice, read_i64_slice, read_u8_slice};
use tsfile::utils::Binary;

use crate::storage_engine::StorageEngine;

/// Configuration governing tree-model auto-create schema & string type inference
/// (mirrors `iotdb-system.properties`).
#[derive(Debug, Clone)]
pub struct TreeWriteConfig {
    pub enable_auto_create_schema: bool,
    pub default_storage_group_level: usize,
    pub boolean_string_infer_type: TSDataType,
    pub integer_string_infer_type: TSDataType,
    pub floating_string_infer_type: TSDataType,
    pub nan_string_infer_type: TSDataType,
}

impl Default for TreeWriteConfig {
    fn default() -> Self {
        Self {
            enable_auto_create_schema: true,
            default_storage_group_level: 1,
            boolean_string_infer_type: TSDataType::Boolean,
            integer_string_infer_type: TSDataType::Int64,
            floating_string_infer_type: TSDataType::Float,
            nan_string_infer_type: TSDataType::Double,
        }
    }
}

/// Default encoding per `TSDataType` matching IoTDB 2.0.12 defaults.
pub fn default_encoding_for(dt: TSDataType) -> TSEncoding {
    match dt {
        TSDataType::Boolean => TSEncoding::Rle,
        TSDataType::Int32 | TSDataType::Int64 | TSDataType::Date | TSDataType::Timestamp => {
            TSEncoding::Ts2Diff
        }
        TSDataType::Float | TSDataType::Double => TSEncoding::Gorilla,
        TSDataType::Text | TSDataType::String | TSDataType::Blob => TSEncoding::Plain,
        TSDataType::Vector | TSDataType::Unknown | TSDataType::Object => TSEncoding::Plain,
    }
}

/// Infers a `TSDataType` from an untyped string value according to `TreeWriteConfig`.
pub fn infer_type_from_str(raw: &str, cfg: &TreeWriteConfig) -> TSDataType {
    let s = raw.trim();
    if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("false") {
        return cfg.boolean_string_infer_type;
    }
    if s.eq_ignore_ascii_case("nan") {
        return cfg.nan_string_infer_type;
    }
    if s.parse::<i64>().is_ok() {
        return cfg.integer_string_infer_type;
    }
    if s.parse::<f64>().is_ok() {
        return cfg.floating_string_infer_type;
    }
    TSDataType::Text
}

/// Parses a string value into a typed `TsValue`.
pub fn parse_str_as_type(raw: &str, dt: TSDataType) -> Result<TsValue> {
    let s = raw.trim();
    match dt {
        TSDataType::Boolean => {
            if s.eq_ignore_ascii_case("true") {
                Ok(TsValue::Boolean(true))
            } else if s.eq_ignore_ascii_case("false") {
                Ok(TsValue::Boolean(false))
            } else {
                Err(IoTDBError::status(
                    TSStatusCode::DataTypeMismatch,
                    format!("cannot parse '{raw}' as BOOLEAN"),
                ))
            }
        }
        TSDataType::Int32 | TSDataType::Date => {
            s.parse::<i32>().map(TsValue::Int32).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::DataTypeMismatch,
                    format!("cannot parse '{raw}' as {dt:?}"),
                )
            })
        }
        TSDataType::Int64 | TSDataType::Timestamp => {
            s.parse::<i64>().map(TsValue::Int64).map_err(|_| {
                IoTDBError::status(
                    TSStatusCode::DataTypeMismatch,
                    format!("cannot parse '{raw}' as {dt:?}"),
                )
            })
        }
        TSDataType::Float => s.parse::<f32>().map(TsValue::Float).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                format!("cannot parse '{raw}' as FLOAT"),
            )
        }),
        TSDataType::Double => s.parse::<f64>().map(TsValue::Double).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::DataTypeMismatch,
                format!("cannot parse '{raw}' as DOUBLE"),
            )
        }),
        TSDataType::Text | TSDataType::String => Ok(TsValue::Text(Binary::from_str_utf8(raw))),
        TSDataType::Blob | TSDataType::Object => Ok(TsValue::Blob(Binary::from_str_utf8(raw))),
        _ => Err(IoTDBError::status(
            TSStatusCode::DataTypeMismatch,
            format!("unsupported data type {dt:?}"),
        )),
    }
}

/// Coerces an incoming `TsValue` to `target` if compatible, or returns `DataTypeMismatch`.
fn coerce_value(val: TsValue, target: TSDataType) -> Result<TsValue> {
    match (val, target) {
        (v @ TsValue::Boolean(_), TSDataType::Boolean) => Ok(v),
        (v @ TsValue::Int32(_), TSDataType::Int32 | TSDataType::Date) => Ok(v),
        (TsValue::Int32(i), TSDataType::Int64 | TSDataType::Timestamp) => {
            Ok(TsValue::Int64(i as i64))
        }
        (TsValue::Int32(i), TSDataType::Float) => Ok(TsValue::Float(i as f32)),
        (TsValue::Int32(i), TSDataType::Double) => Ok(TsValue::Double(i as f64)),
        (v @ TsValue::Int64(_), TSDataType::Int64 | TSDataType::Timestamp) => Ok(v),
        (TsValue::Int64(i), TSDataType::Int32)
            if (i32::MIN as i64..=i32::MAX as i64).contains(&i) =>
        {
            Ok(TsValue::Int32(i as i32))
        }
        (TsValue::Int64(i), TSDataType::Float) => Ok(TsValue::Float(i as f32)),
        (TsValue::Int64(i), TSDataType::Double) => Ok(TsValue::Double(i as f64)),
        (v @ TsValue::Float(_), TSDataType::Float) => Ok(v),
        (TsValue::Float(f), TSDataType::Double) => Ok(TsValue::Double(f as f64)),
        (TsValue::Double(d), TSDataType::Float) => Ok(TsValue::Float(d as f32)),
        (v @ TsValue::Double(_), TSDataType::Double) => Ok(v),
        (v @ TsValue::Text(_), TSDataType::Text | TSDataType::String) => Ok(v),
        (
            TsValue::Text(b) | TsValue::String(b) | TsValue::Blob(b),
            TSDataType::Blob | TSDataType::Object,
        ) => Ok(TsValue::Blob(b)),
        (other, tgt) => Err(IoTDBError::status(
            TSStatusCode::DataTypeMismatch,
            format!("cannot coerce value {other:?} to {tgt:?}"),
        )),
    }
}

/// Ensures database and measurements exist in `schema` (auto-creating if configured) and
/// returns `(owning_database, resolved_measurement_schemas)`.
pub(crate) fn ensure_device_measurements(
    device_path: &PartialPath,
    measurements: &[String],
    inferred_types: &[Option<TSDataType>],
    is_aligned: bool,
    schema: &SchemaRegion,
    cfg: &TreeWriteConfig,
) -> Result<(String, Vec<MeasurementSchema>)> {
    if measurements.len() != inferred_types.len() {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "measurements and types length mismatch",
        ));
    }

    // 1. Ensure owning database exists.
    let db = match schema.find_database_for_path(device_path) {
        Some(db) => db,
        None => {
            if !cfg.enable_auto_create_schema {
                return Err(IoTDBError::status(
                    TSStatusCode::DatabaseNotExist,
                    format!("database does not exist for device {device_path}"),
                ));
            }
            let segs = device_path.nodes();
            if segs.len() < 2 || segs[0] != "root" {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalPath,
                    format!("illegal device path: {device_path}"),
                ));
            }
            let level = cfg.default_storage_group_level.max(1).min(segs.len() - 1);
            let db_path = PartialPath::from_nodes(segs[..=level].to_vec())?;
            let _ = schema.create_database(&db_path, None);
            db_path.to_string()
        }
    };

    // 1.5. Enforce per-database Space Quota before writing or activating schema.
    // Note: checked by callers via storage.check_database_space_quota(&db).
    // Auto-activate a mounted Schema Template on this device if one is set at or above it.
    let _ = schema.auto_activate_template_if_mounted(device_path)?;

    // 2. Check alignment conflict if device already exists.
    if let Some(existing_aligned) = schema.is_device_aligned(device_path) {
        if existing_aligned != is_aligned {
            return Err(IoTDBError::status(
                TSStatusCode::AlignedTimeseriesError,
                format!(
                    "device {device_path} alignment mismatch: existing={existing_aligned}, write={is_aligned}"
                ),
            ));
        }
    }

    // 3. Resolve or auto-create each measurement.
    let mut resolved = Vec::with_capacity(measurements.len());
    let mut to_create_aligned = Vec::new();
    for (meas, opt_dt) in measurements.iter().zip(inferred_types.iter()) {
        if let Some((info, _)) = schema.get_measurement(device_path, meas) {
            resolved.push(MeasurementSchema::new(
                info.name,
                info.data_type,
                info.encoding,
                info.compressor,
                None,
            ));
        } else {
            if !cfg.enable_auto_create_schema {
                return Err(IoTDBError::status(
                    TSStatusCode::PathNotExist,
                    format!("timeseries {device_path}.{meas} does not exist"),
                ));
            }
            let dt = opt_dt.unwrap_or(TSDataType::Text);
            let enc = default_encoding_for(dt);
            let comp = CompressionType::Snappy;
            if is_aligned {
                to_create_aligned.push(MeasurementSpec::new(meas.clone(), dt, enc, comp));
            } else {
                let full_path = device_path.concat_node(meas.clone());
                schema.create_timeseries(
                    &full_path,
                    MeasurementSpec::new(meas.clone(), dt, enc, comp),
                )?;
            }
            resolved.push(MeasurementSchema::new(meas.clone(), dt, enc, comp, None));
        }
    }

    if !to_create_aligned.is_empty() {
        schema.create_aligned_timeseries(device_path, to_create_aligned)?;
    }

    Ok((db, resolved))
}

/// Decoded `(types, values)` tuple from a binary Session record buffer.
pub type DecodedRecordValues = (Vec<Option<TSDataType>>, Vec<Option<TsValue>>);

/// Decodes IoTDB Session `values` binary buffer (`SessionUtils.getValueBuffer`):
/// for each measurement: 1 byte type tag (`TSDataType` or `0xFF`/null) + big-endian value.
pub fn decode_record_values_buffer(buf: &[u8], count: usize) -> Result<DecodedRecordValues> {
    let mut cur = buf;
    let mut types = Vec::with_capacity(count);
    let mut values = Vec::with_capacity(count);

    for _ in 0..count {
        let tag = read_u8_slice(&mut cur).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("truncated record values buffer: {e}"),
            )
        })?;
        // Java SessionUtils uses -1 (0xFF) or 100 for null values.
        if tag == 0xFF || tag == 100 {
            types.push(None);
            values.push(None);
            continue;
        }
        let dt = TSDataType::deserialize(tag).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!("invalid record value type tag {tag}: {e}"),
            )
        })?;
        let val = match dt {
            TSDataType::Boolean => TsValue::Boolean(read_u8_slice(&mut cur)? != 0),
            TSDataType::Int32 | TSDataType::Date => TsValue::Int32(read_i32_slice(&mut cur)?),
            TSDataType::Int64 | TSDataType::Timestamp => TsValue::Int64(read_i64_slice(&mut cur)?),
            TSDataType::Float => TsValue::Float(f32::from_bits(read_i32_slice(&mut cur)? as u32)),
            TSDataType::Double => TsValue::Double(f64::from_bits(read_i64_slice(&mut cur)? as u64)),
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                let len = read_i32_slice(&mut cur)?;
                if len < 0 || (len as usize) > cur.len() {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid binary length {len} in record buffer"),
                    ));
                }
                let bytes = cur[..len as usize].to_vec();
                cur = &cur[len as usize..];
                TsValue::Text(Binary::new(bytes))
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported record value type {other:?}"),
                ));
            }
        };
        types.push(Some(dt));
        values.push(Some(val));
    }

    Ok((types, values))
}

/// Core tree-model single-row write into `SchemaRegion` + `StorageEngine`.
#[allow(clippy::too_many_arguments)]
pub fn write_tree_row(
    prefix_path: &str,
    timestamp: i64,
    measurements: &[String],
    inferred_types: &[Option<TSDataType>],
    raw_values: Vec<Option<TsValue>>,
    is_aligned: bool,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    storage.check_writable()?;
    let device_path = PartialPath::parse(prefix_path)?;
    let (db, schemas) = ensure_device_measurements(
        &device_path,
        measurements,
        inferred_types,
        is_aligned,
        schema,
        cfg,
    )?;

    let mut coerced = Vec::with_capacity(raw_values.len());
    for (val_opt, m_schema) in raw_values.into_iter().zip(schemas.iter()) {
        match val_opt {
            None => coerced.push(None),
            Some(v) => coerced.push(Some(coerce_value(v, m_schema.data_type)?)),
        }
    }

    let dev_str = device_path.to_string();
    let trigger_cols = storage.triggers.has_triggers().then(|| {
        coerced
            .iter()
            .map(|v| vec![v.clone()])
            .collect::<Vec<Vec<Option<TsValue>>>>()
    });
    if let Some(ref cols) = trigger_cols {
        storage.triggers.fire_tree_write(
            TriggerEvent::BeforeInsert,
            &dev_str,
            measurements,
            &[timestamp],
            cols,
        )?;
    }

    let pipe_capture = storage.pipe_hub.has_listeners().then(|| {
        let dts: Vec<TSDataType> = schemas.iter().map(|s| s.data_type).collect();
        let cols: Vec<Vec<Option<TsValue>>> = coerced.iter().map(|v| vec![v.clone()]).collect();
        (dts, cols)
    });
    let node = InsertRowNode {
        plan_node_id: "0".to_string(),
        search_index: 0,
        device_path: dev_str.clone(),
        is_aligned,
        time: timestamp,
        schemas,
        values: coerced,
    };
    storage.check_database_space_quota(&db)?;
    let region = storage.get_or_open_tree_region(&db)?;
    iotdb_storage::DataRegion::write_with_group_commit(&region, &WritePlanNode::InsertRow(node))?;
    let _ = storage.maybe_auto_flush_throttled();
    if let Some(ref cols) = trigger_cols {
        storage.triggers.fire_tree_write(
            TriggerEvent::AfterInsert,
            &dev_str,
            measurements,
            &[timestamp],
            cols,
        )?;
    }
    if let Some((dts, cols)) = pipe_capture {
        storage.pipe_hub.publish_tree_write(
            &db,
            &dev_str,
            is_aligned,
            &[timestamp],
            measurements,
            &dts,
            &cols,
        );
    }
    Ok(())
}

/// 1. `insertRecord` RPC handler.
pub fn execute_tree_insert_record(
    req: &TsInsertRecordReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let measurements: Vec<String> = req.measurements.iter().map(|s| s.to_string()).collect();
    let (types, values) = decode_record_values_buffer(req.values.as_ref(), measurements.len())?;
    write_tree_row(
        req.prefix_path.as_str(),
        req.timestamp,
        &measurements,
        &types,
        values,
        req.is_aligned.unwrap_or(false),
        schema,
        storage,
        cfg,
    )
}

/// 2. `insertRecords` RPC handler.
pub fn execute_tree_insert_records(
    req: &TsInsertRecordsReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let is_aligned = req.is_aligned.unwrap_or(false);
    for i in 0..req.prefix_paths.len() {
        let measurements: Vec<String> = req.measurements_list[i]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let (types, values) =
            decode_record_values_buffer(req.values_list[i].as_ref(), measurements.len())?;
        write_tree_row(
            req.prefix_paths[i].as_str(),
            req.timestamps[i],
            &measurements,
            &types,
            values,
            is_aligned,
            schema,
            storage,
            cfg,
        )?;
    }
    Ok(())
}

/// 3. `insertRecordsOfOneDevice` RPC handler.
pub fn execute_tree_insert_records_of_one_device(
    req: &TsInsertRecordsOfOneDeviceReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let is_aligned = req.is_aligned.unwrap_or(false);
    for i in 0..req.timestamps.len() {
        let measurements: Vec<String> = req.measurements_list[i]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let (types, values) =
            decode_record_values_buffer(req.values_list[i].as_ref(), measurements.len())?;
        write_tree_row(
            req.prefix_path.as_str(),
            req.timestamps[i],
            &measurements,
            &types,
            values,
            is_aligned,
            schema,
            storage,
            cfg,
        )?;
    }
    Ok(())
}

/// 4. `insertStringRecord` RPC handler.
pub fn execute_tree_insert_string_record(
    req: &TsInsertStringRecordReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let measurements: Vec<String> = req.measurements.iter().map(|s| s.to_string()).collect();
    let values_str: Vec<String> = req.values.iter().map(|s| s.to_string()).collect();
    write_tree_string_row(
        req.prefix_path.as_str(),
        req.timestamp,
        &measurements,
        &values_str,
        req.is_aligned.unwrap_or(false),
        schema,
        storage,
        cfg,
    )
}

/// 5. `insertStringRecords` RPC handler.
pub fn execute_tree_insert_string_records(
    req: &TsInsertStringRecordsReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let is_aligned = req.is_aligned.unwrap_or(false);
    for i in 0..req.prefix_paths.len() {
        let measurements: Vec<String> = req.measurements_list[i]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let values_str: Vec<String> = req.values_list[i].iter().map(|s| s.to_string()).collect();
        write_tree_string_row(
            req.prefix_paths[i].as_str(),
            req.timestamps[i],
            &measurements,
            &values_str,
            is_aligned,
            schema,
            storage,
            cfg,
        )?;
    }
    Ok(())
}

/// 6. `insertStringRecordsOfOneDevice` RPC handler.
pub fn execute_tree_insert_string_records_of_one_device(
    req: &TsInsertStringRecordsOfOneDeviceReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let is_aligned = req.is_aligned.unwrap_or(false);
    for i in 0..req.timestamps.len() {
        let measurements: Vec<String> = req.measurements_list[i]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let values_str: Vec<String> = req.values_list[i].iter().map(|s| s.to_string()).collect();
        write_tree_string_row(
            req.prefix_path.as_str(),
            req.timestamps[i],
            &measurements,
            &values_str,
            is_aligned,
            schema,
            storage,
            cfg,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_tree_string_row(
    prefix_path: &str,
    timestamp: i64,
    measurements: &[String],
    values_str: &[String],
    is_aligned: bool,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    storage.check_writable()?;
    let device_path = PartialPath::parse(prefix_path)?;
    let inferred: Vec<Option<TSDataType>> = values_str
        .iter()
        .map(|s| Some(infer_type_from_str(s, cfg)))
        .collect();
    let (db, schemas) = ensure_device_measurements(
        &device_path,
        measurements,
        &inferred,
        is_aligned,
        schema,
        cfg,
    )?;

    let mut typed_vals = Vec::with_capacity(values_str.len());
    for (raw, m_schema) in values_str.iter().zip(schemas.iter()) {
        typed_vals.push(Some(parse_str_as_type(raw, m_schema.data_type)?));
    }

    let dev_str = device_path.to_string();
    let trigger_cols = storage.triggers.has_triggers().then(|| {
        typed_vals
            .iter()
            .map(|v| vec![v.clone()])
            .collect::<Vec<Vec<Option<TsValue>>>>()
    });
    if let Some(ref cols) = trigger_cols {
        storage.triggers.fire_tree_write(
            TriggerEvent::BeforeInsert,
            &dev_str,
            measurements,
            &[timestamp],
            cols,
        )?;
    }

    let pipe_capture = storage.pipe_hub.has_listeners().then(|| {
        let dts: Vec<TSDataType> = schemas.iter().map(|s| s.data_type).collect();
        let cols: Vec<Vec<Option<TsValue>>> = typed_vals.iter().map(|v| vec![v.clone()]).collect();
        (dts, cols)
    });
    let node = InsertRowNode {
        plan_node_id: "0".to_string(),
        search_index: 0,
        device_path: dev_str.clone(),
        is_aligned,
        time: timestamp,
        schemas,
        values: typed_vals,
    };
    storage.check_database_space_quota(&db)?;
    let region = storage.get_or_open_tree_region(&db)?;
    iotdb_storage::DataRegion::write_with_group_commit(&region, &WritePlanNode::InsertRow(node))?;
    let _ = storage.maybe_auto_flush_throttled();
    if let Some(ref cols) = trigger_cols {
        storage.triggers.fire_tree_write(
            TriggerEvent::AfterInsert,
            &dev_str,
            measurements,
            &[timestamp],
            cols,
        )?;
    }
    if let Some((dts, cols)) = pipe_capture {
        storage.pipe_hub.publish_tree_write(
            &db,
            &dev_str,
            is_aligned,
            &[timestamp],
            measurements,
            &dts,
            &cols,
        );
    }
    Ok(())
}

/// 7. `insertTablet` (tree-model) RPC handler.
pub fn execute_tree_insert_tablet(
    req: &TsInsertTabletReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let measurements: Vec<String> = req.measurements.iter().map(|s| s.to_string()).collect();
    write_tree_tablet_raw(
        req.prefix_path.as_str(),
        &measurements,
        &req.types,
        req.timestamps.as_ref(),
        req.values.as_ref(),
        req.size as usize,
        req.is_aligned.unwrap_or(false),
        schema,
        storage,
        cfg,
    )
}

/// 8. `insertTablets` (tree-model) RPC handler.
pub fn execute_tree_insert_tablets(
    req: &TsInsertTabletsReq,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let is_aligned = req.is_aligned.unwrap_or(false);
    for i in 0..req.prefix_paths.len() {
        let measurements: Vec<String> = req.measurements_list[i]
            .iter()
            .map(|s| s.to_string())
            .collect();
        write_tree_tablet_raw(
            req.prefix_paths[i].as_str(),
            &measurements,
            &req.types_list[i],
            req.timestamps_list[i].as_ref(),
            req.values_list[i].as_ref(),
            req.size_list[i] as usize,
            is_aligned,
            schema,
            storage,
            cfg,
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn write_tree_tablet_raw(
    prefix_path: &str,
    measurements: &[String],
    type_codes: &[i32],
    timestamps_buf: &[u8],
    values_buf: &[u8],
    row_count: usize,
    is_aligned: bool,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    if row_count == 0 {
        return Ok(());
    }
    storage.check_writable()?;
    let device_path = PartialPath::parse(prefix_path)?;

    // Decode timestamps.
    let mut ts_cur = timestamps_buf;
    let mut times = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        times.push(read_i64_slice(&mut ts_cur)?);
    }

    // Decode types & columns using IoTDB Tablet binary layout.
    let mut req_types = Vec::with_capacity(type_codes.len());
    for &t in type_codes {
        req_types.push(Some(TSDataType::deserialize(t as u8)?));
    }

    let (db, schemas) = ensure_device_measurements(
        &device_path,
        measurements,
        &req_types,
        is_aligned,
        schema,
        cfg,
    )?;

    let mut val_cur = values_buf;
    let mut columns = Vec::with_capacity(measurements.len());
    for (idx, m_schema) in schemas.iter().enumerate() {
        let wire_dt = req_types[idx].unwrap();
        let raw_vals = decode_tablet_column(&mut val_cur, wire_dt, row_count)?;
        let mut coerced = Vec::with_capacity(row_count);
        for v_opt in raw_vals {
            match v_opt {
                None => coerced.push(None),
                Some(v) => coerced.push(Some(coerce_value(v, m_schema.data_type)?)),
            }
        }
        columns.push(coerced);
    }

    let dev_str = device_path.to_string();
    let trigger_capture = storage
        .triggers
        .has_triggers()
        .then(|| (times.clone(), columns.clone()));
    if let Some((ref ts_ref, ref cols_ref)) = trigger_capture {
        storage.triggers.fire_tree_write(
            TriggerEvent::BeforeInsert,
            &dev_str,
            measurements,
            ts_ref,
            cols_ref,
        )?;
    }

    let pipe_capture = storage.pipe_hub.has_listeners().then(|| {
        let dts: Vec<TSDataType> = schemas.iter().map(|s| s.data_type).collect();
        (dts, times.clone(), columns.clone())
    });
    let node = InsertTabletNode {
        plan_node_id: "0".to_string(),
        search_index: 0,
        device_path: dev_str.clone(),
        is_aligned,
        times,
        schemas,
        columns,
    };
    storage.check_database_space_quota(&db)?;
    let region = storage.get_or_open_tree_region(&db)?;
    iotdb_storage::DataRegion::write_with_group_commit(
        &region,
        &WritePlanNode::InsertTablet(node),
    )?;
    let _ = storage.maybe_auto_flush_throttled();
    if let Some((ref ts_ref, ref cols_ref)) = trigger_capture {
        storage.triggers.fire_tree_write(
            TriggerEvent::AfterInsert,
            &dev_str,
            measurements,
            ts_ref,
            cols_ref,
        )?;
    }
    if let Some((dts, ts_copy, cols_copy)) = pipe_capture {
        storage.pipe_hub.publish_tree_write(
            &db,
            &dev_str,
            is_aligned,
            &ts_copy,
            measurements,
            &dts,
            &cols_copy,
        );
    }
    Ok(())
}

fn decode_tablet_column(
    cur: &mut &[u8],
    dt: TSDataType,
    row_count: usize,
) -> Result<Vec<Option<TsValue>>> {
    let mut raw = Vec::with_capacity(row_count);
    for _ in 0..row_count {
        let v = match dt {
            TSDataType::Boolean => TsValue::Boolean(read_u8_slice(cur)? != 0),
            TSDataType::Int32 | TSDataType::Date => TsValue::Int32(read_i32_slice(cur)?),
            TSDataType::Int64 | TSDataType::Timestamp => TsValue::Int64(read_i64_slice(cur)?),
            TSDataType::Float => TsValue::Float(f32::from_bits(read_i32_slice(cur)? as u32)),
            TSDataType::Double => TsValue::Double(f64::from_bits(read_i64_slice(cur)? as u64)),
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                let len = read_i32_slice(cur)?;
                if len < 0 || (len as usize) > cur.len() {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid tablet string length {len}"),
                    ));
                }
                let bytes = cur[..len as usize].to_vec();
                *cur = &cur[len as usize..];
                TsValue::Text(Binary::new(bytes))
            }
            other => {
                return Err(IoTDBError::status(
                    TSStatusCode::UnsupportedOperation,
                    format!("unsupported tablet column type {other:?}"),
                ));
            }
        };
        raw.push(v);
    }
    // Optional trailing null-bitmap flag (1 byte: 0 = no nulls, 1 = bitmap follows).
    let has_nulls = read_u8_slice(cur)? != 0;
    if has_nulls {
        let bitmap_bytes = row_count.div_ceil(8);
        if bitmap_bytes > cur.len() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "truncated tablet null bitmap",
            ));
        }
        let bm = &cur[..bitmap_bytes];
        *cur = &cur[bitmap_bytes..];
        let mut out = Vec::with_capacity(row_count);
        for (i, v) in raw.into_iter().enumerate() {
            let is_null = (bm[i / 8] & (1 << (i % 8))) != 0;
            out.push(if is_null { None } else { Some(v) });
        }
        Ok(out)
    } else {
        Ok(raw.into_iter().map(Some).collect())
    }
}

/// Executes tree-model DDL and `INSERT INTO root.xxx` SQL statements.
pub fn execute_tree_ddl_or_insert_sql(
    sql: &str,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    cfg: &TreeWriteConfig,
) -> Result<()> {
    let stmt = parse_tree_sql(sql)?;
    match stmt {
        TreeStatement::CreateDatabase {
            path,
            if_not_exists,
            ..
        } => {
            let p = PartialPath::parse(&path)?;
            match schema.create_database(&p, None) {
                Ok(()) => Ok(()),
                Err(e)
                    if if_not_exists && e.status_code() == TSStatusCode::DatabaseAlreadyExists =>
                {
                    Ok(())
                }
                Err(e) => Err(e),
            }
        }
        TreeStatement::DeleteDatabase { patterns } => {
            for pat in patterns {
                schema.delete_databases(&PartialPath::parse(&pat)?)?;
            }
            Ok(())
        }
        TreeStatement::CreateTimeseries {
            path,
            alias,
            data_type,
            encoding,
            compressor,
            tags,
            attributes,
            ..
        } => {
            let dt = parse_data_type_name(&data_type)?;
            let enc = match encoding {
                Some(e) => parse_encoding_name(&e)?,
                None => default_encoding_for(dt),
            };
            let comp = match compressor {
                Some(c) => parse_compressor_name(&c)?,
                None => CompressionType::Snappy,
            };
            let mut spec = MeasurementSpec::new(
                PartialPath::parse(&path)?.measurement().to_string(),
                dt,
                enc,
                comp,
            );
            spec.alias = alias;
            spec.tags = tags.into_iter().collect();
            spec.attributes = attributes.into_iter().collect();
            schema.create_timeseries(&PartialPath::parse(&path)?, spec)
        }
        TreeStatement::CreateAlignedTimeseries {
            device_path,
            measurements,
        } => {
            let mut specs = Vec::with_capacity(measurements.len());
            for m in measurements {
                let dt = parse_data_type_name(&m.data_type)?;
                let enc = match m.encoding {
                    Some(e) => parse_encoding_name(&e)?,
                    None => default_encoding_for(dt),
                };
                let comp = match m.compressor {
                    Some(c) => parse_compressor_name(&c)?,
                    None => CompressionType::Snappy,
                };
                let mut spec = MeasurementSpec::new(m.name, dt, enc, comp);
                spec.alias = m.alias;
                spec.tags = m.tags.into_iter().collect();
                spec.attributes = m.attributes.into_iter().collect();
                specs.push(spec);
            }
            schema.create_aligned_timeseries(&PartialPath::parse(&device_path)?, specs)
        }
        TreeStatement::DeleteTimeseries { patterns } => {
            for pat in patterns {
                schema.delete_timeseries(&PartialPath::parse(&pat)?)?;
            }
            Ok(())
        }
        TreeStatement::AlterTimeseries { path, op } => {
            let mut alter = AlterTimeseriesOp::default();
            match op {
                TreeAlterTimeseriesOp::Rename { old_key, new_key } => {
                    alter.rename = Some((old_key, new_key));
                }
                TreeAlterTimeseriesOp::Set(kvs) => {
                    alter.set = kvs.into_iter().collect();
                }
                TreeAlterTimeseriesOp::Drop(keys) => {
                    alter.drop = keys;
                }
                TreeAlterTimeseriesOp::AddTags(kvs) => {
                    alter.add_tags = kvs.into_iter().collect();
                }
                TreeAlterTimeseriesOp::AddAttributes(kvs) => {
                    alter.add_attributes = kvs.into_iter().collect();
                }
                TreeAlterTimeseriesOp::Upsert {
                    alias,
                    tags,
                    attributes,
                } => {
                    alter.upsert_alias = alias;
                    alter.add_tags = tags.into_iter().collect();
                    alter.add_attributes = attributes.into_iter().collect();
                }
            }
            schema.alter_timeseries(&PartialPath::parse(&path)?, alter)
        }
        TreeStatement::Insert {
            device_path,
            is_aligned,
            columns,
            rows,
        } => {
            if columns.is_empty() {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "INSERT column list cannot be empty",
                ));
            }
            let time_idx = columns
                .iter()
                .position(|c| c.eq_ignore_ascii_case("time") || c.eq_ignore_ascii_case("timestamp"))
                .ok_or_else(|| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        "tree-model INSERT requires a 'time' or 'timestamp' column",
                    )
                })?;
            let meas_cols: Vec<(usize, String)> = columns
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != time_idx)
                .map(|(i, c)| (i, c.clone()))
                .collect();
            let meas_names: Vec<String> = meas_cols.iter().map(|(_, n)| n.clone()).collect();

            for row in rows {
                if row.len() != columns.len() {
                    return Err(IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!(
                            "INSERT row value count {} does not match column count {}",
                            row.len(),
                            columns.len()
                        ),
                    ));
                }
                let ts = match &row[time_idx] {
                    TreeLiteral::Int(t) => *t,
                    other => {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid timestamp literal {other:?}"),
                        ))
                    }
                };
                let mut types = Vec::with_capacity(meas_cols.len());
                let mut vals = Vec::with_capacity(meas_cols.len());
                for (idx, _) in &meas_cols {
                    match &row[*idx] {
                        TreeLiteral::Null => {
                            types.push(None);
                            vals.push(None);
                        }
                        TreeLiteral::Bool(b) => {
                            types.push(Some(TSDataType::Boolean));
                            vals.push(Some(TsValue::Boolean(*b)));
                        }
                        TreeLiteral::Int(i) => {
                            types.push(Some(cfg.integer_string_infer_type));
                            vals.push(Some(TsValue::Int64(*i)));
                        }
                        TreeLiteral::Float(f) => {
                            types.push(Some(cfg.floating_string_infer_type));
                            vals.push(Some(TsValue::Double(*f)));
                        }
                        TreeLiteral::String(s) => {
                            types.push(Some(TSDataType::Text));
                            vals.push(Some(TsValue::Text(Binary::from_str_utf8(s))));
                        }
                        TreeLiteral::Raw(r) => {
                            let dt = infer_type_from_str(r, cfg);
                            types.push(Some(dt));
                            vals.push(Some(parse_str_as_type(r, dt)?));
                        }
                    }
                }
                write_tree_row(
                    &device_path,
                    ts,
                    &meas_names,
                    &types,
                    vals,
                    is_aligned,
                    schema,
                    storage,
                    cfg,
                )?;
            }
            Ok(())
        }
        TreeStatement::DeleteData {
            paths,
            where_clause,
        } => {
            let (start_time, end_time) = parse_tree_delete_time_range(where_clause.as_deref())?;
            if start_time > end_time {
                return Ok(());
            }
            execute_tree_delete_data(
                &paths,
                start_time,
                end_time,
                schema,
                storage,
                &TreeLastCache::new(),
            )
        }
        TreeStatement::SetTtl { path, ttl } => {
            let ttl_trim = ttl.trim().trim_matches('\'').trim_matches('"');
            let ttl_ms = if ttl_trim.eq_ignore_ascii_case("INF")
                || ttl_trim.eq_ignore_ascii_case("INFINITY")
            {
                i64::MAX
            } else {
                ttl_trim.parse::<i64>().map_err(|_| {
                    IoTDBError::status(
                        TSStatusCode::IllegalParameter,
                        format!("invalid TTL value '{ttl}'"),
                    )
                })?
            };
            storage.set_ttl(path, ttl_ms);
            Ok(())
        }
        TreeStatement::UnsetTtl { path } => {
            storage.set_ttl(path, i64::MAX);
            Ok(())
        }
        TreeStatement::Flush { .. } => {
            storage.flush_all()?;
            Ok(())
        }
        _ => Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("statement is not a tree DDL/INSERT statement: {sql}"),
        )),
    }
}

fn parse_tree_delete_time_range(where_clause: Option<&str>) -> Result<(i64, i64)> {
    let Some(raw) = where_clause.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok((i64::MIN, i64::MAX));
    };
    let mut start = i64::MIN;
    let mut end = i64::MAX;
    let upper = raw.to_ascii_uppercase();
    if upper.contains(" OR ") || upper.contains("||") {
        return Err(IoTDBError::status(
            TSStatusCode::UnsupportedOperation,
            format!("OR predicate not supported in Tree DELETE WHERE: '{raw}'"),
        ));
    }
    // Split on AND / &&
    let mut parts = Vec::new();
    let mut cur = String::new();
    for tok in raw.split_whitespace() {
        if tok.eq_ignore_ascii_case("AND") || tok == "&&" {
            if !cur.trim().is_empty() {
                parts.push(cur.trim().to_string());
                cur.clear();
            }
        } else {
            if !cur.is_empty() {
                cur.push(' ');
            }
            cur.push_str(tok);
        }
    }
    if !cur.trim().is_empty() {
        parts.push(cur.trim().to_string());
    }
    for part in parts {
        let p = part.trim().trim_matches(|c| c == '(' || c == ')').trim();
        let mut matched = false;
        for sym in [">=", "<=", "==", "=", ">", "<"] {
            if let Some(idx) = p.find(sym) {
                let lhs = p[..idx].trim();
                let rhs = p[idx + sym.len()..].trim();
                if !lhs.eq_ignore_ascii_case("time") && !lhs.eq_ignore_ascii_case("timestamp") {
                    return Err(IoTDBError::status(
                        TSStatusCode::UnsupportedOperation,
                        format!("Tree DELETE WHERE only supports time predicates, got '{p}'"),
                    ));
                }
                let compact = if let Some(rest) = rhs.strip_prefix('-') {
                    format!("-{}", rest.trim())
                } else {
                    rhs.to_string()
                };
                let ts: i64 = compact.parse().map_err(|_| {
                    IoTDBError::status(
                        TSStatusCode::SemanticError,
                        format!("invalid timestamp literal in Tree DELETE WHERE: '{rhs}'"),
                    )
                })?;
                match sym {
                    ">=" => start = start.max(ts),
                    ">" => start = start.max(ts.saturating_add(1)),
                    "<=" => end = end.min(ts),
                    "<" => end = end.min(ts.saturating_sub(1)),
                    "=" | "==" => {
                        start = start.max(ts);
                        end = end.min(ts);
                    }
                    _ => unreachable!(),
                }
                matched = true;
                break;
            }
        }
        if !matched {
            return Err(IoTDBError::status(
                TSStatusCode::UnsupportedOperation,
                format!("unsupported Tree DELETE WHERE predicate: '{p}'"),
            ));
        }
    }
    Ok((start, end))
}

/// Native Thrift `createTimeseries` RPC helper (reusing `SchemaRegion`).
pub fn execute_tree_create_timeseries(
    req: &TsCreateTimeseriesReq,
    schema: &SchemaRegion,
) -> Result<()> {
    let path = PartialPath::parse(req.path.as_str())?;
    let dt = TSDataType::deserialize(req.data_type as u8)?;
    let enc = TSEncoding::deserialize(req.encoding as u8)?;
    let comp = CompressionType::deserialize(req.compressor as u8)?;
    let mut spec = MeasurementSpec::new(path.measurement().to_string(), dt, enc, comp);
    spec.alias = req.measurement_alias.as_ref().map(|s| s.to_string());
    if let Some(ref tags) = req.tags {
        spec.tags = tags
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
    }
    if let Some(ref attrs) = req.attributes {
        spec.attributes = attrs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
    }
    schema.create_timeseries(&path, spec)
}

/// Native Thrift `createAlignedTimeseries` RPC helper (reusing `SchemaRegion`).
pub fn execute_tree_create_aligned_timeseries(
    req: &TsCreateAlignedTimeseriesReq,
    schema: &SchemaRegion,
) -> Result<()> {
    let n = req.measurements.len();
    if req.data_types.len() != n || req.encodings.len() != n || req.compressors.len() != n {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "createAlignedTimeseries measurements/dataTypes/encodings/compressors length mismatch",
        ));
    }
    let dev = PartialPath::parse(req.prefix_path.as_str())?;
    let mut specs = Vec::with_capacity(n);
    for i in 0..n {
        let dt = TSDataType::deserialize(req.data_types[i] as u8)?;
        let enc = TSEncoding::deserialize(req.encodings[i] as u8)?;
        let comp = CompressionType::deserialize(req.compressors[i] as u8)?;
        let mut spec = MeasurementSpec::new(req.measurements[i].to_string(), dt, enc, comp);
        if let Some(ref aliases) = req.measurement_alias {
            spec.alias = aliases
                .get(i)
                .map(|s| s.to_string())
                .filter(|s| !s.is_empty());
        }
        if let Some(ref tags_list) = req.tags_list {
            if let Some(tags) = tags_list.get(i) {
                spec.tags = tags
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
            }
        }
        if let Some(ref attrs_list) = req.attributes_list {
            if let Some(attrs) = attrs_list.get(i) {
                spec.attributes = attrs
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
            }
        }
        specs.push(spec);
    }
    schema.create_aligned_timeseries(&dev, specs)
}

/// Native Thrift `createMultiTimeseries` RPC helper returning per-series statuses.
pub fn execute_tree_create_multi_timeseries(
    req: &TsCreateMultiTimeseriesReq,
    schema: &SchemaRegion,
) -> Result<(bool, Vec<TsStatus>)> {
    let n = req.paths.len();
    if req.data_types.len() != n || req.encodings.len() != n || req.compressors.len() != n {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            "createMultiTimeseries paths/dataTypes/encodings/compressors length mismatch",
        ));
    }
    let mut all_ok = true;
    let mut sub = Vec::with_capacity(n);
    for i in 0..n {
        let single = TsCreateTimeseriesReq {
            session_id: req.session_id,
            path: req.paths[i].clone(),
            data_type: req.data_types[i],
            encoding: req.encodings[i],
            compressor: req.compressors[i],
            props: req.props_list.as_ref().and_then(|v| v.get(i).cloned()),
            tags: req.tags_list.as_ref().and_then(|v| v.get(i).cloned()),
            attributes: req.attributes_list.as_ref().and_then(|v| v.get(i).cloned()),
            measurement_alias: req
                .measurement_alias_list
                .as_ref()
                .and_then(|v| v.get(i).cloned()),
        };
        match execute_tree_create_timeseries(&single, schema) {
            Ok(()) => sub.push(TsStatus {
                code: TSStatusCode::SuccessStatus.code(),
                ..Default::default()
            }),
            Err(e) => {
                all_ok = false;
                sub.push(TsStatus {
                    code: e.status_code().code(),
                    message: Some(e.to_string().into()),
                    ..Default::default()
                });
            }
        }
    }
    Ok((all_ok, sub))
}

/// Native Thrift `deleteData` RPC helper (writes `DeleteDataNode` to matching tree `DataRegion`s
/// and invalidates `TreeLastCache`).
pub fn execute_tree_delete_data(
    paths: &[String],
    start_time: i64,
    end_time: i64,
    schema: &SchemaRegion,
    storage: &StorageEngine,
    last_cache: &TreeLastCache,
) -> Result<()> {
    storage.check_writable()?;
    let mut by_db: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for raw in paths {
        let pat = PartialPath::parse(raw)?;
        let matched = schema.show_timeseries(&pat, false, None)?;
        if matched.is_empty() {
            if let Some(db) = schema.find_database_for_path(&pat) {
                by_db.entry(db).or_default().push(raw.clone());
            }
        } else {
            for ts_info in matched {
                last_cache.invalidate(&ts_info.full_path);
                by_db
                    .entry(ts_info.database)
                    .or_default()
                    .push(ts_info.full_path);
            }
        }
    }
    for (db, db_paths) in by_db {
        let node = DeleteDataNode {
            plan_node_id: "0".to_string(),
            search_index: 0,
            paths: db_paths,
            start_time,
            end_time,
        };
        let region = storage.get_or_open_tree_region(&db)?;
        region.lock().write(&WritePlanNode::DeleteData(node))?;
    }
    Ok(())
}

fn parse_data_type_name(name: &str) -> Result<TSDataType> {
    match name.to_ascii_uppercase().as_str() {
        "BOOLEAN" => Ok(TSDataType::Boolean),
        "INT32" => Ok(TSDataType::Int32),
        "INT64" => Ok(TSDataType::Int64),
        "FLOAT" => Ok(TSDataType::Float),
        "DOUBLE" => Ok(TSDataType::Double),
        "TEXT" => Ok(TSDataType::Text),
        "STRING" => Ok(TSDataType::String),
        "BLOB" => Ok(TSDataType::Blob),
        "OBJECT" => Ok(TSDataType::Object),
        "TIMESTAMP" => Ok(TSDataType::Timestamp),
        "DATE" => Ok(TSDataType::Date),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unknown data type '{other}'"),
        )),
    }
}

fn parse_encoding_name(name: &str) -> Result<TSEncoding> {
    match name.to_ascii_uppercase().as_str() {
        "PLAIN" => Ok(TSEncoding::Plain),
        "RLE" => Ok(TSEncoding::Rle),
        "TS_2DIFF" => Ok(TSEncoding::Ts2Diff),
        "GORILLA" => Ok(TSEncoding::Gorilla),
        "DICTIONARY" => Ok(TSEncoding::Dictionary),
        "ZIGZAG" => Ok(TSEncoding::Zigzag),
        "CHIMP" => Ok(TSEncoding::Chimp),
        "SPRINTZ" => Ok(TSEncoding::Sprintz),
        "RLBE" => Ok(TSEncoding::Rlbe),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unknown encoding '{other}'"),
        )),
    }
}

fn parse_compressor_name(name: &str) -> Result<CompressionType> {
    match name.to_ascii_uppercase().as_str() {
        "UNCOMPRESSED" => Ok(CompressionType::Uncompressed),
        "SNAPPY" => Ok(CompressionType::Snappy),
        "GZIP" => Ok(CompressionType::Gzip),
        "LZ4" => Ok(CompressionType::Lz4),
        "ZSTD" => Ok(CompressionType::Zstd),
        "LZMA2" => Ok(CompressionType::Lzma2),
        other => Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("unknown compressor '{other}'"),
        )),
    }
}

/// Helper to encode a typed record into the IoTDB Session `values` binary wire format
/// (useful for tests and internal forwarding).
pub fn encode_record_values_buffer(values: &[Option<TsValue>]) -> Vec<u8> {
    let mut out = Vec::new();
    for v_opt in values {
        match v_opt {
            None => out.push(0xFF),
            Some(TsValue::Boolean(b)) => {
                out.push(TSDataType::Boolean.serialize());
                out.push(u8::from(*b));
            }
            Some(TsValue::Int32(i)) => {
                out.push(TSDataType::Int32.serialize());
                out.extend_from_slice(&i.to_be_bytes());
            }
            Some(TsValue::Int64(i)) => {
                out.push(TSDataType::Int64.serialize());
                out.extend_from_slice(&i.to_be_bytes());
            }
            Some(TsValue::Float(f)) => {
                out.push(TSDataType::Float.serialize());
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            Some(TsValue::Double(d)) => {
                out.push(TSDataType::Double.serialize());
                out.extend_from_slice(&d.to_bits().to_be_bytes());
            }
            Some(TsValue::Text(b)) => {
                out.push(TSDataType::Text.serialize());
                out.extend_from_slice(&(b.values().len() as i32).to_be_bytes());
                out.extend_from_slice(b.values());
            }
            Some(TsValue::String(b)) => {
                out.push(TSDataType::String.serialize());
                out.extend_from_slice(&(b.values().len() as i32).to_be_bytes());
                out.extend_from_slice(b.values());
            }
            Some(TsValue::Blob(b)) => {
                out.push(TSDataType::Blob.serialize());
                out.extend_from_slice(&(b.values().len() as i32).to_be_bytes());
                out.extend_from_slice(b.values());
            }
            Some(TsValue::Date(d)) => {
                out.push(TSDataType::Date.serialize());
                out.extend_from_slice(&d.to_be_bytes());
            }
            Some(TsValue::Timestamp(t)) => {
                out.push(TSDataType::Timestamp.serialize());
                out.extend_from_slice(&t.to_be_bytes());
            }
        }
    }
    out
}

/// Helper to encode a single tablet column into the IoTDB Session `values` binary wire format.
pub fn encode_tablet_column(dt: TSDataType, values: &[Option<TsValue>]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut has_null = false;
    for v_opt in values {
        if v_opt.is_none() {
            has_null = true;
        }
        match dt {
            TSDataType::Boolean => {
                let b = match v_opt {
                    Some(TsValue::Boolean(v)) => u8::from(*v),
                    _ => 0,
                };
                out.push(b);
            }
            TSDataType::Int32 | TSDataType::Date => {
                let i = match v_opt {
                    Some(TsValue::Int32(v)) => *v,
                    _ => 0,
                };
                out.extend_from_slice(&i.to_be_bytes());
            }
            TSDataType::Int64 | TSDataType::Timestamp => {
                let i = match v_opt {
                    Some(TsValue::Int64(v)) => *v,
                    _ => 0,
                };
                out.extend_from_slice(&i.to_be_bytes());
            }
            TSDataType::Float => {
                let f = match v_opt {
                    Some(TsValue::Float(v)) => *v,
                    _ => 0.0,
                };
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            TSDataType::Double => {
                let d = match v_opt {
                    Some(TsValue::Double(v)) => *v,
                    _ => 0.0,
                };
                out.extend_from_slice(&d.to_bits().to_be_bytes());
            }
            TSDataType::Text | TSDataType::String | TSDataType::Blob | TSDataType::Object => {
                let bytes = match v_opt {
                    Some(TsValue::Text(b)) => b.values(),
                    _ => &[],
                };
                out.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                out.extend_from_slice(bytes);
            }
            _ => {}
        }
    }
    if has_null {
        out.push(1);
        let mut bm = vec![0u8; values.len().div_ceil(8)];
        for (i, v) in values.iter().enumerate() {
            if v.is_none() {
                bm[i / 8] |= 1 << (i % 8);
            }
        }
        out.extend_from_slice(&bm);
    } else {
        out.push(0);
    }
    out
}

/// Summary of a tree-model metadata snapshot (useful for diagnostics).
pub fn tree_schema_summary(schema: &SchemaRegion) -> Result<BTreeMap<String, usize>> {
    let root = PartialPath::parse("root.**")?;
    let mut map = BTreeMap::new();
    map.insert("databases".to_string(), schema.list_databases(&root).len());
    map.insert("devices".to_string(), schema.count_devices(&root, false)?);
    map.insert(
        "timeseries".to_string(),
        schema.count_timeseries(&root, false, None)?,
    );
    Ok(map)
}
