// Ported from:
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/template/ClusterTemplateManager.java
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/persistence/schema/TemplateTable.java

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, PartialPath, Result, TSStatusCode};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::mtree::{match_pattern_nodes, MeasurementSpec};
use super::persistence::SchemaRegion;

/// Metadata definition of an IoTDB Device Template (`Template.java`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceTemplate {
    pub id: i32,
    pub name: String,
    pub is_aligned: bool,
    pub measurements: BTreeMap<String, MeasurementSpec>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct TemplateTableState {
    next_id: i32,
    /// `template_name -> DeviceTemplate`
    templates: BTreeMap<String, DeviceTemplate>,
    /// `mount_path -> template_name`
    mount_points: BTreeMap<String, String>,
    /// `activated_device_path -> template_name`
    activated_devices: BTreeMap<String, String>,
}

/// Manages IoTDB Device Templates (Schema Templates): CRUD, mount/unmount,
/// activation/deactivation on `SchemaRegion`, and atomic disk persistence.
pub struct TemplateManager {
    snapshot_path: Option<PathBuf>,
    state: RwLock<TemplateTableState>,
}

impl Default for TemplateManager {
    fn default() -> Self {
        Self::new_in_memory()
    }
}

impl TemplateManager {
    pub fn new_in_memory() -> Self {
        Self {
            snapshot_path: None,
            state: RwLock::new(TemplateTableState {
                next_id: 1,
                ..Default::default()
            }),
        }
    }

    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir).map_err(|e| {
            IoTDBError::status(TSStatusCode::InternalServerError, format!("mkdir: {e}"))
        })?;
        let snap = dir.join("templates.snapshot");
        let state = if snap.exists() {
            let bytes = fs::read(&snap).map_err(|e| {
                IoTDBError::status(TSStatusCode::InternalServerError, format!("read snap: {e}"))
            })?;
            serde_json::from_slice(&bytes).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::MetadataError,
                    format!("decode templates: {e}"),
                )
            })?
        } else {
            TemplateTableState {
                next_id: 1,
                ..Default::default()
            }
        };
        Ok(Self {
            snapshot_path: Some(snap),
            state: RwLock::new(state),
        })
    }

    fn persist_locked(&self, state: &TemplateTableState) -> Result<()> {
        let Some(ref snap) = self.snapshot_path else {
            return Ok(());
        };
        let tmp = snap.with_extension("snapshot.tmp");
        let bytes = serde_json::to_vec(state).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::MetadataError,
                format!("encode templates: {e}"),
            )
        })?;
        fs::write(&tmp, &bytes).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write snap: {e}"),
            )
        })?;
        fs::rename(&tmp, snap).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("rename snap: {e}"),
            )
        })?;
        Ok(())
    }

    /// `CREATE DEVICE TEMPLATE <name> [ALIGNED] (...)`
    pub fn create_template(
        &self,
        name: impl Into<String>,
        is_aligned: bool,
        specs: Vec<MeasurementSpec>,
    ) -> Result<DeviceTemplate> {
        let name = name.into();
        if specs.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::CreateTemplateError,
                "device template must contain at least one measurement",
            ));
        }
        let mut guard = self.state.write();
        if guard.templates.contains_key(&name) {
            return Err(IoTDBError::status(
                TSStatusCode::DuplicatedTemplate,
                format!("template '{name}' already exists"),
            ));
        }
        let mut measurements = BTreeMap::new();
        for spec in specs {
            if measurements.contains_key(&spec.name) {
                return Err(IoTDBError::status(
                    TSStatusCode::CreateTemplateError,
                    format!("duplicate measurement '{}' in template '{name}'", spec.name),
                ));
            }
            measurements.insert(spec.name.clone(), spec);
        }
        let id = guard.next_id;
        guard.next_id += 1;
        let tpl = DeviceTemplate {
            id,
            name: name.clone(),
            is_aligned,
            measurements,
        };
        guard.templates.insert(name, tpl.clone());
        self.persist_locked(&guard)?;
        Ok(tpl)
    }

    /// `SHOW DEVICE TEMPLATES`
    pub fn show_templates(&self) -> Vec<DeviceTemplate> {
        self.state.read().templates.values().cloned().collect()
    }

    pub fn get_template(&self, name: &str) -> Option<DeviceTemplate> {
        self.state.read().templates.get(name).cloned()
    }

    /// `DROP DEVICE TEMPLATE <name>`
    pub fn drop_template(&self, name: &str) -> Result<()> {
        let mut guard = self.state.write();
        if !guard.templates.contains_key(name) {
            return Err(IoTDBError::status(
                TSStatusCode::UndefinedTemplate,
                format!("template '{name}' does not exist"),
            ));
        }
        if guard.mount_points.values().any(|t| t == name)
            || guard.activated_devices.values().any(|t| t == name)
        {
            return Err(IoTDBError::status(
                TSStatusCode::TemplateIsInUse,
                format!("template '{name}' is still set or activated on paths"),
            ));
        }
        guard.templates.remove(name);
        self.persist_locked(&guard)?;
        Ok(())
    }

    /// `ALTER DEVICE TEMPLATE <name> APPEND (...)`
    /// Appends measurements to the template and propagates them to all currently activated devices.
    pub fn alter_template_append(
        &self,
        name: &str,
        new_specs: Vec<MeasurementSpec>,
        schema: &SchemaRegion,
    ) -> Result<()> {
        let mut guard = self.state.write();
        let tpl = guard.templates.get_mut(name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UndefinedTemplate,
                format!("template '{name}' does not exist"),
            )
        })?;
        for spec in &new_specs {
            if tpl.measurements.contains_key(&spec.name) {
                return Err(IoTDBError::status(
                    TSStatusCode::MeasurementAlreadyExistsInTemplate,
                    format!(
                        "measurement '{}' already exists in template '{name}'",
                        spec.name
                    ),
                ));
            }
        }
        let is_aligned = tpl.is_aligned;
        for spec in &new_specs {
            tpl.measurements.insert(spec.name.clone(), spec.clone());
        }

        // Propagate appended measurements to all activated devices.
        let devices: Vec<String> = guard
            .activated_devices
            .iter()
            .filter(|(_, t)| t.as_str() == name)
            .map(|(d, _)| d.clone())
            .collect();
        for dev in devices {
            let dev_path = PartialPath::parse(&dev)?;
            if is_aligned {
                schema.create_aligned_timeseries(&dev_path, new_specs.clone())?;
            } else {
                for spec in &new_specs {
                    let full = dev_path.concat_node(spec.name.clone());
                    schema.create_timeseries(&full, spec.clone())?;
                }
            }
        }

        self.persist_locked(&guard)?;
        Ok(())
    }

    /// `SET DEVICE TEMPLATE <name> TO <mount_path>`
    pub fn set_template(&self, name: &str, mount_path: &PartialPath) -> Result<()> {
        let mount_str = mount_path.to_string();
        let mut guard = self.state.write();
        if !guard.templates.contains_key(name) {
            return Err(IoTDBError::status(
                TSStatusCode::UndefinedTemplate,
                format!("template '{name}' does not exist"),
            ));
        }
        // Check ancestor/descendant conflict with any existing mount point.
        for (existing_path, existing_tpl) in &guard.mount_points {
            if existing_path == &mount_str || is_ancestor_or_descendant(existing_path, &mount_str) {
                return Err(IoTDBError::status(
                    TSStatusCode::DifferentTemplate,
                    format!(
                        "mount path '{mount_str}' conflicts with template '{existing_tpl}' already set on '{existing_path}'"
                    ),
                ));
            }
        }
        guard.mount_points.insert(mount_str, name.to_string());
        self.persist_locked(&guard)?;
        Ok(())
    }

    /// `UNSET DEVICE TEMPLATE <name> FROM <mount_path>`
    pub fn unset_template(&self, name: &str, mount_path: &PartialPath) -> Result<()> {
        let mount_str = mount_path.to_string();
        let mut guard = self.state.write();
        match guard.mount_points.get(&mount_str) {
            Some(existing) if existing == name => {}
            _ => {
                return Err(IoTDBError::status(
                    TSStatusCode::TemplateNotSet,
                    format!("template '{name}' is not set on '{mount_str}'"),
                ));
            }
        }
        // Reject if any device under mount_str is still activated.
        let prefix = format!("{mount_str}.");
        if guard
            .activated_devices
            .iter()
            .any(|(d, t)| t == name && (d == &mount_str || d.starts_with(&prefix)))
        {
            return Err(IoTDBError::status(
                TSStatusCode::TemplateIsInUse,
                format!("template '{name}' is still activated under '{mount_str}'"),
            ));
        }
        guard.mount_points.remove(&mount_str);
        self.persist_locked(&guard)?;
        Ok(())
    }

    /// `SHOW PATHS SET DEVICE TEMPLATE <name>`
    pub fn show_paths_set_template(&self, name: &str) -> Vec<String> {
        self.state
            .read()
            .mount_points
            .iter()
            .filter(|(_, t)| t.as_str() == name)
            .map(|(p, _)| p.clone())
            .collect()
    }

    /// `CREATE TIMESERIES USING DEVICE TEMPLATE ON <device_path>` (Activate template on device).
    pub fn activate_template(
        &self,
        device_path: &PartialPath,
        schema: &SchemaRegion,
    ) -> Result<String> {
        let dev_str = device_path.to_string();
        let mut guard = self.state.write();

        // Find the mounted template whose path is an ancestor (or exact match) of device_path.
        let tpl_name = guard
            .mount_points
            .iter()
            .find(|(mp, _)| dev_str == **mp || dev_str.starts_with(&format!("{mp}.")))
            .map(|(_, t)| t.clone())
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::TemplateNotSet,
                    format!("no device template is set on or above '{dev_str}'"),
                )
            })?;

        if guard.activated_devices.contains_key(&dev_str) {
            return Ok(tpl_name);
        }

        let tpl = guard.templates[&tpl_name].clone();
        let specs: Vec<MeasurementSpec> = tpl.measurements.values().cloned().collect();
        if tpl.is_aligned {
            schema.create_aligned_timeseries(device_path, specs)?;
        } else {
            for spec in specs {
                let full = device_path.concat_node(spec.name.clone());
                schema.create_timeseries(&full, spec)?;
            }
        }

        guard.activated_devices.insert(dev_str, tpl_name.clone());
        self.persist_locked(&guard)?;
        Ok(tpl_name)
    }

    /// `DEACTIVATE DEVICE TEMPLATE <name> FROM <pattern>`
    pub fn deactivate_template(
        &self,
        name: &str,
        pattern: &PartialPath,
        schema: &SchemaRegion,
    ) -> Result<Vec<String>> {
        let mut guard = self.state.write();
        let tpl = guard
            .templates
            .get(name)
            .ok_or_else(|| {
                IoTDBError::status(
                    TSStatusCode::UndefinedTemplate,
                    format!("template '{name}' does not exist"),
                )
            })?
            .clone();

        let mut matched_devices = BTreeSet::new();
        for (dev, t) in &guard.activated_devices {
            if t != name {
                continue;
            }
            let dev_p = PartialPath::parse(dev)?;
            if match_pattern_nodes(pattern.nodes(), dev_p.nodes(), false) {
                matched_devices.insert(dev.clone());
            }
        }
        if matched_devices.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::TemplateNotActivated,
                format!("template '{name}' is not activated on paths matching '{pattern}'"),
            ));
        }

        for dev in &matched_devices {
            let dev_p = PartialPath::parse(dev)?;
            for meas_name in tpl.measurements.keys() {
                let full = dev_p.concat_node(meas_name.clone());
                let _ = schema.delete_timeseries(&full);
            }
            guard.activated_devices.remove(dev);
        }

        self.persist_locked(&guard)?;
        Ok(matched_devices.into_iter().collect())
    }

    /// `SHOW PATHS USING DEVICE TEMPLATE <name>`
    pub fn show_paths_using_template(&self, name: &str) -> Vec<String> {
        self.state
            .read()
            .activated_devices
            .iter()
            .filter(|(_, t)| t.as_str() == name)
            .map(|(d, _)| d.clone())
            .collect()
    }

    /// Returns `true` if any template is mounted at or above `device_path`.
    pub fn has_mounted_template_for(&self, device_path: &PartialPath) -> bool {
        let dev_str = device_path.to_string();
        let guard = self.state.read();
        guard
            .mount_points
            .keys()
            .any(|mp| dev_str == *mp || dev_str.starts_with(&format!("{mp}.")))
    }

    /// Returns `true` if a template is already activated on `device_path`.
    pub fn is_activated(&self, device_path: &PartialPath) -> bool {
        let dev_str = device_path.to_string();
        self.state.read().activated_devices.contains_key(&dev_str)
    }

    /// Returns all `(mount_path, template_name)` pairs.
    pub fn show_all_mount_points(&self) -> Vec<(String, String)> {
        self.state
            .read()
            .mount_points
            .iter()
            .map(|(p, t)| (p.clone(), t.clone()))
            .collect()
    }

    /// Removes a measurement from a template if the template is not currently in use.
    pub fn prune_template(&self, name: &str, measurement: &str) -> Result<()> {
        let mut guard = self.state.write();
        if guard.mount_points.values().any(|t| t == name)
            || guard.activated_devices.values().any(|t| t == name)
        {
            return Err(IoTDBError::status(
                TSStatusCode::TemplateIsInUse,
                format!("cannot prune template '{name}' while it is set or activated"),
            ));
        }
        let tpl = guard.templates.get_mut(name).ok_or_else(|| {
            IoTDBError::status(
                TSStatusCode::UndefinedTemplate,
                format!("template '{name}' does not exist"),
            )
        })?;
        if tpl.measurements.remove(measurement).is_none() {
            return Err(IoTDBError::status(
                TSStatusCode::PathNotExist,
                format!("measurement '{measurement}' not found in template '{name}'"),
            ));
        }
        self.persist_locked(&guard)?;
        Ok(())
    }
}

/// Encodes a schema template into the Apache IoTDB Java client wire format
/// (`org.apache.iotdb.isession.template.Template.serialize(OutputStream)`).
pub fn encode_client_serialized_template(
    name: &str,
    is_aligned: bool,
    specs: &[MeasurementSpec],
) -> Vec<u8> {
    let mut out = Vec::new();
    write_rw_str(&mut out, name);
    out.push(u8::from(is_aligned));
    for spec in specs {
        write_rw_str(&mut out, "");
        out.push(u8::from(is_aligned));
        write_rw_str(&mut out, &spec.name);
        out.push(spec.data_type.serialize());
        out.push(spec.encoding.serialize());
        out.push(spec.compressor.serialize());
    }
    out
}

/// Decodes `TSCreateSchemaTemplateReq.serializedTemplate` produced by Java/Python IoTDB clients
/// (`Template.serialize(OutputStream)`).
pub fn decode_client_serialized_template(
    bytes: &[u8],
) -> Result<(String, bool, Vec<MeasurementSpec>)> {
    let mut pos = 0usize;
    let name = read_rw_str(bytes, &mut pos)?;
    let is_share_time = read_rw_bool(bytes, &mut pos)?;
    let mut is_aligned = is_share_time;
    let mut specs = Vec::new();

    while pos < bytes.len() {
        let prefix = read_rw_str(bytes, &mut pos)?;
        let node_aligned = read_rw_bool(bytes, &mut pos)?;
        if node_aligned {
            is_aligned = true;
        }
        let meas_name = read_rw_str(bytes, &mut pos)?;
        let full_name = if prefix.is_empty() {
            meas_name
        } else {
            format!("{prefix}.{meas_name}")
        };
        let dt_byte = read_rw_u8(bytes, &mut pos)?;
        let enc_byte = read_rw_u8(bytes, &mut pos)?;
        let comp_byte = read_rw_u8(bytes, &mut pos)?;
        let dt = tsfile::enums::TSDataType::deserialize(dt_byte).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::CreateTemplateError,
                format!("unknown TSDataType byte {dt_byte} in serialized template"),
            )
        })?;
        let enc = tsfile::enums::TSEncoding::deserialize(enc_byte).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::CreateTemplateError,
                format!("unknown TSEncoding byte {enc_byte} in serialized template"),
            )
        })?;
        let comp = tsfile::enums::CompressionType::deserialize(comp_byte).map_err(|_| {
            IoTDBError::status(
                TSStatusCode::CreateTemplateError,
                format!("unknown CompressionType byte {comp_byte} in serialized template"),
            )
        })?;
        specs.push(MeasurementSpec::new(full_name, dt, enc, comp));
    }

    Ok((name, is_aligned, specs))
}

fn write_rw_str(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i32).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}

fn read_rw_u8(bytes: &[u8], pos: &mut usize) -> Result<u8> {
    if *pos >= bytes.len() {
        return Err(IoTDBError::status(
            TSStatusCode::CreateTemplateError,
            "unexpected EOF decoding serialized template",
        ));
    }
    let b = bytes[*pos];
    *pos += 1;
    Ok(b)
}

fn read_rw_bool(bytes: &[u8], pos: &mut usize) -> Result<bool> {
    Ok(read_rw_u8(bytes, pos)? != 0)
}

fn read_rw_str(bytes: &[u8], pos: &mut usize) -> Result<String> {
    if *pos + 4 > bytes.len() {
        return Err(IoTDBError::status(
            TSStatusCode::CreateTemplateError,
            "unexpected EOF decoding string length in serialized template",
        ));
    }
    let len = i32::from_be_bytes([
        bytes[*pos],
        bytes[*pos + 1],
        bytes[*pos + 2],
        bytes[*pos + 3],
    ]);
    *pos += 4;
    if len < 0 || *pos + (len as usize) > bytes.len() {
        return Err(IoTDBError::status(
            TSStatusCode::CreateTemplateError,
            format!("invalid string length {len} in serialized template"),
        ));
    }
    let slice = &bytes[*pos..*pos + (len as usize)];
    *pos += len as usize;
    String::from_utf8(slice.to_vec()).map_err(|e| {
        IoTDBError::status(
            TSStatusCode::CreateTemplateError,
            format!("invalid UTF-8 in serialized template: {e}"),
        )
    })
}

fn is_ancestor_or_descendant(a: &str, b: &str) -> bool {
    a.starts_with(&format!("{b}.")) || b.starts_with(&format!("{a}."))
}
