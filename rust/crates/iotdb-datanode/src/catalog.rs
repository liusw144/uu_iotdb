// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/schema/table/TsTable.java#TsTable
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/schema/table/column/TsTableColumnCategory.java#TsTableColumnCategory
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/schemaengine/table/DataNodeTableCache.java#DataNodeTableCache
// - iotdb-core/confignode/src/main/java/org/apache/iotdb/confignode/persistence/schema/ClusterSchemaInfo.java#ClusterSchemaInfo

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use iotdb_common::{IoTDBError, Result, TSStatusCode};
use parking_lot::RwLock;
use redb::{Database, ReadableTable, TableDefinition};
use serde::{Deserialize, Serialize};
use tsfile::enums::TSDataType;

const DATABASES_TABLE: TableDefinition<&str, &str> = TableDefinition::new("databases");
const TABLES_TABLE: TableDefinition<&str, &str> = TableDefinition::new("tables");
const DEVICES_TABLE: TableDefinition<&str, &str> = TableDefinition::new("devices");
const VIEWS_TABLE: TableDefinition<&str, &str> = TableDefinition::new("views");
const META_TABLE: TableDefinition<&str, u64> = TableDefinition::new("meta");

const NEXT_DATA_REGION_ID_KEY: &str = "next_data_region_id";

/// Default time partition interval (7 days in milliseconds), matching IoTDB 2.0.12.
pub const DEFAULT_TIME_PARTITION_INTERVAL_MS: i64 = 604_800_000;

/// Built-in read-only metadata database in IoTDB 2.0 table model.
pub const INFORMATION_SCHEMA_DB: &str = "information_schema";

/// Default time column name in IoTDB 2.0 table model.
pub const TIME_COLUMN_NAME: &str = "time";

/// Normalize an IoTDB table-model identifier (lowercase ASCII, matching `RelationalSql` semantics).
pub fn normalize_ident(ident: &str) -> String {
    ident.trim().to_ascii_lowercase()
}

/// Column category in an IoTDB 2.0 table (`TsTableColumnCategory`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnCategory {
    Time,
    Tag,
    Attribute,
    Field,
}

impl ColumnCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Time => "TIME",
            Self::Tag => "TAG",
            Self::Attribute => "ATTRIBUTE",
            Self::Field => "FIELD",
        }
    }
}

/// Schema of a single column inside a table (`TsTableColumnSchema`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnSchema {
    pub name: String,
    pub data_type: TSDataType,
    pub category: ColumnCategory,
    #[serde(default)]
    pub comment: Option<String>,
}

impl ColumnSchema {
    pub fn time_column() -> Self {
        Self {
            name: TIME_COLUMN_NAME.to_string(),
            data_type: TSDataType::Timestamp,
            category: ColumnCategory::Time,
            comment: None,
        }
    }

    pub fn tag(name: impl Into<String>) -> Self {
        Self {
            name: normalize_ident(&name.into()),
            data_type: TSDataType::String,
            category: ColumnCategory::Tag,
            comment: None,
        }
    }

    pub fn attribute(name: impl Into<String>) -> Self {
        Self {
            name: normalize_ident(&name.into()),
            data_type: TSDataType::String,
            category: ColumnCategory::Attribute,
            comment: None,
        }
    }

    pub fn field(name: impl Into<String>, data_type: TSDataType) -> Self {
        Self {
            name: normalize_ident(&name.into()),
            data_type,
            category: ColumnCategory::Field,
            comment: None,
        }
    }
}

/// Table-model Database metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatabaseMeta {
    pub name: String,
    /// TTL in milliseconds (`None` means `INF`).
    pub ttl_ms: Option<i64>,
    pub time_partition_interval_ms: i64,
    pub schema_replication_factor: i32,
    pub data_replication_factor: i32,
    pub schema_region_group_num: i32,
    pub data_region_group_num: i32,
    /// Standalone 1:1 DataRegion ID allocated to this database.
    pub data_region_id: i32,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub is_system: bool,
}

impl DatabaseMeta {
    pub fn new(name: impl Into<String>, data_region_id: i32) -> Self {
        Self {
            name: normalize_ident(&name.into()),
            ttl_ms: None,
            time_partition_interval_ms: DEFAULT_TIME_PARTITION_INTERVAL_MS,
            schema_replication_factor: 1,
            data_replication_factor: 1,
            schema_region_group_num: 1,
            data_region_group_num: 1,
            data_region_id,
            properties: BTreeMap::new(),
            is_system: false,
        }
    }

    pub fn information_schema() -> Self {
        Self {
            name: INFORMATION_SCHEMA_DB.to_string(),
            ttl_ms: None,
            time_partition_interval_ms: DEFAULT_TIME_PARTITION_INTERVAL_MS,
            schema_replication_factor: 1,
            data_replication_factor: 1,
            schema_region_group_num: 0,
            data_region_group_num: 0,
            data_region_id: -1,
            properties: BTreeMap::new(),
            is_system: true,
        }
    }

    pub fn ttl_display(&self) -> String {
        match self.ttl_ms {
            None | Some(i64::MAX) => "INF".to_string(),
            Some(v) => v.to_string(),
        }
    }
}

/// Table-model Table metadata (`TsTable`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableMeta {
    pub database: String,
    pub name: String,
    pub columns: Vec<ColumnSchema>,
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub comment: Option<String>,
}

impl TableMeta {
    /// Create a validated [`TableMeta`], automatically prepending the default `time TIMESTAMP TIME`
    /// column if no `TIME` column was explicitly specified.
    pub fn new(
        database: impl Into<String>,
        name: impl Into<String>,
        mut raw_columns: Vec<ColumnSchema>,
        properties: BTreeMap<String, String>,
        comment: Option<String>,
    ) -> Result<Self> {
        let db = normalize_ident(&database.into());
        let tbl = normalize_ident(&name.into());
        if tbl.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "table name must not be empty",
            ));
        }

        // Normalize column names and validate categories & duplicates.
        let mut has_time = false;
        let mut seen = std::collections::HashSet::new();
        for col in &mut raw_columns {
            col.name = normalize_ident(&col.name);
            if col.name.is_empty() {
                return Err(IoTDBError::status(
                    TSStatusCode::IllegalParameter,
                    "column name must not be empty",
                ));
            }
            if !seen.insert(col.name.clone()) {
                return Err(IoTDBError::status(
                    TSStatusCode::ColumnAlreadyExists,
                    format!("column '{}' already exists in table '{}'", col.name, tbl),
                ));
            }
            match col.category {
                ColumnCategory::Time => {
                    if has_time {
                        return Err(IoTDBError::status(
                            TSStatusCode::SemanticError,
                            "table can only have one TIME column",
                        ));
                    }
                    has_time = true;
                    col.data_type = TSDataType::Timestamp;
                }
                ColumnCategory::Tag | ColumnCategory::Attribute => {
                    if col.data_type != TSDataType::String {
                        return Err(IoTDBError::status(
                            TSStatusCode::SemanticError,
                            format!(
                                "{} column '{}' must have STRING data type, got {:?}",
                                col.category.as_str(),
                                col.name,
                                col.data_type
                            ),
                        ));
                    }
                }
                ColumnCategory::Field => {}
            }
        }

        if !has_time {
            if seen.contains(TIME_COLUMN_NAME) {
                return Err(IoTDBError::status(
                    TSStatusCode::ColumnAlreadyExists,
                    format!("column '{TIME_COLUMN_NAME}' conflicts with implicit TIME column"),
                ));
            }
            raw_columns.insert(0, ColumnSchema::time_column());
        }

        let norm_props: BTreeMap<String, String> = properties
            .into_iter()
            .map(|(k, v)| (normalize_ident(&k), v))
            .collect();

        Ok(Self {
            database: db,
            name: tbl,
            columns: raw_columns,
            properties: norm_props,
            comment,
        })
    }

    pub fn time_column(&self) -> Option<&ColumnSchema> {
        self.columns
            .iter()
            .find(|c| c.category == ColumnCategory::Time)
    }

    pub fn tag_columns(&self) -> Vec<&ColumnSchema> {
        self.columns
            .iter()
            .filter(|c| c.category == ColumnCategory::Tag)
            .collect()
    }

    pub fn attribute_columns(&self) -> Vec<&ColumnSchema> {
        self.columns
            .iter()
            .filter(|c| c.category == ColumnCategory::Attribute)
            .collect()
    }

    pub fn field_columns(&self) -> Vec<&ColumnSchema> {
        self.columns
            .iter()
            .filter(|c| c.category == ColumnCategory::Field)
            .collect()
    }

    pub fn column(&self, name: &str) -> Option<&ColumnSchema> {
        let norm = normalize_ident(name);
        self.columns.iter().find(|c| c.name == norm)
    }

    pub fn ttl_display(&self) -> String {
        self.properties
            .get("ttl")
            .cloned()
            .unwrap_or_else(|| "INF".to_string())
    }
}

/// Persisted device entry mapping TAG tuple -> canonical device ID and ATTRIBUTE values.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceEntry {
    pub database: String,
    pub table: String,
    /// Tag values in the table's TAG column declaration order.
    pub tag_values: Vec<Option<String>>,
    /// Canonical TsFile / DataRegion device ID string (`table` + non-null trailing-trimmed tags).
    pub device_id: String,
    /// Attribute column name -> value.
    #[serde(default)]
    pub attributes: BTreeMap<String, Option<String>>,
}

impl DeviceEntry {
    /// Build canonical TsFile/DataRegion device ID segments: `[table, tag0, tag1, ...]`
    /// with trailing `None` tags trimmed (matching IoTDB `StringArrayDeviceID`).
    pub fn build_device_id(table: &str, tag_values: &[Option<String>]) -> String {
        let mut last_non_null = tag_values.len();
        while last_non_null > 0 && tag_values[last_non_null - 1].is_none() {
            last_non_null -= 1;
        }
        let mut parts = Vec::with_capacity(1 + last_non_null);
        parts.push(table.to_string());
        for tag in &tag_values[..last_non_null] {
            parts.push(tag.clone().unwrap_or_else(|| "null".to_string()));
        }
        parts.join(".")
    }

    /// Build the unique persistence key for `(database, table, tag_values)`.
    pub fn persistence_key(database: &str, table: &str, tag_values: &[Option<String>]) -> String {
        let mut last_non_null = tag_values.len();
        while last_non_null > 0 && tag_values[last_non_null - 1].is_none() {
            last_non_null -= 1;
        }
        let mut key = format!("{database}\0{table}");
        for tag in &tag_values[..last_non_null] {
            key.push('\0');
            match tag {
                Some(v) => {
                    key.push('1');
                    key.push_str(v);
                }
                None => key.push('0'),
            }
        }
        key
    }
}

/// Persistent Table-model View metadata (`CREATE [OR REPLACE] VIEW ... AS SELECT ...`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableViewMeta {
    pub database: String,
    pub name: String,
    pub query_sql: String,
    #[serde(default)]
    pub columns: Vec<String>,
    #[serde(default)]
    pub comment: Option<String>,
}

#[derive(Default)]
struct CatalogState {
    databases: BTreeMap<String, DatabaseMeta>,
    /// Key: `(database, table)`
    tables: BTreeMap<(String, String), TableMeta>,
    /// Key: `(database, table)` -> `(persistence_key -> DeviceEntry)`
    devices: BTreeMap<(String, String), BTreeMap<String, DeviceEntry>>,
    /// Key: `(database, view_name)`
    views: BTreeMap<(String, String), TableViewMeta>,
    next_data_region_id: i32,
}

/// Persistent table-model metadata catalog backed by `redb`.
pub struct Catalog {
    db: Database,
    db_path: PathBuf,
    state: RwLock<CatalogState>,
}

impl Catalog {
    /// Open or create a persistent `redb` catalog at `path`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let db_path = path.as_ref().to_path_buf();
        if let Some(parent) = db_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // Bounded redb page cache (default is 1 GiB) keeps RSS proportional to the working set.
        let db = Database::builder()
            .set_cache_size(16 * 1024 * 1024)
            .create(&db_path)
            .map_err(redb_err)?;

        // Ensure all tables exist.
        {
            let write_txn = db.begin_write().map_err(redb_err)?;
            {
                let _ = write_txn.open_table(DATABASES_TABLE).map_err(redb_err)?;
                let _ = write_txn.open_table(TABLES_TABLE).map_err(redb_err)?;
                let _ = write_txn.open_table(DEVICES_TABLE).map_err(redb_err)?;
                let _ = write_txn.open_table(VIEWS_TABLE).map_err(redb_err)?;
                let _ = write_txn.open_table(META_TABLE).map_err(redb_err)?;
            }
            write_txn.commit().map_err(redb_err)?;
        }

        // Load persisted state into memory.
        let mut state = CatalogState::default();
        state.databases.insert(
            INFORMATION_SCHEMA_DB.to_string(),
            DatabaseMeta::information_schema(),
        );
        {
            let read_txn = db.begin_read().map_err(redb_err)?;
            let meta_tbl = read_txn.open_table(META_TABLE).map_err(redb_err)?;
            state.next_data_region_id = meta_tbl
                .get(NEXT_DATA_REGION_ID_KEY)
                .map_err(redb_err)?
                .map(|v| v.value() as i32)
                .unwrap_or(1);

            let db_tbl = read_txn.open_table(DATABASES_TABLE).map_err(redb_err)?;
            for entry in db_tbl.iter().map_err(redb_err)? {
                let (_, val) = entry.map_err(redb_err)?;
                let meta: DatabaseMeta = serde_json::from_str(val.value()).map_err(json_err)?;
                state.databases.insert(meta.name.clone(), meta);
            }

            let tbl_tbl = read_txn.open_table(TABLES_TABLE).map_err(redb_err)?;
            for entry in tbl_tbl.iter().map_err(redb_err)? {
                let (_, val) = entry.map_err(redb_err)?;
                let meta: TableMeta = serde_json::from_str(val.value()).map_err(json_err)?;
                state
                    .tables
                    .insert((meta.database.clone(), meta.name.clone()), meta);
            }

            let dev_tbl = read_txn.open_table(DEVICES_TABLE).map_err(redb_err)?;
            for entry in dev_tbl.iter().map_err(redb_err)? {
                let (k, val) = entry.map_err(redb_err)?;
                let dev: DeviceEntry = serde_json::from_str(val.value()).map_err(json_err)?;
                state
                    .devices
                    .entry((dev.database.clone(), dev.table.clone()))
                    .or_default()
                    .insert(k.value().to_string(), dev);
            }

            let view_tbl = read_txn.open_table(VIEWS_TABLE).map_err(redb_err)?;
            for entry in view_tbl.iter().map_err(redb_err)? {
                let (_, val) = entry.map_err(redb_err)?;
                let view: TableViewMeta = serde_json::from_str(val.value()).map_err(json_err)?;
                state
                    .views
                    .insert((view.database.clone(), view.name.clone()), view);
            }
        }

        Ok(Self {
            db,
            db_path,
            state: RwLock::new(state),
        })
    }

    pub fn db_path(&self) -> &Path {
        &self.db_path
    }

    // -----------------------------------------------------------------------
    // Database operations
    // -----------------------------------------------------------------------

    pub fn create_database(
        &self,
        name: &str,
        if_not_exists: bool,
        properties: BTreeMap<String, String>,
    ) -> Result<DatabaseMeta> {
        let norm = normalize_ident(name);
        if norm.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "database name must not be empty",
            ));
        }

        let mut guard = self.state.write();
        if let Some(existing) = guard.databases.get(&norm) {
            if if_not_exists {
                return Ok(existing.clone());
            }
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseAlreadyExists,
                format!("Database {norm} already exists"),
            ));
        }

        let region_id = guard.next_data_region_id;
        let mut meta = DatabaseMeta::new(&norm, region_id);
        apply_database_properties(&mut meta, properties)?;

        let json = serde_json::to_string(&meta).map_err(json_err)?;
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut db_tbl = write_txn.open_table(DATABASES_TABLE).map_err(redb_err)?;
            db_tbl
                .insert(norm.as_str(), json.as_str())
                .map_err(redb_err)?;
            let mut meta_tbl = write_txn.open_table(META_TABLE).map_err(redb_err)?;
            meta_tbl
                .insert(NEXT_DATA_REGION_ID_KEY, (region_id + 1) as u64)
                .map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;

        guard.next_data_region_id = region_id + 1;
        guard.databases.insert(norm, meta.clone());
        Ok(meta)
    }

    pub fn drop_database(&self, name: &str, if_exists: bool) -> Result<()> {
        let norm = normalize_ident(name);
        if norm == INFORMATION_SCHEMA_DB {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("Cannot drop system database '{INFORMATION_SCHEMA_DB}'"),
            ));
        }

        let mut guard = self.state.write();
        if !guard.databases.contains_key(&norm) {
            if if_exists {
                return Ok(());
            }
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {norm} doesn't exist"),
            ));
        }

        let table_keys: Vec<(String, String)> = guard
            .tables
            .keys()
            .filter(|(db, _)| db == &norm)
            .cloned()
            .collect();
        let mut device_keys = Vec::new();
        for tk in &table_keys {
            if let Some(devs) = guard.devices.get(tk) {
                device_keys.extend(devs.keys().cloned());
            }
        }

        let view_keys: Vec<(String, String)> = guard
            .views
            .keys()
            .filter(|(db, _)| db == &norm)
            .cloned()
            .collect();

        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut db_tbl = write_txn.open_table(DATABASES_TABLE).map_err(redb_err)?;
            db_tbl.remove(norm.as_str()).map_err(redb_err)?;
            let mut tbl_tbl = write_txn.open_table(TABLES_TABLE).map_err(redb_err)?;
            for (d, t) in &table_keys {
                let k = table_key(d, t);
                tbl_tbl.remove(k.as_str()).map_err(redb_err)?;
            }
            let mut dev_tbl = write_txn.open_table(DEVICES_TABLE).map_err(redb_err)?;
            for dk in &device_keys {
                dev_tbl.remove(dk.as_str()).map_err(redb_err)?;
            }
            let mut view_tbl = write_txn.open_table(VIEWS_TABLE).map_err(redb_err)?;
            for (d, v) in &view_keys {
                let k = table_key(d, v);
                view_tbl.remove(k.as_str()).map_err(redb_err)?;
            }
        }
        write_txn.commit().map_err(redb_err)?;

        guard.databases.remove(&norm);
        for tk in table_keys {
            guard.tables.remove(&tk);
            guard.devices.remove(&tk);
        }
        for vk in view_keys {
            guard.views.remove(&vk);
        }
        Ok(())
    }

    pub fn get_database(&self, name: &str) -> Option<DatabaseMeta> {
        let norm = normalize_ident(name);
        self.state.read().databases.get(&norm).cloned()
    }

    pub fn list_databases(&self) -> Vec<DatabaseMeta> {
        self.state.read().databases.values().cloned().collect()
    }

    pub fn database_exists(&self, name: &str) -> bool {
        let norm = normalize_ident(name);
        self.state.read().databases.contains_key(&norm)
    }

    pub fn alter_database_set_properties(
        &self,
        name: &str,
        if_exists: bool,
        properties: BTreeMap<String, Option<String>>,
    ) -> Result<Option<DatabaseMeta>> {
        let norm = normalize_ident(name);
        if norm == INFORMATION_SCHEMA_DB {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("Cannot alter system database '{INFORMATION_SCHEMA_DB}'"),
            ));
        }
        let mut guard = self.state.write();
        let Some(mut meta) = guard.databases.get(&norm).cloned() else {
            if if_exists {
                return Ok(None);
            }
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {norm} doesn't exist"),
            ));
        };

        let mut to_apply = BTreeMap::new();
        for (k, v) in properties {
            let kn = normalize_ident(&k);
            match v {
                Some(val) => {
                    to_apply.insert(kn, val);
                }
                None => {
                    meta.properties.remove(&kn);
                    if kn == "ttl" {
                        meta.ttl_ms = None;
                    } else if kn == "time_partition_interval" {
                        meta.time_partition_interval_ms = DEFAULT_TIME_PARTITION_INTERVAL_MS;
                    }
                }
            }
        }
        apply_database_properties(&mut meta, to_apply)?;

        let json = serde_json::to_string(&meta).map_err(json_err)?;
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut db_tbl = write_txn.open_table(DATABASES_TABLE).map_err(redb_err)?;
            db_tbl
                .insert(norm.as_str(), json.as_str())
                .map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;

        guard.databases.insert(norm, meta.clone());
        Ok(Some(meta))
    }

    // -----------------------------------------------------------------------
    // Table operations
    // -----------------------------------------------------------------------

    pub fn create_table(
        &self,
        database: &str,
        table: &str,
        columns: Vec<ColumnSchema>,
        properties: BTreeMap<String, String>,
        comment: Option<String>,
        if_not_exists: bool,
    ) -> Result<TableMeta> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);
        if db == INFORMATION_SCHEMA_DB {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!("Cannot create table in system database '{INFORMATION_SCHEMA_DB}'"),
            ));
        }

        let mut guard = self.state.write();
        if !guard.databases.contains_key(&db) {
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {db} doesn't exist"),
            ));
        }

        if let Some(existing) = guard.tables.get(&(db.clone(), tbl.clone())) {
            if if_not_exists {
                return Ok(existing.clone());
            }
            return Err(IoTDBError::status(
                TSStatusCode::TableAlreadyExists,
                format!("Table '{db}.{tbl}' already exists"),
            ));
        }

        let meta = TableMeta::new(&db, &tbl, columns, properties, comment)?;
        let key = table_key(&db, &tbl);
        let json = serde_json::to_string(&meta).map_err(json_err)?;

        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut tbl_tbl = write_txn.open_table(TABLES_TABLE).map_err(redb_err)?;
            tbl_tbl
                .insert(key.as_str(), json.as_str())
                .map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;

        guard.tables.insert((db, tbl), meta.clone());
        Ok(meta)
    }

    pub fn drop_table(&self, database: &str, table: &str, if_exists: bool) -> Result<()> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);
        let mut guard = self.state.write();
        if !guard.databases.contains_key(&db) {
            if if_exists {
                return Ok(());
            }
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {db} doesn't exist"),
            ));
        }

        let tk = (db.clone(), tbl.clone());
        if !guard.tables.contains_key(&tk) {
            if if_exists {
                return Ok(());
            }
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("Table '{db}.{tbl}' does not exist"),
            ));
        }

        let device_keys: Vec<String> = guard
            .devices
            .get(&tk)
            .map(|m| m.keys().cloned().collect())
            .unwrap_or_default();

        let key = table_key(&db, &tbl);
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut tbl_tbl = write_txn.open_table(TABLES_TABLE).map_err(redb_err)?;
            tbl_tbl.remove(key.as_str()).map_err(redb_err)?;
            let mut dev_tbl = write_txn.open_table(DEVICES_TABLE).map_err(redb_err)?;
            for dk in &device_keys {
                dev_tbl.remove(dk.as_str()).map_err(redb_err)?;
            }
        }
        write_txn.commit().map_err(redb_err)?;

        guard.tables.remove(&tk);
        guard.devices.remove(&tk);
        Ok(())
    }

    pub fn alter_table_add_column(
        &self,
        database: &str,
        table: &str,
        mut column: ColumnSchema,
        table_if_exists: bool,
        column_if_not_exists: bool,
    ) -> Result<Option<TableMeta>> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);
        column.name = normalize_ident(&column.name);

        let mut guard = self.state.write();
        let tk = (db.clone(), tbl.clone());
        let Some(existing) = guard.tables.get(&tk).cloned() else {
            if table_if_exists {
                return Ok(None);
            }
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("Table '{db}.{tbl}' does not exist"),
            ));
        };

        if existing.column(&column.name).is_some() {
            if column_if_not_exists {
                return Ok(Some(existing));
            }
            return Err(IoTDBError::status(
                TSStatusCode::ColumnAlreadyExists,
                format!(
                    "Column '{}' already exists in table '{db}.{tbl}'",
                    column.name
                ),
            ));
        }

        if column.category == ColumnCategory::Time {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                "Cannot add another TIME column to an existing table",
            ));
        }
        if matches!(
            column.category,
            ColumnCategory::Tag | ColumnCategory::Attribute
        ) && column.data_type != TSDataType::String
        {
            return Err(IoTDBError::status(
                TSStatusCode::SemanticError,
                format!(
                    "{} column '{}' must have STRING data type",
                    column.category.as_str(),
                    column.name
                ),
            ));
        }

        let mut updated = existing;
        updated.columns.push(column);
        self.persist_table_locked(&mut guard, updated.clone())?;
        Ok(Some(updated))
    }

    pub fn alter_table_drop_column(
        &self,
        database: &str,
        table: &str,
        column_name: &str,
        table_if_exists: bool,
        column_if_exists: bool,
    ) -> Result<Option<TableMeta>> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);
        let col_norm = normalize_ident(column_name);

        let mut guard = self.state.write();
        let tk = (db.clone(), tbl.clone());
        let Some(existing) = guard.tables.get(&tk).cloned() else {
            if table_if_exists {
                return Ok(None);
            }
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("Table '{db}.{tbl}' does not exist"),
            ));
        };

        let Some(pos) = existing.columns.iter().position(|c| c.name == col_norm) else {
            if column_if_exists {
                return Ok(Some(existing));
            }
            return Err(IoTDBError::status(
                TSStatusCode::ColumnNotExists,
                format!("Column '{col_norm}' does not exist in table '{db}.{tbl}'"),
            ));
        };

        match existing.columns[pos].category {
            ColumnCategory::Time | ColumnCategory::Tag => {
                return Err(IoTDBError::status(
                    TSStatusCode::SemanticError,
                    format!(
                        "Cannot drop {} column '{}'",
                        existing.columns[pos].category.as_str(),
                        col_norm
                    ),
                ));
            }
            ColumnCategory::Attribute | ColumnCategory::Field => {}
        }

        let mut updated = existing;
        updated.columns.remove(pos);
        self.persist_table_locked(&mut guard, updated.clone())?;
        Ok(Some(updated))
    }

    pub fn alter_table_set_properties(
        &self,
        database: &str,
        table: &str,
        properties: BTreeMap<String, Option<String>>,
        table_if_exists: bool,
    ) -> Result<Option<TableMeta>> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);

        let mut guard = self.state.write();
        let tk = (db.clone(), tbl.clone());
        let Some(mut updated) = guard.tables.get(&tk).cloned() else {
            if table_if_exists {
                return Ok(None);
            }
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("Table '{db}.{tbl}' does not exist"),
            ));
        };

        for (k, v) in properties {
            let kn = normalize_ident(&k);
            match v {
                Some(val) => {
                    updated.properties.insert(kn, val);
                }
                None => {
                    updated.properties.remove(&kn);
                }
            }
        }

        self.persist_table_locked(&mut guard, updated.clone())?;
        Ok(Some(updated))
    }

    pub fn get_table(&self, database: &str, table: &str) -> Option<TableMeta> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);
        self.state.read().tables.get(&(db, tbl)).cloned()
    }

    pub fn list_tables(&self, database: &str) -> Result<Vec<TableMeta>> {
        let db = normalize_ident(database);
        let guard = self.state.read();
        if !guard.databases.contains_key(&db) {
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {db} doesn't exist"),
            ));
        }
        Ok(guard
            .tables
            .iter()
            .filter(|((d, _), _)| d == &db)
            .map(|(_, v)| v.clone())
            .collect())
    }

    // -----------------------------------------------------------------------
    // Device table operations (TAG tuple -> DeviceID + ATTRIBUTE values)
    // -----------------------------------------------------------------------

    pub fn upsert_device(
        &self,
        database: &str,
        table: &str,
        tag_values: Vec<Option<String>>,
        attributes: BTreeMap<String, Option<String>>,
    ) -> Result<DeviceEntry> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);

        let mut guard = self.state.write();
        let tk = (db.clone(), tbl.clone());
        let Some(table_meta) = guard.tables.get(&tk) else {
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("Table '{db}.{tbl}' does not exist"),
            ));
        };
        let expected_tags = table_meta.tag_columns().len();
        let mut padded_tags = tag_values;
        if padded_tags.len() > expected_tags {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                format!(
                    "expected at most {expected_tags} tag values for table '{db}.{tbl}', got {}",
                    padded_tags.len()
                ),
            ));
        }
        padded_tags.resize(expected_tags, None);

        let pkey = DeviceEntry::persistence_key(&db, &tbl, &padded_tags);
        let existing = guard.devices.get(&tk).and_then(|m| m.get(&pkey)).cloned();
        let mut entry = existing.clone().unwrap_or_else(|| DeviceEntry {
            database: db.clone(),
            table: tbl.clone(),
            device_id: DeviceEntry::build_device_id(&tbl, &padded_tags),
            tag_values: padded_tags,
            attributes: BTreeMap::new(),
        });

        for (k, v) in attributes {
            entry.attributes.insert(normalize_ident(&k), v);
        }

        // Hot-path short-circuit: an already-known device with unchanged attributes needs no
        // JSON serialization and no redb write transaction (avoids CoW page churn per write batch).
        if let Some(prev) = &existing {
            if prev.attributes == entry.attributes {
                return Ok(entry);
            }
        }

        let json = serde_json::to_string(&entry).map_err(json_err)?;
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut dev_tbl = write_txn.open_table(DEVICES_TABLE).map_err(redb_err)?;
            dev_tbl
                .insert(pkey.as_str(), json.as_str())
                .map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;

        guard
            .devices
            .entry(tk)
            .or_default()
            .insert(pkey, entry.clone());
        Ok(entry)
    }

    pub fn list_devices(&self, database: &str, table: &str) -> Result<Vec<DeviceEntry>> {
        let db = normalize_ident(database);
        let tbl = normalize_ident(table);
        let guard = self.state.read();
        let tk = (db.clone(), tbl.clone());
        if !guard.tables.contains_key(&tk) {
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("Table '{db}.{tbl}' does not exist"),
            ));
        }
        Ok(guard
            .devices
            .get(&tk)
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default())
    }

    pub fn count_devices(&self, database: &str, table: &str) -> Result<i64> {
        Ok(self.list_devices(database, table)?.len() as i64)
    }

    fn persist_table_locked(&self, guard: &mut CatalogState, meta: TableMeta) -> Result<()> {
        let key = table_key(&meta.database, &meta.name);
        let json = serde_json::to_string(&meta).map_err(json_err)?;
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut tbl_tbl = write_txn.open_table(TABLES_TABLE).map_err(redb_err)?;
            tbl_tbl
                .insert(key.as_str(), json.as_str())
                .map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;
        guard
            .tables
            .insert((meta.database.clone(), meta.name.clone()), meta);
        Ok(())
    }
    // -----------------------------------------------------------------------
    // Table View operations (`CREATE [OR REPLACE] VIEW ... AS SELECT ...`)
    // -----------------------------------------------------------------------

    pub fn create_view(
        &self,
        database: &str,
        name: &str,
        query_sql: String,
        columns: Vec<String>,
        comment: Option<String>,
        or_replace: bool,
    ) -> Result<TableViewMeta> {
        let db = normalize_ident(database);
        let view = normalize_ident(name);
        if view.is_empty() {
            return Err(IoTDBError::status(
                TSStatusCode::IllegalParameter,
                "view name must not be empty",
            ));
        }
        let mut guard = self.state.write();
        if !guard.databases.contains_key(&db) {
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {db} doesn't exist"),
            ));
        }
        if guard.tables.contains_key(&(db.clone(), view.clone())) {
            return Err(IoTDBError::status(
                TSStatusCode::TableAlreadyExists,
                format!("Table '{db}.{view}' already exists"),
            ));
        }
        if !or_replace && guard.views.contains_key(&(db.clone(), view.clone())) {
            return Err(IoTDBError::status(
                TSStatusCode::TableAlreadyExists,
                format!("View '{db}.{view}' already exists"),
            ));
        }
        let meta = TableViewMeta {
            database: db.clone(),
            name: view.clone(),
            query_sql,
            columns,
            comment,
        };
        let key = table_key(&db, &view);
        let json = serde_json::to_string(&meta).map_err(json_err)?;
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut tbl = write_txn.open_table(VIEWS_TABLE).map_err(redb_err)?;
            tbl.insert(key.as_str(), json.as_str()).map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;
        guard.views.insert((db, view), meta.clone());
        Ok(meta)
    }

    pub fn drop_view(&self, database: &str, name: &str, if_exists: bool) -> Result<()> {
        let db = normalize_ident(database);
        let view = normalize_ident(name);
        let mut guard = self.state.write();
        if !guard.views.contains_key(&(db.clone(), view.clone())) {
            if if_exists {
                return Ok(());
            }
            return Err(IoTDBError::status(
                TSStatusCode::TableNotExists,
                format!("View '{db}.{view}' does not exist"),
            ));
        }
        let key = table_key(&db, &view);
        let write_txn = self.db.begin_write().map_err(redb_err)?;
        {
            let mut tbl = write_txn.open_table(VIEWS_TABLE).map_err(redb_err)?;
            tbl.remove(key.as_str()).map_err(redb_err)?;
        }
        write_txn.commit().map_err(redb_err)?;
        guard.views.remove(&(db, view));
        Ok(())
    }

    pub fn get_view(&self, database: &str, name: &str) -> Option<TableViewMeta> {
        let db = normalize_ident(database);
        let view = normalize_ident(name);
        self.state.read().views.get(&(db, view)).cloned()
    }

    pub fn list_views(&self, database: &str) -> Result<Vec<TableViewMeta>> {
        let db = normalize_ident(database);
        let guard = self.state.read();
        if !guard.databases.contains_key(&db) {
            return Err(IoTDBError::status(
                TSStatusCode::DatabaseNotExist,
                format!("Database {db} doesn't exist"),
            ));
        }
        Ok(guard
            .views
            .iter()
            .filter(|((d, _), _)| d == &db)
            .map(|(_, v)| v.clone())
            .collect())
    }
}

fn table_key(db: &str, table: &str) -> String {
    format!("{db}\0{table}")
}

fn apply_database_properties(
    meta: &mut DatabaseMeta,
    properties: BTreeMap<String, String>,
) -> Result<()> {
    for (k, v) in properties {
        let kn = normalize_ident(&k);
        match kn.as_str() {
            "ttl" => {
                if v.eq_ignore_ascii_case("inf") {
                    meta.ttl_ms = None;
                } else {
                    let parsed: i64 = v.parse().map_err(|_| {
                        IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("invalid TTL property value: '{v}'"),
                        )
                    })?;
                    if parsed < 0 {
                        return Err(IoTDBError::status(
                            TSStatusCode::IllegalParameter,
                            format!("TTL must be non-negative, got {parsed}"),
                        ));
                    }
                    meta.ttl_ms = Some(parsed);
                }
            }
            "time_partition_interval" => {
                meta.time_partition_interval_ms = parse_positive_i64(&kn, &v)?;
            }
            "schema_replication_factor" => {
                meta.schema_replication_factor = parse_positive_i64(&kn, &v)? as i32;
            }
            "data_replication_factor" => {
                meta.data_replication_factor = parse_positive_i64(&kn, &v)? as i32;
            }
            "schema_region_group_num" => {
                meta.schema_region_group_num = parse_positive_i64(&kn, &v)? as i32;
            }
            "data_region_group_num" => {
                meta.data_region_group_num = parse_positive_i64(&kn, &v)? as i32;
            }
            _ => {}
        }
        meta.properties.insert(kn, v);
    }
    Ok(())
}

fn parse_positive_i64(key: &str, val: &str) -> Result<i64> {
    let parsed: i64 = val.parse().map_err(|_| {
        IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("invalid integer for property '{key}': '{val}'"),
        )
    })?;
    if parsed <= 0 {
        return Err(IoTDBError::status(
            TSStatusCode::IllegalParameter,
            format!("property '{key}' must be positive, got {parsed}"),
        ));
    }
    Ok(parsed)
}

fn redb_err<E: std::fmt::Display>(err: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("catalog redb error: {err}"),
    )
}

fn json_err<E: std::fmt::Display>(err: E) -> IoTDBError {
    IoTDBError::status(
        TSStatusCode::InternalServerError,
        format!("catalog json error: {err}"),
    )
}
