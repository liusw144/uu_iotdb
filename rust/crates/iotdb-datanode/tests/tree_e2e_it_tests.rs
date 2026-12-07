use std::sync::Arc;

use iotdb_common::{PartialPath, TSStatusCode};
use iotdb_datanode::{
    execute_tree_ddl_or_insert_sql, Authorizer, StorageEngine, TreePrivilege, TreeWriteConfig,
};
use iotdb_query::{execute_tree_advanced_query_sql, TreeDataSource, TreeLastCache};
use iotdb_schema::{MeasurementSpec, SchemaRegion, TemplateManager};
use iotdb_storage::DataRegion;
use parking_lot::Mutex;
use tempfile::TempDir;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};
use tsfile::reader::TsValue;

struct StorageTreeSource<'a>(&'a StorageEngine);

impl TreeDataSource for StorageTreeSource<'_> {
    fn get_region(&self, database: &str) -> iotdb_common::Result<Option<Arc<Mutex<DataRegion>>>> {
        Ok(Some(self.0.get_or_open_tree_region(database)?))
    }
}

#[test]
fn tree_model_full_stack_e2e_rbac_template_write_query_and_restart() {
    let dir = TempDir::new().unwrap();
    let schema_dir = dir.path().join("schema");
    let tpl_dir = dir.path().join("templates");
    let auth_dir = dir.path().join("auth");
    let data_dir = dir.path().join("data");
    let cfg = TreeWriteConfig::default();

    // Phase 1: Provision RBAC, Schema Template, DDL, Writes, and Queries.
    {
        let auth = Authorizer::open(&auth_dir).unwrap();
        auth.create_user("op1", "secret123").unwrap();
        auth.create_role("plant_ops").unwrap();
        auth.grant_role_to_user("plant_ops", "op1").unwrap();
        auth.grant_role_tree_privilege("plant_ops", "root.plant.**", TreePrivilege::ReadData)
            .unwrap();
        auth.grant_role_tree_privilege("plant_ops", "root.plant.**", TreePrivilege::WriteData)
            .unwrap();

        auth.authenticate("op1", "secret123").unwrap();
        auth.check_tree_privilege(
            "op1",
            &PartialPath::parse("root.plant.m1.temp").unwrap(),
            TreePrivilege::WriteData,
        )
        .unwrap();
        assert_eq!(
            auth.check_tree_privilege(
                "op1",
                &PartialPath::parse("root.secret.s1").unwrap(),
                TreePrivilege::ReadData,
            )
            .unwrap_err()
            .status_code(),
            TSStatusCode::NoPermission
        );

        let schema = SchemaRegion::open(&schema_dir).unwrap();
        let templates = TemplateManager::open(&tpl_dir).unwrap();
        let storage = StorageEngine::new(&data_dir);

        execute_tree_ddl_or_insert_sql("CREATE DATABASE root.plant", &schema, &storage, &cfg)
            .unwrap();

        templates
            .create_template(
                "motor_tpl",
                true,
                vec![
                    MeasurementSpec::new(
                        "temp",
                        TSDataType::Double,
                        TSEncoding::Gorilla,
                        CompressionType::Snappy,
                    ),
                    MeasurementSpec::new(
                        "rpm",
                        TSDataType::Int64,
                        TSEncoding::Ts2Diff,
                        CompressionType::Snappy,
                    ),
                ],
            )
            .unwrap();
        templates
            .set_template("motor_tpl", &PartialPath::parse("root.plant").unwrap())
            .unwrap();
        templates
            .activate_template(&PartialPath::parse("root.plant.m1").unwrap(), &schema)
            .unwrap();
        templates
            .activate_template(&PartialPath::parse("root.plant.m2").unwrap(), &schema)
            .unwrap();

        // Alter template -> propagates to m1 & m2.
        templates
            .alter_template_append(
                "motor_tpl",
                vec![MeasurementSpec::new(
                    "vib",
                    TSDataType::Double,
                    TSEncoding::Plain,
                    CompressionType::Snappy,
                )],
                &schema,
            )
            .unwrap();

        execute_tree_ddl_or_insert_sql(
            "INSERT INTO root.plant.m1(time, temp, rpm, vib) ALIGNED VALUES (0, 40.0, 1200, 0.5), (100, 42.0, 1250, 0.6), (250, 45.0, 1300, 0.8)",
            &schema,
            &storage,
            &cfg,
        )
        .unwrap();
        execute_tree_ddl_or_insert_sql(
            "INSERT INTO root.plant.m2(time, temp, rpm, vib) ALIGNED VALUES (0, 38.0, 1100, 0.4), (100, 39.0, 1150, 0.5)",
            &schema,
            &storage,
            &cfg,
        )
        .unwrap();

        storage.flush_all().unwrap();
        schema.snapshot().unwrap();
    }

    // Phase 2: Full restart recovery + advanced tree queries + SELECT INTO write-back.
    {
        let auth = Authorizer::open(&auth_dir).unwrap();
        auth.authenticate("op1", "secret123").unwrap();

        let schema = SchemaRegion::open(&schema_dir).unwrap();
        let templates = TemplateManager::open(&tpl_dir).unwrap();
        let storage = StorageEngine::new(&data_dir);
        let ds = StorageTreeSource(&storage);
        let cache = TreeLastCache::new();

        assert_eq!(templates.show_paths_using_template("motor_tpl").len(), 2);

        // ALIGN BY DEVICE
        let dev_q = execute_tree_advanced_query_sql(
            "SELECT temp, rpm FROM root.plant.* WHERE time >= 0 ALIGN BY DEVICE",
            &schema,
            &ds,
            Some(&cache),
        )
        .unwrap();
        assert_eq!(dev_q.row_count, 5);

        // GROUP BY ([0, 300), 100ms) + FILL(PREVIOUS)
        let gb_q = execute_tree_advanced_query_sql(
            "SELECT avg(temp) FROM root.plant.m1 GROUP BY ([0, 300), 100ms) FILL(PREVIOUS)",
            &schema,
            &ds,
            Some(&cache),
        )
        .unwrap();
        assert_eq!(gb_q.row_count, 3);
        assert_eq!(gb_q.columns[1].values[0], Some(TsValue::Double(40.0)));
        assert_eq!(gb_q.columns[1].values[1], Some(TsValue::Double(42.0)));
        assert_eq!(gb_q.columns[1].values[2], Some(TsValue::Double(45.0)));

        // SELECT LAST + LastCache
        let last_q = execute_tree_advanced_query_sql(
            "SELECT LAST temp FROM root.plant.*",
            &schema,
            &ds,
            Some(&cache),
        )
        .unwrap();
        assert_eq!(last_q.row_count, 2);
        assert_eq!(cache.len(), 2);

        // SELECT ... INTO write-back
        execute_tree_advanced_query_sql(
            "SELECT temp INTO root.plant.summary(m1_temp) FROM root.plant.m1",
            &schema,
            &ds,
            None,
        )
        .unwrap();
        let summary = execute_tree_advanced_query_sql(
            "SELECT m1_temp FROM root.plant.summary",
            &schema,
            &ds,
            None,
        )
        .unwrap();
        assert_eq!(summary.row_count, 3);
    }
}
