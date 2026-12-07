use iotdb_common::{PartialPath, TSStatusCode};
use iotdb_schema::{MeasurementSpec, SchemaRegion, TemplateManager};
use tempfile::TempDir;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};

fn spec(name: &str, dt: TSDataType) -> MeasurementSpec {
    MeasurementSpec::new(name, dt, TSEncoding::Plain, CompressionType::Snappy)
}

#[test]
fn schema_template_full_lifecycle_alter_propagation_errors_and_persistence() {
    let dir = TempDir::new().unwrap();
    let schema_dir = dir.path().join("schema");
    let tpl_dir = dir.path().join("templates");

    {
        let schema = SchemaRegion::open(&schema_dir).unwrap();
        schema
            .create_database(&PartialPath::parse("root.factory").unwrap(), None)
            .unwrap();
        let mgr = TemplateManager::open(&tpl_dir).unwrap();

        // 1. CREATE DEVICE TEMPLATE (aligned)
        let tpl = mgr
            .create_template(
                "t_sensor",
                true,
                vec![
                    spec("temp", TSDataType::Float),
                    spec("humidity", TSDataType::Double),
                ],
            )
            .unwrap();
        assert_eq!(tpl.name, "t_sensor");
        assert!(tpl.is_aligned);
        assert_eq!(mgr.show_templates().len(), 1);

        // Duplicate template -> DuplicatedTemplate (511)
        let dup = mgr
            .create_template("t_sensor", true, vec![spec("x", TSDataType::Int32)])
            .unwrap_err();
        assert_eq!(dup.status_code(), TSStatusCode::DuplicatedTemplate);

        // 2. SET DEVICE TEMPLATE t_sensor TO root.factory
        mgr.set_template("t_sensor", &PartialPath::parse("root.factory").unwrap())
            .unwrap();
        assert_eq!(
            mgr.show_paths_set_template("t_sensor"),
            vec!["root.factory".to_string()]
        );

        // Cannot drop while set -> TemplateIsInUse (515)
        let in_use = mgr.drop_template("t_sensor").unwrap_err();
        assert_eq!(in_use.status_code(), TSStatusCode::TemplateIsInUse);

        // 3. ACTIVATE on root.factory.d1 and root.factory.d2
        mgr.activate_template(&PartialPath::parse("root.factory.d1").unwrap(), &schema)
            .unwrap();
        mgr.activate_template(&PartialPath::parse("root.factory.d2").unwrap(), &schema)
            .unwrap();
        assert_eq!(
            mgr.show_paths_using_template("t_sensor"),
            vec!["root.factory.d1".to_string(), "root.factory.d2".to_string(),]
        );
        assert_eq!(
            schema
                .count_timeseries(&PartialPath::parse("root.factory.**").unwrap(), false, None)
                .unwrap(),
            4
        );
        assert_eq!(
            schema.is_device_aligned(&PartialPath::parse("root.factory.d1").unwrap()),
            Some(true)
        );

        // 4. ALTER DEVICE TEMPLATE t_sensor APPEND (pressure INT32) -> auto-propagates to d1 & d2!
        mgr.alter_template_append(
            "t_sensor",
            vec![spec("pressure", TSDataType::Int32)],
            &schema,
        )
        .unwrap();
        assert_eq!(
            schema
                .count_timeseries(&PartialPath::parse("root.factory.**").unwrap(), false, None)
                .unwrap(),
            6
        );
        let (p_info, is_aligned) = schema
            .get_measurement(&PartialPath::parse("root.factory.d2").unwrap(), "pressure")
            .unwrap();
        assert_eq!(p_info.data_type, TSDataType::Int32);
        assert!(is_aligned);

        // Cannot unset while activated -> TemplateIsInUse (515)
        let unset_err = mgr
            .unset_template("t_sensor", &PartialPath::parse("root.factory").unwrap())
            .unwrap_err();
        assert_eq!(unset_err.status_code(), TSStatusCode::TemplateIsInUse);
    }

    // 5. Restart recovery: reopen TemplateManager + SchemaRegion from disk.
    {
        let schema = SchemaRegion::open(&schema_dir).unwrap();
        let mgr = TemplateManager::open(&tpl_dir).unwrap();
        assert_eq!(mgr.show_templates().len(), 1);
        assert_eq!(
            mgr.show_paths_using_template("t_sensor"),
            vec!["root.factory.d1".to_string(), "root.factory.d2".to_string(),]
        );

        // 6. DEACTIVATE -> UNSET -> DROP
        let deact = mgr
            .deactivate_template(
                "t_sensor",
                &PartialPath::parse("root.factory.*").unwrap(),
                &schema,
            )
            .unwrap();
        assert_eq!(deact.len(), 2);
        assert_eq!(
            schema
                .count_timeseries(&PartialPath::parse("root.factory.**").unwrap(), false, None)
                .unwrap(),
            0
        );

        mgr.unset_template("t_sensor", &PartialPath::parse("root.factory").unwrap())
            .unwrap();
        mgr.drop_template("t_sensor").unwrap();
        assert!(mgr.show_templates().is_empty());
    }
}
