use std::collections::BTreeMap;

use iotdb_common::{PartialPath, TSStatusCode};
use iotdb_schema::{AlterTimeseriesOp, MeasurementSpec, SchemaRegion, TagFilter};
use tempfile::TempDir;
use tsfile::enums::{CompressionType, TSDataType, TSEncoding};

fn spec(name: &str, dt: TSDataType) -> MeasurementSpec {
    MeasurementSpec::new(name, dt, TSEncoding::Plain, CompressionType::Snappy)
}

#[test]
fn mtree_complex_hierarchy_aligned_aliases_tags_and_wildcards() {
    let region = SchemaRegion::new_in_memory();

    // Databases & conflict checks.
    region
        .create_database(&PartialPath::parse("root.sg1").unwrap(), None)
        .unwrap();
    region
        .create_database(
            &PartialPath::parse("root.sg2.sub").unwrap(),
            Some(86_400_000),
        )
        .unwrap();

    // Duplicate database -> DatabaseAlreadyExists.
    let dup = region
        .create_database(&PartialPath::parse("root.sg1").unwrap(), None)
        .unwrap_err();
    assert_eq!(dup.status_code(), TSStatusCode::DatabaseAlreadyExists);

    // Nested under existing database -> DatabaseConflict.
    let conflict = region
        .create_database(&PartialPath::parse("root.sg1.child").unwrap(), None)
        .unwrap_err();
    assert_eq!(conflict.status_code(), TSStatusCode::DatabaseConflict);

    // Normal timeseries with alias, tags, attributes.
    let mut s1 = spec("s1", TSDataType::Float);
    s1.alias = Some("temperature".to_string());
    s1.tags.insert("city".to_string(), "beijing".to_string());
    s1.tags.insert("unit".to_string(), "celsius".to_string());
    s1.attributes
        .insert("description".to_string(), "boiler temp".to_string());
    region
        .create_timeseries(&PartialPath::parse("root.sg1.d1.s1").unwrap(), s1)
        .unwrap();

    let mut s2 = spec("s2", TSDataType::Int32);
    s2.tags.insert("city".to_string(), "shanghai".to_string());
    region
        .create_timeseries(&PartialPath::parse("root.sg1.d1.s2").unwrap(), s2)
        .unwrap();

    // Aligned device under root.sg1.d2.
    let mut a1 = spec("speed", TSDataType::Double);
    a1.alias = Some("vel".to_string());
    a1.tags.insert("city".to_string(), "beijing".to_string());
    let a2 = spec("rpm", TSDataType::Int64);
    region
        .create_aligned_timeseries(&PartialPath::parse("root.sg1.d2").unwrap(), vec![a1, a2])
        .unwrap();

    // Mixing non-aligned into an aligned device must fail with AlignedTimeseriesError.
    let mismatch = region
        .create_timeseries(
            &PartialPath::parse("root.sg1.d2.extra").unwrap(),
            spec("extra", TSDataType::Int32),
        )
        .unwrap_err();
    assert_eq!(mismatch.status_code(), TSStatusCode::AlignedTimeseriesError);

    // Duplicate alias must fail with AliasAlreadyExist.
    let mut bad_alias = spec("s3", TSDataType::Float);
    bad_alias.alias = Some("temperature".to_string());
    let alias_err = region
        .create_timeseries(&PartialPath::parse("root.sg1.d1.s3").unwrap(), bad_alias)
        .unwrap_err();
    assert_eq!(alias_err.status_code(), TSStatusCode::AliasAlreadyExist);

    // Alias lookup works.
    let (info, is_aligned) = region
        .get_measurement(&PartialPath::parse("root.sg1.d1").unwrap(), "temperature")
        .unwrap();
    assert_eq!(info.name, "s1");
    assert!(!is_aligned);

    let (aligned_info, is_aligned) = region
        .get_measurement(&PartialPath::parse("root.sg1.d2").unwrap(), "vel")
        .unwrap();
    assert_eq!(aligned_info.name, "speed");
    assert!(is_aligned);

    // Wildcard matching: `**`, `*`, prefix match, node-internal glob `s*`.
    let all = region
        .show_timeseries(&PartialPath::parse("root.**").unwrap(), false, None)
        .unwrap();
    assert_eq!(all.len(), 4);

    let single_level = region
        .show_timeseries(&PartialPath::parse("root.sg1.*.s*").unwrap(), false, None)
        .unwrap();
    let paths: Vec<&str> = single_level.iter().map(|s| s.full_path.as_str()).collect();
    assert_eq!(
        paths,
        vec!["root.sg1.d1.s1", "root.sg1.d1.s2", "root.sg1.d2.speed"]
    );

    // Prefix match `root.sg1.d2` matches all series under `root.sg1.d2`.
    let prefix = region
        .show_timeseries(&PartialPath::parse("root.sg1.d2").unwrap(), true, None)
        .unwrap();
    assert_eq!(prefix.len(), 2);
    assert!(prefix.iter().all(|s| s.is_aligned));

    // Tag filter + inverted index.
    let bj_filter = TagFilter::Equals {
        key: "city".to_string(),
        value: "beijing".to_string(),
    };
    let bj = region
        .show_timeseries(
            &PartialPath::parse("root.**").unwrap(),
            false,
            Some(&bj_filter),
        )
        .unwrap();
    assert_eq!(bj.len(), 2);
    assert_eq!(
        region.query_paths_by_tag(&bj_filter),
        vec![
            "root.sg1.d1.s1".to_string(),
            "root.sg1.d2.speed".to_string()
        ]
    );

    // SHOW DEVICES & COUNT NODES LEVEL=2.
    let devices = region
        .show_devices(&PartialPath::parse("root.**").unwrap(), false)
        .unwrap();
    assert_eq!(devices.len(), 2);
    assert_eq!(devices[0].device_path, "root.sg1.d1");
    assert!(!devices[0].is_aligned);
    assert_eq!(devices[1].device_path, "root.sg1.d2");
    assert!(devices[1].is_aligned);

    assert_eq!(
        region
            .count_nodes_at_level(&PartialPath::parse("root.**").unwrap(), 2)
            .unwrap(),
        3 // d1, d2, sub
    );
}

#[test]
fn schema_region_snapshot_mlog_and_tlog_recovery() {
    let dir = TempDir::new().unwrap();

    // Phase 1: Create databases, normal + aligned series, alter tags/alias, take snapshot,
    // then perform additional mutations logged only in mlog.bin.
    {
        let region = SchemaRegion::open(dir.path()).unwrap();
        region
            .create_database(&PartialPath::parse("root.factory").unwrap(), None)
            .unwrap();

        let mut s1 = spec("temp", TSDataType::Float);
        s1.alias = Some("t".to_string());
        s1.tags.insert("floor".to_string(), "1".to_string());
        s1.attributes
            .insert("vendor".to_string(), "acme".to_string());
        region
            .create_timeseries(&PartialPath::parse("root.factory.line1.temp").unwrap(), s1)
            .unwrap();

        region
            .create_aligned_timeseries(
                &PartialPath::parse("root.factory.line2").unwrap(),
                vec![spec("v", TSDataType::Double), spec("i", TSDataType::Double)],
            )
            .unwrap();

        // Snapshot truncates mlog.bin and persists mtree-1.snapshot + tlog.txt.
        region.snapshot().unwrap();

        // Post-snapshot mutations go into fresh mlog.bin.
        let mut s_post = spec("pressure", TSDataType::Int32);
        s_post.tags.insert("floor".to_string(), "2".to_string());
        region
            .create_timeseries(
                &PartialPath::parse("root.factory.line1.pressure").unwrap(),
                s_post,
            )
            .unwrap();

        let alter = AlterTimeseriesOp {
            upsert_alias: Some("temp_c".to_string()),
            set: BTreeMap::from([("floor".to_string(), "1A".to_string())]),
            add_attributes: BTreeMap::from([("calibrated".to_string(), "true".to_string())]),
            ..Default::default()
        };
        region
            .alter_timeseries(
                &PartialPath::parse("root.factory.line1.temp").unwrap(),
                alter,
            )
            .unwrap();

        region
            .delete_timeseries(&PartialPath::parse("root.factory.line2.i").unwrap())
            .unwrap();
    }

    // Phase 2: Reopen from disk (loads snapshot + replays trailing mlog.bin + rebuilds tag index).
    {
        let recovered = SchemaRegion::open(dir.path()).unwrap();
        let series = recovered
            .show_timeseries(&PartialPath::parse("root.**").unwrap(), false, None)
            .unwrap();
        let names: Vec<&str> = series.iter().map(|s| s.full_path.as_str()).collect();
        assert_eq!(
            names,
            vec![
                "root.factory.line1.pressure",
                "root.factory.line1.temp",
                "root.factory.line2.v",
            ]
        );

        // Verify altered alias, tag, and attribute survived recovery.
        let (temp_info, is_aligned) = recovered
            .get_measurement(&PartialPath::parse("root.factory.line1").unwrap(), "temp_c")
            .unwrap();
        assert!(!is_aligned);
        assert_eq!(temp_info.name, "temp");
        assert_eq!(temp_info.tags.get("floor").map(String::as_str), Some("1A"));
        assert_eq!(
            temp_info.attributes.get("calibrated").map(String::as_str),
            Some("true")
        );

        // Verify tag inverted index was rebuilt accurately.
        let filter = TagFilter::Equals {
            key: "floor".to_string(),
            value: "1A".to_string(),
        };
        assert_eq!(
            recovered.query_paths_by_tag(&filter),
            vec!["root.factory.line1.temp".to_string()]
        );
        let floor2 = TagFilter::Equals {
            key: "floor".to_string(),
            value: "2".to_string(),
        };
        assert_eq!(
            recovered.query_paths_by_tag(&floor2),
            vec!["root.factory.line1.pressure".to_string()]
        );

        // Verify device alignment survived recovery.
        assert_eq!(
            recovered.is_device_aligned(&PartialPath::parse("root.factory.line2").unwrap()),
            Some(true)
        );
    }
}
