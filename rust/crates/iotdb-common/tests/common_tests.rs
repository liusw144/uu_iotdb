use std::path::PathBuf;

use iotdb_common::{
    CompactionPriority, IoTDBConfig, PartialPath, Properties, TSStatusCode,
    TimePartitionCalculator, TimestampPrecision, WalMode,
};

fn properties_template_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("iotdb-core")
        .join("node-commons")
        .join("src")
        .join("assembly")
        .join("resources")
        .join("conf")
        .join("iotdb-system.properties.template")
}

#[test]
fn parse_repo_iotdb_system_properties_template_matches_defaults() {
    let path = properties_template_path();
    assert!(
        path.exists(),
        "template file not found at {}",
        path.display()
    );
    let props = Properties::from_file(&path).expect("parse iotdb-system.properties.template");
    assert!(
        props.len() > 100,
        "expected >100 properties, got {}",
        props.len()
    );

    let parsed = IoTDBConfig::from_properties(&props).expect("build IoTDBConfig");
    let default = IoTDBConfig::default();

    assert_eq!(parsed.dn_system_dir, default.dn_system_dir);
    assert_eq!(parsed.dn_data_dirs, default.dn_data_dirs);
    assert_eq!(parsed.dn_wal_dirs, default.dn_wal_dirs);
    assert_eq!(parsed.time_partition_origin, default.time_partition_origin);
    assert_eq!(
        parsed.time_partition_interval,
        default.time_partition_interval
    );
    assert_eq!(parsed.timestamp_precision, default.timestamp_precision);
    assert_eq!(
        parsed.timestamp_precision_check_enabled,
        default.timestamp_precision_check_enabled
    );
    assert_eq!(parsed.flush_proportion, default.flush_proportion);
    assert_eq!(
        parsed.wal_buffer_queue_proportion,
        default.wal_buffer_queue_proportion
    );
    assert_eq!(parsed.wal_mode, default.wal_mode);
    assert_eq!(
        parsed.wal_buffer_size_in_byte,
        default.wal_buffer_size_in_byte
    );
    assert_eq!(
        parsed.wal_file_size_threshold_in_byte,
        default.wal_file_size_threshold_in_byte
    );
    assert_eq!(
        parsed.wal_min_effective_info_ratio,
        default.wal_min_effective_info_ratio
    );
    assert_eq!(
        parsed.wal_memtable_snapshot_threshold_in_byte,
        default.wal_memtable_snapshot_threshold_in_byte
    );
    assert_eq!(
        parsed.wal_throttle_threshold_in_byte,
        default.wal_throttle_threshold_in_byte
    );
    assert_eq!(parsed.compaction_priority, default.compaction_priority);
    assert_eq!(
        parsed.compaction_thread_count,
        default.compaction_thread_count
    );
    assert_eq!(parsed, default);

    // Override test
    let custom = Properties::parse(
        "wal_mode=SYNC\ntimestamp_precision=us\ncompaction_priority=BALANCE\n\
         dn_data_dirs=d1, d2\ntime_partition_interval=86400000\n",
    )
    .unwrap();
    let cfg = IoTDBConfig::from_properties(&custom).unwrap();
    assert_eq!(cfg.wal_mode, WalMode::Sync);
    assert_eq!(cfg.timestamp_precision, TimestampPrecision::Us);
    assert_eq!(cfg.compaction_priority, CompactionPriority::Balance);
    assert_eq!(cfg.dn_data_dirs, vec!["d1", "d2"]);
    assert_eq!(cfg.time_partition_interval, 86_400_000);
}

#[test]
fn ts_status_code_values_match_java() {
    let samples = [
        (200, TSStatusCode::SuccessStatus),
        (305, TSStatusCode::InternalServerError),
        (500, TSStatusCode::DatabaseNotExist),
        (550, TSStatusCode::TableNotExists),
        (600, TSStatusCode::SystemReadOnly),
        (605, TSStatusCode::WriteProcessError),
        (610, TSStatusCode::WalError),
        (620, TSStatusCode::WalEntryTooLarge),
        (700, TSStatusCode::SqlParseError),
        (801, TSStatusCode::WrongLoginPassword),
        (901, TSStatusCode::CreateRegionError),
        (1004, TSStatusCode::DataNodeNotExist),
        (1100, TSStatusCode::LoadFileError),
        (1599, TSStatusCode::AiNodeInternalError),
        (1800, TSStatusCode::PipeVersionError),
        (2207, TSStatusCode::RatisReadUnavailable),
        (2305, TSStatusCode::CannotDropRunningExternalService),
    ];
    for (code, variant) in samples {
        assert_eq!(variant.code(), code);
        assert_eq!(TSStatusCode::from_code(code), Some(variant));
    }
    assert_eq!(TSStatusCode::from_code(99999), None);
}

#[test]
fn partial_path_and_wildcard_matching() {
    let p = PartialPath::parse("root.sg.d1.s1").unwrap();
    assert_eq!(p.nodes(), &["root", "sg", "d1", "s1"]);
    assert_eq!(p.measurement(), "s1");
    assert_eq!(p.device_path().unwrap().to_string(), "root.sg.d1");
    assert_eq!(p.device_id().unwrap().to_string(), "root.sg.d1");
    assert!(!p.has_wildcard());

    let pat1 = PartialPath::parse("root.sg.*.s1").unwrap();
    let pat2 = PartialPath::parse("root.**").unwrap();
    let pat3 = PartialPath::parse("root.other.**").unwrap();
    assert!(pat1.has_wildcard());
    assert!(pat1.match_full_path(&p));
    assert!(pat2.match_full_path(&p));
    assert!(!pat3.match_full_path(&p));
}

#[test]
fn time_partition_calculator_handles_normal_negative_and_extremes() {
    let calc = TimePartitionCalculator::default(); // origin=0, interval=604_800_000 (7d)
    assert_eq!(calc.time_partition_id(0), 0);
    assert_eq!(calc.time_partition_id(604_799_999), 0);
    assert_eq!(calc.time_partition_id(604_800_000), 1);
    assert_eq!(calc.time_partition_id(-1), -1);
    assert_eq!(calc.time_partition_id(-604_800_000), -1);
    assert_eq!(calc.time_partition_id(-604_800_001), -2);

    assert_eq!(calc.time_partition_lower_bound(100), 0);
    assert_eq!(calc.time_partition_upper_bound(100), 604_800_000);
    assert_eq!(calc.time_partition_end_time(100), 604_799_999);
    assert!(calc.is_time_partition_start_time(0));
    assert!(calc.is_time_partition_start_time(604_800_000));
    assert!(!calc.is_time_partition_start_time(1));

    // Boundary safety near i64::MIN and i64::MAX
    assert_eq!(calc.time_partition_lower_bound(i64::MIN), i64::MIN);
    assert_eq!(calc.time_partition_upper_bound(i64::MAX), i64::MAX);
    assert_eq!(calc.time_partition_end_time(i64::MAX), i64::MAX);

    // Custom origin
    let c2 = TimePartitionCalculator::new(1000, 100);
    assert_eq!(c2.time_partition_id(1000), 0);
    assert_eq!(c2.time_partition_id(1099), 0);
    assert_eq!(c2.time_partition_id(1100), 1);
    assert_eq!(c2.time_partition_id(999), -1);
    assert_eq!(c2.time_partition_lower_bound(1050), 1000);
    assert_eq!(c2.time_partition_end_time(1050), 1099);
}
