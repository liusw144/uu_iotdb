// Ported from:
// - iotdb-core/node-commons/src/main/java/org/apache/iotdb/commons/conf/CommonConfig.java#CommonConfig
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/conf/IoTDBConfig.java#IoTDBConfig
// - iotdb-core/datanode/src/main/java/org/apache/iotdb/db/conf/IoTDBDescriptor.java#IoTDBDescriptor

use std::path::Path;

use crate::properties::Properties;
use crate::status::{IoTDBError, Result, TSStatusCode};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalMode {
    Disable,
    Sync,
    Async,
}

impl WalMode {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "DISABLE" => Ok(Self::Disable),
            "SYNC" => Ok(Self::Sync),
            "ASYNC" => Ok(Self::Async),
            other => Err(IoTDBError::status(
                TSStatusCode::ConfigurationError,
                format!("unknown wal_mode: {other}"),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampPrecision {
    Ms,
    Us,
    Ns,
}

impl TimestampPrecision {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "ms" => Ok(Self::Ms),
            "us" => Ok(Self::Us),
            "ns" => Ok(Self::Ns),
            other => Err(IoTDBError::status(
                TSStatusCode::ConfigurationError,
                format!("unknown timestamp_precision: {other}"),
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompactionPriority {
    InnerCross,
    CrossInner,
    Balance,
}

impl CompactionPriority {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_uppercase().as_str() {
            "INNER_CROSS" => Ok(Self::InnerCross),
            "CROSS_INNER" => Ok(Self::CrossInner),
            "BALANCE" => Ok(Self::Balance),
            other => Err(IoTDBError::status(
                TSStatusCode::ConfigurationError,
                format!("unknown compaction_priority: {other}"),
            )),
        }
    }
}

/// Storage-focused subset of Apache IoTDB 2.0.12 configuration (`IoTDBConfig.java` / `CommonConfig.java`).
/// All field names and defaults match `iotdb-system.properties.template`.
#[derive(Debug, Clone, PartialEq)]
pub struct IoTDBConfig {
    // Directories
    pub dn_system_dir: String,
    pub dn_data_dirs: Vec<String>,
    pub dn_wal_dirs: Vec<String>,

    // Time partition & timestamp precision
    pub time_partition_origin: i64,
    pub time_partition_interval: i64,
    pub timestamp_precision: TimestampPrecision,
    pub timestamp_precision_check_enabled: bool,

    // Memory / flush
    pub flush_proportion: f64,
    pub wal_buffer_queue_proportion: f64,
    pub seq_memtable_flush_interval_in_ms: i64,
    pub seq_memtable_flush_check_interval_in_ms: i64,
    pub unseq_memtable_flush_interval_in_ms: i64,
    pub unseq_memtable_flush_check_interval_in_ms: i64,
    pub flush_thread_count: usize,

    // WAL
    pub wal_mode: WalMode,
    pub wal_async_mode_fsync_delay_in_ms: i64,
    pub wal_sync_mode_fsync_delay_in_ms: i64,
    pub wal_buffer_size_in_byte: usize,
    pub wal_entry_size_limit_in_byte: i64,
    pub wal_file_list_cache_enabled: bool,
    pub wal_file_size_threshold_in_byte: i64,
    pub wal_min_effective_info_ratio: f64,
    pub wal_memtable_snapshot_threshold_in_byte: i64,
    pub wal_throttle_threshold_in_byte: i64,

    // Compaction
    pub enable_seq_space_compaction: bool,
    pub enable_unseq_space_compaction: bool,
    pub enable_cross_space_compaction: bool,
    pub compaction_priority: CompactionPriority,
    pub compaction_thread_count: usize,
    pub compaction_max_aligned_series_num_in_one_batch: usize,
    pub compaction_schedule_interval_in_ms: i64,
    pub compaction_write_throughput_mb_per_sec: i64,
    pub compaction_read_throughput_mb_per_sec: i64,
    pub compaction_read_operation_per_sec: i64,
    pub compaction_schedule_thread_num: usize,
}

impl Default for IoTDBConfig {
    fn default() -> Self {
        Self {
            dn_system_dir: "data/datanode/system".to_string(),
            dn_data_dirs: vec!["data/datanode/data".to_string()],
            dn_wal_dirs: vec!["data/datanode/wal".to_string()],

            time_partition_origin: 0,
            time_partition_interval: 604_800_000, // 7 days in ms
            timestamp_precision: TimestampPrecision::Ms,
            timestamp_precision_check_enabled: true,

            flush_proportion: 0.4,
            wal_buffer_queue_proportion: 0.1,
            seq_memtable_flush_interval_in_ms: 600_000,
            seq_memtable_flush_check_interval_in_ms: 30_000,
            unseq_memtable_flush_interval_in_ms: 600_000,
            unseq_memtable_flush_check_interval_in_ms: 30_000,
            flush_thread_count: 0,

            wal_mode: WalMode::Async,
            wal_async_mode_fsync_delay_in_ms: 1_000,
            wal_sync_mode_fsync_delay_in_ms: 3,
            wal_buffer_size_in_byte: 33_554_432, // 32 MiB
            wal_entry_size_limit_in_byte: -1,
            wal_file_list_cache_enabled: true,
            wal_file_size_threshold_in_byte: 31_457_280, // 30 MiB
            wal_min_effective_info_ratio: 0.1,
            wal_memtable_snapshot_threshold_in_byte: 8_388_608, // 8 MiB
            wal_throttle_threshold_in_byte: 214_748_364_800,    // 200 GiB

            enable_seq_space_compaction: true,
            enable_unseq_space_compaction: true,
            enable_cross_space_compaction: true,
            compaction_priority: CompactionPriority::InnerCross,
            compaction_thread_count: 10,
            compaction_max_aligned_series_num_in_one_batch: 10,
            compaction_schedule_interval_in_ms: 60_000,
            compaction_write_throughput_mb_per_sec: 16,
            compaction_read_throughput_mb_per_sec: 0,
            compaction_read_operation_per_sec: 0,
            compaction_schedule_thread_num: 4,
        }
    }
}

impl IoTDBConfig {
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self> {
        let props = Properties::from_file(path)?;
        Self::from_properties(&props)
    }

    pub fn from_properties(props: &Properties) -> Result<Self> {
        let mut cfg = Self::default();

        if let Some(v) = props.get("dn_system_dir") {
            cfg.dn_system_dir = v.to_string();
        }
        if let Some(v) = props.get("dn_data_dirs") {
            cfg.dn_data_dirs = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }
        if let Some(v) = props.get("dn_wal_dirs") {
            cfg.dn_wal_dirs = v
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
        }

        if let Some(v) = props.get_i64("time_partition_origin")? {
            cfg.time_partition_origin = v;
        }
        if let Some(v) = props.get_i64("time_partition_interval")? {
            cfg.time_partition_interval = v;
        }
        if let Some(v) = props.get("timestamp_precision") {
            cfg.timestamp_precision = TimestampPrecision::parse(v)?;
        }
        if let Some(v) = props.get_bool("timestamp_precision_check_enabled")? {
            cfg.timestamp_precision_check_enabled = v;
        }

        if let Some(v) = props.get_f64("flush_proportion")? {
            cfg.flush_proportion = v;
        }
        if let Some(v) = props.get_f64("wal_buffer_queue_proportion")? {
            cfg.wal_buffer_queue_proportion = v;
        }
        if let Some(v) = props.get_i64("seq_memtable_flush_interval_in_ms")? {
            cfg.seq_memtable_flush_interval_in_ms = v;
        }
        if let Some(v) = props.get_i64("seq_memtable_flush_check_interval_in_ms")? {
            cfg.seq_memtable_flush_check_interval_in_ms = v;
        }
        if let Some(v) = props.get_i64("unseq_memtable_flush_interval_in_ms")? {
            cfg.unseq_memtable_flush_interval_in_ms = v;
        }
        if let Some(v) = props.get_i64("unseq_memtable_flush_check_interval_in_ms")? {
            cfg.unseq_memtable_flush_check_interval_in_ms = v;
        }
        if let Some(v) = props.get_usize("flush_thread_count")? {
            cfg.flush_thread_count = v;
        }

        if let Some(v) = props.get("wal_mode") {
            cfg.wal_mode = WalMode::parse(v)?;
        }
        if let Some(v) = props.get_i64("wal_async_mode_fsync_delay_in_ms")? {
            cfg.wal_async_mode_fsync_delay_in_ms = v;
        }
        if let Some(v) = props.get_i64("wal_sync_mode_fsync_delay_in_ms")? {
            cfg.wal_sync_mode_fsync_delay_in_ms = v;
        }
        if let Some(v) = props.get_usize("wal_buffer_size_in_byte")? {
            cfg.wal_buffer_size_in_byte = v;
        }
        if let Some(v) = props.get_i64("wal_entry_size_limit_in_byte")? {
            cfg.wal_entry_size_limit_in_byte = v;
        }
        if let Some(v) = props.get_bool("wal_file_list_cache_enabled")? {
            cfg.wal_file_list_cache_enabled = v;
        }
        if let Some(v) = props.get_i64("wal_file_size_threshold_in_byte")? {
            cfg.wal_file_size_threshold_in_byte = v;
        }
        if let Some(v) = props.get_f64("wal_min_effective_info_ratio")? {
            cfg.wal_min_effective_info_ratio = v;
        }
        if let Some(v) = props.get_i64("wal_memtable_snapshot_threshold_in_byte")? {
            cfg.wal_memtable_snapshot_threshold_in_byte = v;
        }
        if let Some(v) = props.get_i64("wal_throttle_threshold_in_byte")? {
            cfg.wal_throttle_threshold_in_byte = v;
        }

        if let Some(v) = props.get_bool("enable_seq_space_compaction")? {
            cfg.enable_seq_space_compaction = v;
        }
        if let Some(v) = props.get_bool("enable_unseq_space_compaction")? {
            cfg.enable_unseq_space_compaction = v;
        }
        if let Some(v) = props.get_bool("enable_cross_space_compaction")? {
            cfg.enable_cross_space_compaction = v;
        }
        if let Some(v) = props.get("compaction_priority") {
            cfg.compaction_priority = CompactionPriority::parse(v)?;
        }
        if let Some(v) = props.get_usize("compaction_thread_count")? {
            cfg.compaction_thread_count = v;
        }
        if let Some(v) = props.get_usize("compaction_max_aligned_series_num_in_one_batch")? {
            cfg.compaction_max_aligned_series_num_in_one_batch = v;
        }
        if let Some(v) = props.get_i64("compaction_schedule_interval_in_ms")? {
            cfg.compaction_schedule_interval_in_ms = v;
        }
        if let Some(v) = props.get_i64("compaction_write_throughput_mb_per_sec")? {
            cfg.compaction_write_throughput_mb_per_sec = v;
        }
        if let Some(v) = props.get_i64("compaction_read_throughput_mb_per_sec")? {
            cfg.compaction_read_throughput_mb_per_sec = v;
        }
        if let Some(v) = props.get_i64("compaction_read_operation_per_sec")? {
            cfg.compaction_read_operation_per_sec = v;
        }
        if let Some(v) = props.get_usize("compaction_schedule_thread_num")? {
            cfg.compaction_schedule_thread_num = v;
        }

        Ok(cfg)
    }
}
