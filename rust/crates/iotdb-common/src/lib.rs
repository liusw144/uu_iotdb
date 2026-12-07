// Ported from: iotdb-core/node-commons & iotdb-client/service-rpc
//! Common status codes, configuration types, data types, paths, and utilities for IoTDB Rust port.

pub mod config;
pub mod fs_util;
pub mod path;
pub mod properties;
pub mod status;
pub mod time_partition;

pub use config::{CompactionPriority, IoTDBConfig, TimestampPrecision, WalMode};
pub use fs_util::{atomic_write_synced, sync_parent_dir};
pub use path::PartialPath;
pub use properties::Properties;
pub use status::{IoTDBError, Result, TSStatusCode};
pub use time_partition::TimePartitionCalculator;

/// Target Apache IoTDB compatibility version.
pub const IOTDB_VERSION: &str = "2.0.12";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iotdb_version_matches_baseline() {
        assert_eq!(IOTDB_VERSION, "2.0.12");
    }
}
