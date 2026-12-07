// Ported from: iotdb-core/datanode & tsfile diagnostic utilities
//! Library helpers for `iotdb-tools` (`upgrade-check`, rollback backup, cluster verification).

pub mod migrate;
pub mod upgrade;

pub use migrate::{verify_cluster_dumps, ClusterVerifyReport};
pub use upgrade::{
    backup_metadata_for_rollback, restore_metadata_from_backup, run_upgrade_check,
    RollbackManifest, UpgradeCheckReport,
};
