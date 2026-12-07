//! Crash-safe atomic file persistence helpers (`write -> sync_all -> rename -> sync_parent_dir`).

use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

use crate::{IoTDBError, Result, TSStatusCode};

/// Atomically writes `data` to `path` with full `fsync` durability:
/// 1. Ensures parent directory exists.
/// 2. Writes bytes to a sibling temporary file (`<file>.tmp.<pid>`).
/// 3. Calls `File::sync_all()` to flush data + metadata to stable storage.
/// 4. Atomically renames the temporary file over `path`.
/// 5. Syncs the parent directory on Unix platforms so the rename is crash-durable.
pub fn atomic_write_synced(path: &Path, data: &[u8]) -> Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                IoTDBError::status(
                    TSStatusCode::InternalServerError,
                    format!("create parent dir for {}: {e}", path.display()),
                )
            })?;
        }
    }

    let tmp_name = format!(
        "{}.tmp.{}",
        path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("atomic"),
        std::process::id()
    );
    let tmp_path = path.with_file_name(tmp_name);

    {
        let mut file = File::create(&tmp_path).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("create tmp file {}: {e}", tmp_path.display()),
            )
        })?;
        file.write_all(data).map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("write tmp file {}: {e}", tmp_path.display()),
            )
        })?;
        file.sync_all().map_err(|e| {
            IoTDBError::status(
                TSStatusCode::InternalServerError,
                format!("fsync tmp file {}: {e}", tmp_path.display()),
            )
        })?;
    }

    fs::rename(&tmp_path, path).map_err(|e| {
        let _ = fs::remove_file(&tmp_path);
        IoTDBError::status(
            TSStatusCode::InternalServerError,
            format!(
                "atomic rename {} -> {}: {e}",
                tmp_path.display(),
                path.display()
            ),
        )
    })?;

    sync_parent_dir(path)?;
    Ok(())
}

/// Calls `sync_all()` on the parent directory of `path` on Unix platforms to persist
/// directory entry updates (such as renames). No-op on Windows where directory `fsync`
/// is not supported via standard `File::open`.
pub fn sync_parent_dir(path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                if let Ok(dir) = File::open(parent) {
                    let _ = dir.sync_all();
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_write_synced_creates_and_overwrites_cleanly() {
        let dir =
            std::env::temp_dir().join(format!("iotdb-atomic-write-test-{}", std::process::id()));
        let target = dir.join("state.json");
        atomic_write_synced(&target, b"{\"v\":1}").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"v\":1}");

        atomic_write_synced(&target, b"{\"v\":2}").unwrap();
        assert_eq!(fs::read(&target).unwrap(), b"{\"v\":2}");

        let _ = fs::remove_dir_all(&dir);
    }
}
