//! Full data + metadata hot snapshot backup & checksum-verified restore for UU-IoTDB,
//! with optional S3/MinIO object-storage sync (`aws s3 sync`).

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

pub const SNAPSHOT_MANIFEST_NAME: &str = "snapshot-manifest.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotFileEntry {
    pub relative_path: String,
    pub size_bytes: u64,
    pub checksum_hex: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotBundleManifest {
    pub iotdb_version: String,
    pub file_count: usize,
    pub total_bytes: u64,
    pub files: Vec<SnapshotFileEntry>,
}

/// Captures a complete, checksum-verified snapshot bundle of `data_dir` (TsFiles, `.resource`,
/// `.mods2`, WAL, `catalog.redb`, `mtree-1.snapshot`, `mlog.bin`, `auth.snapshot`) into `bundle_dir`.
pub fn create_verified_snapshot_bundle(
    data_dir: &Path,
    bundle_dir: &Path,
) -> Result<SnapshotBundleManifest> {
    if !data_dir.exists() {
        bail!("data directory does not exist: {}", data_dir.display());
    }
    fs::create_dir_all(bundle_dir)
        .with_context(|| format!("create bundle dir {}", bundle_dir.display()))?;

    let mut entries = Vec::new();
    let mut total_bytes = 0u64;
    collect_and_copy(
        data_dir,
        data_dir,
        bundle_dir,
        &mut entries,
        &mut total_bytes,
    )?;
    entries.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));

    let manifest = SnapshotBundleManifest {
        iotdb_version: iotdb_common::IOTDB_VERSION.to_string(),
        file_count: entries.len(),
        total_bytes,
        files: entries,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)?;
    iotdb_common::atomic_write_synced(&bundle_dir.join(SNAPSHOT_MANIFEST_NAME), &manifest_bytes)
        .map_err(|e| anyhow::anyhow!("write snapshot manifest: {e}"))?;
    Ok(manifest)
}

/// Verifies every file's size and checksum against `snapshot-manifest.json` before restoring
/// the snapshot bundle into `target_dir`.
pub fn restore_verified_snapshot_bundle(bundle_dir: &Path, target_dir: &Path) -> Result<usize> {
    let manifest_path = bundle_dir.join(SNAPSHOT_MANIFEST_NAME);
    let raw = fs::read(&manifest_path)
        .with_context(|| format!("read manifest {}", manifest_path.display()))?;
    let manifest: SnapshotBundleManifest = serde_json::from_slice(&raw)?;

    // Phase 1: verify all checksums before touching target_dir.
    for entry in &manifest.files {
        let src = bundle_dir.join(&entry.relative_path);
        let bytes =
            fs::read(&src).with_context(|| format!("missing snapshot file {}", src.display()))?;
        if bytes.len() as u64 != entry.size_bytes {
            bail!(
                "size mismatch for {}: expected {}, got {}",
                entry.relative_path,
                entry.size_bytes,
                bytes.len()
            );
        }
        let actual = fnv1a_128_hex(&bytes);
        if actual != entry.checksum_hex {
            bail!(
                "checksum mismatch for {}: expected {}, got {}",
                entry.relative_path,
                entry.checksum_hex,
                actual
            );
        }
    }

    // Phase 2: restore atomically into target_dir.
    fs::create_dir_all(target_dir)?;
    for entry in &manifest.files {
        let src = bundle_dir.join(&entry.relative_path);
        let dst = target_dir.join(&entry.relative_path);
        let bytes = fs::read(&src)?;
        iotdb_common::atomic_write_synced(&dst, &bytes)
            .map_err(|e| anyhow::anyhow!("restore {}: {e}", dst.display()))?;
    }
    Ok(manifest.files.len())
}

/// Syncs a local snapshot bundle to or from an S3/MinIO URI using the standard `aws s3 sync` CLI
/// (supports `--endpoint-url` for self-hosted MinIO / Ceph RGW).
pub fn sync_bundle_with_s3(src: &str, dst: &str, endpoint_url: Option<&str>) -> Result<()> {
    let mut cmd = Command::new("aws");
    if let Some(ep) = endpoint_url {
        cmd.arg("--endpoint-url").arg(ep);
    }
    let status = cmd
        .args(["s3", "sync", src, dst])
        .status()
        .context("failed to execute `aws s3 sync` (ensure AWS CLI is installed on PATH)")?;
    if !status.success() {
        bail!("`aws s3 sync {src} {dst}` failed with exit status {status}");
    }
    Ok(())
}

fn collect_and_copy(
    root: &Path,
    cur: &Path,
    bundle_dir: &Path,
    entries: &mut Vec<SnapshotFileEntry>,
    total_bytes: &mut u64,
) -> Result<()> {
    for item in fs::read_dir(cur)? {
        let item = item?;
        let path: PathBuf = item.path();
        if path.is_dir() {
            collect_and_copy(root, &path, bundle_dir, entries, total_bytes)?;
            continue;
        }
        if !path.is_file() {
            continue;
        }
        let rel = path
            .strip_prefix(root)
            .unwrap_or(&path)
            .to_string_lossy()
            .replace('\\', "/");
        if rel == SNAPSHOT_MANIFEST_NAME || rel.ends_with(".tmp") {
            continue;
        }
        let bytes = fs::read(&path)?;
        let checksum_hex = fnv1a_128_hex(&bytes);
        let size_bytes = bytes.len() as u64;
        let dst = bundle_dir.join(&rel);
        iotdb_common::atomic_write_synced(&dst, &bytes)
            .map_err(|e| anyhow::anyhow!("copy snapshot file {rel}: {e}"))?;
        *total_bytes = total_bytes.saturating_add(size_bytes);
        entries.push(SnapshotFileEntry {
            relative_path: rel,
            size_bytes,
            checksum_hex,
        });
    }
    Ok(())
}

/// Deterministic 128-bit FNV-1a hex digest (zero external deps, 100% portable).
fn fnv1a_128_hex(data: &[u8]) -> String {
    const OFFSET_BASIS: u128 = 0x6c62272e07bb014262b821756295c58d;
    const PRIME: u128 = 0x0000000001000000000000000000013b;
    let mut hash = OFFSET_BASIS;
    for &b in data {
        hash ^= b as u128;
        hash = hash.wrapping_mul(PRIME);
    }
    format!("{hash:032x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_bundle_backup_verify_restore_and_detect_corruption() {
        let tmp = tempfile::tempdir().unwrap();
        let data_dir = tmp.path().join("data");
        let bundle_dir = tmp.path().join("bundle");
        let restored_dir = tmp.path().join("restored");

        fs::create_dir_all(data_dir.join("system")).unwrap();
        fs::write(data_dir.join("catalog.redb"), b"catalog-bytes-v1").unwrap();
        fs::write(
            data_dir.join("system").join("auth.snapshot"),
            b"{\"users\":{}}",
        )
        .unwrap();

        let manifest = create_verified_snapshot_bundle(&data_dir, &bundle_dir).unwrap();
        assert_eq!(manifest.file_count, 2);

        let restored = restore_verified_snapshot_bundle(&bundle_dir, &restored_dir).unwrap();
        assert_eq!(restored, 2);
        assert_eq!(
            fs::read(restored_dir.join("catalog.redb")).unwrap(),
            b"catalog-bytes-v1"
        );

        // Tamper with one byte in the bundle and verify restore rejects corruption!
        fs::write(bundle_dir.join("catalog.redb"), b"catalog-bytes-v2").unwrap();
        let err = restore_verified_snapshot_bundle(&bundle_dir, &tmp.path().join("bad"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("checksum mismatch"), "{err}");
    }
}
