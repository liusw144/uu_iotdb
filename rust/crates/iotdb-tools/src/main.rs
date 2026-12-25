// Ported from: iotdb-core/datanode & tsfile diagnostic utilities
//! Diagnostic CLI utilities (`tsfile-dump`, `wal-dump`, `storage-dump`, `upgrade-check`).

use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(
    name = "iotdb-tools",
    version,
    about = "IoTDB Rust diagnostic and compatibility tools"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Print baseline target versions
    Info,
    /// Dump a TsFile into canonical Section 7.2 JSON
    TsfileDump {
        /// Path to input .tsfile
        #[arg(long = "in")]
        input: PathBuf,
        /// Optional output JSON path (prints to stdout if omitted)
        #[arg(long = "out")]
        output: Option<PathBuf>,
    },
    /// Dump a WAL (.wal) file into canonical JSON
    WalDump {
        /// Path to input .wal file
        #[arg(long = "in")]
        input: PathBuf,
        /// Optional output JSON path (prints to stdout if omitted)
        #[arg(long = "out")]
        output: Option<PathBuf>,
    },
    /// Dump all data of a database from an IoTDB datanode directory into canonical JSON
    StorageDump {
        /// Path to IoTDB datanode directory (containing data/ and wal/)
        #[arg(long = "data-dir")]
        data_dir: PathBuf,
        /// Database name (e.g. root.sg or mydb)
        #[arg(long = "db")]
        db: String,
        /// Optional output JSON path (prints to stdout if omitted)
        #[arg(long = "out")]
        output: Option<PathBuf>,
    },
    /// Read-only in-place upgrade pre-flight compatibility check
    UpgradeCheck {
        /// Path to IoTDB data directory to inspect
        #[arg(long = "data-dir")]
        data_dir: PathBuf,
        /// Optional output JSON path
        #[arg(long = "out")]
        output: Option<PathBuf>,
    },
    /// Backup metadata files for one-click rollback before in-place upgrade
    BackupMetadata {
        #[arg(long = "data-dir")]
        data_dir: PathBuf,
        #[arg(long = "backup-dir")]
        backup_dir: PathBuf,
    },
    /// Restore metadata files from a rollback backup directory
    RollbackMetadata {
        #[arg(long = "backup-dir")]
        backup_dir: PathBuf,
        #[arg(long = "data-dir")]
        data_dir: PathBuf,
    },
    /// Compare source and target cluster storage dumps for online migration verification
    ClusterVerify {
        #[arg(long = "source-dir")]
        source_dir: PathBuf,
        #[arg(long = "target-dir")]
        target_dir: PathBuf,
        #[arg(long = "db")]
        db: String,
        #[arg(long = "out")]
        output: Option<PathBuf>,
    },
    /// Create a checksum-verified full snapshot bundle (optionally synced to S3/MinIO)
    SnapshotBackup {
        #[arg(long = "data-dir")]
        data_dir: PathBuf,
        #[arg(long = "bundle-dir")]
        bundle_dir: PathBuf,
        /// Optional S3/MinIO destination URI (e.g. `s3://my-bucket/uu-iotdb/snap1`)
        #[arg(long = "s3-uri")]
        s3_uri: Option<String>,
        /// Optional S3-compatible endpoint URL (e.g. `http://127.0.0.1:9000` for MinIO)
        #[arg(long = "s3-endpoint")]
        s3_endpoint: Option<String>,
    },
    /// Verify checksums and restore a snapshot bundle (optionally pulled from S3/MinIO)
    SnapshotRestore {
        #[arg(long = "bundle-dir")]
        bundle_dir: PathBuf,
        #[arg(long = "data-dir")]
        data_dir: PathBuf,
        /// Optional S3/MinIO source URI to download before restoring
        #[arg(long = "s3-uri")]
        s3_uri: Option<String>,
        /// Optional S3-compatible endpoint URL (e.g. `http://127.0.0.1:9000` for MinIO)
        #[arg(long = "s3-endpoint")]
        s3_endpoint: Option<String>,
    },
    /// Interactive (or single-shot `-e`) SQL CLI shell for Tree and Table models
    Shell {
        /// DataNode REST host
        #[arg(short = 'H', long = "host", default_value = "127.0.0.1")]
        host: String,
        /// DataNode REST port
        #[arg(short = 'p', long = "port", default_value_t = 18080)]
        port: u16,
        /// Username
        #[arg(short = 'u', long = "user", default_value = "root")]
        user: String,
        /// Password
        #[arg(short = 'P', long = "password", default_value = "root")]
        password: String,
        /// SQL dialect: `tree` or `table`
        #[arg(short = 'd', long = "dialect", default_value = "tree")]
        dialect: String,
        /// Optional default database (for `table` dialect)
        #[arg(long = "db")]
        database: Option<String>,
        /// Execute a single SQL statement and exit
        #[arg(short = 'e', long = "execute")]
        execute: Option<String>,
    },
    /// Batch import CSV data into Tree or Table model via REST
    ImportData {
        #[arg(short = 'H', long = "host", default_value = "127.0.0.1")]
        host: String,
        #[arg(short = 'p', long = "port", default_value_t = 18080)]
        port: u16,
        #[arg(short = 'u', long = "user", default_value = "root")]
        user: String,
        #[arg(short = 'P', long = "password", default_value = "root")]
        password: String,
        #[arg(short = 'd', long = "dialect", default_value = "tree")]
        dialect: String,
        #[arg(long = "db")]
        database: Option<String>,
        /// Target table name (required when `--dialect table`)
        #[arg(long = "table")]
        table: Option<String>,
        /// Input CSV file path
        #[arg(long = "in")]
        input: PathBuf,
    },
    /// Export SQL query results to an RFC 4180 CSV file via REST
    ExportData {
        #[arg(short = 'H', long = "host", default_value = "127.0.0.1")]
        host: String,
        #[arg(short = 'p', long = "port", default_value_t = 18080)]
        port: u16,
        #[arg(short = 'u', long = "user", default_value = "root")]
        user: String,
        #[arg(short = 'P', long = "password", default_value = "root")]
        password: String,
        #[arg(short = 'd', long = "dialect", default_value = "tree")]
        dialect: String,
        #[arg(long = "db")]
        database: Option<String>,
        /// SELECT SQL statement to export
        #[arg(long = "sql")]
        sql: String,
        /// Output CSV file path
        #[arg(long = "out")]
        output: PathBuf,
    },
    /// Load a local TsFile (or directory of TsFiles) into a DataNode via `LOAD` SQL
    LoadTsfile {
        #[arg(short = 'H', long = "host", default_value = "127.0.0.1")]
        host: String,
        #[arg(short = 'p', long = "port", default_value_t = 18080)]
        port: u16,
        #[arg(short = 'u', long = "user", default_value = "root")]
        user: String,
        #[arg(short = 'P', long = "password", default_value = "root")]
        password: String,
        #[arg(short = 'd', long = "dialect", default_value = "tree")]
        dialect: String,
        #[arg(long = "db")]
        database: Option<String>,
        /// Path to .tsfile or directory accessible by the DataNode
        #[arg(long = "path")]
        path: PathBuf,
        /// Optional `delete` or `none`
        #[arg(long = "on-success")]
        on_success: Option<String>,
        /// Optional Tree database level
        #[arg(long = "database-level")]
        database_level: Option<usize>,
    },
    /// Export Tree or Table schema DDL statements to a runnable `.sql` file
    ExportSchema {
        #[arg(short = 'H', long = "host", default_value = "127.0.0.1")]
        host: String,
        #[arg(short = 'p', long = "port", default_value_t = 18080)]
        port: u16,
        #[arg(short = 'u', long = "user", default_value = "root")]
        user: String,
        #[arg(short = 'P', long = "password", default_value = "root")]
        password: String,
        #[arg(short = 'd', long = "dialect", default_value = "tree")]
        dialect: String,
        #[arg(long = "db")]
        database: Option<String>,
        /// Output `.sql` schema file path
        #[arg(long = "out")]
        output: PathBuf,
    },
    /// Import Tree or Table schema DDL statements from a `.sql` file
    ImportSchema {
        #[arg(short = 'H', long = "host", default_value = "127.0.0.1")]
        host: String,
        #[arg(short = 'p', long = "port", default_value_t = 18080)]
        port: u16,
        #[arg(short = 'u', long = "user", default_value = "root")]
        user: String,
        #[arg(short = 'P', long = "password", default_value = "root")]
        password: String,
        #[arg(short = 'd', long = "dialect", default_value = "tree")]
        dialect: String,
        #[arg(long = "db")]
        database: Option<String>,
        /// Input `.sql` schema file path
        #[arg(long = "in")]
        input: PathBuf,
    },
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Info => {
            println!(
                "IoTDB {} / TsFile {}",
                iotdb_common::IOTDB_VERSION,
                tsfile::tsfile_spec_version()
            );
        }
        Commands::TsfileDump { input, output } => {
            let reader = tsfile::reader::TsFileSequenceReader::open(&input)?;
            let json_val = reader.dump_to_canonical_json()?;
            write_json_output(&json_val, output)?;
        }
        Commands::WalDump { input, output } => {
            let content = iotdb_wal::read_wal_file(&input)?;
            let json_val = iotdb_wal::dump_wal_to_json(&content);
            write_json_output(&json_val, output)?;
        }
        Commands::StorageDump {
            data_dir,
            db,
            output,
        } => {
            let json_val = iotdb_storage::dump_database_storage(&data_dir, &db)?;
            write_json_output(&json_val, output)?;
        }
        Commands::UpgradeCheck { data_dir, output } => {
            let report = iotdb_tools::run_upgrade_check(&data_dir)?;
            let json_val = serde_json::to_value(&report)?;
            write_json_output(&json_val, output)?;
            if !report.compatible {
                std::process::exit(2);
            }
        }
        Commands::BackupMetadata {
            data_dir,
            backup_dir,
        } => {
            let manifest = iotdb_tools::backup_metadata_for_rollback(&data_dir, &backup_dir)?;
            println!("Backed up {} metadata files", manifest.files.len());
        }
        Commands::RollbackMetadata {
            backup_dir,
            data_dir,
        } => {
            let count = iotdb_tools::restore_metadata_from_backup(&backup_dir, &data_dir)?;
            println!("Restored {count} metadata files");
        }
        Commands::ClusterVerify {
            source_dir,
            target_dir,
            db,
            output,
        } => {
            let report = iotdb_tools::verify_cluster_dumps(&source_dir, &target_dir, &db)?;
            let json_val = serde_json::to_value(&report)?;
            write_json_output(&json_val, output)?;
            if !report.matched {
                std::process::exit(2);
            }
        }
        Commands::SnapshotBackup {
            data_dir,
            bundle_dir,
            s3_uri,
            s3_endpoint,
        } => {
            let manifest = iotdb_tools::create_verified_snapshot_bundle(&data_dir, &bundle_dir)?;
            println!(
                "Created verified snapshot bundle: {} files ({} bytes)",
                manifest.file_count, manifest.total_bytes
            );
            if let Some(uri) = s3_uri {
                iotdb_tools::sync_bundle_with_s3(
                    &bundle_dir.to_string_lossy(),
                    &uri,
                    s3_endpoint.as_deref(),
                )?;
                println!("Synced snapshot bundle to {uri}");
            }
        }
        Commands::SnapshotRestore {
            bundle_dir,
            data_dir,
            s3_uri,
            s3_endpoint,
        } => {
            if let Some(uri) = s3_uri {
                std::fs::create_dir_all(&bundle_dir)?;
                iotdb_tools::sync_bundle_with_s3(
                    &uri,
                    &bundle_dir.to_string_lossy(),
                    s3_endpoint.as_deref(),
                )?;
            }
            let count = iotdb_tools::restore_verified_snapshot_bundle(&bundle_dir, &data_dir)?;
            println!(
                "Verified and restored {count} snapshot files into {}",
                data_dir.display()
            );
        }
        Commands::Shell {
            host,
            port,
            user,
            password,
            dialect,
            database,
            execute,
        } => {
            iotdb_tools::run_shell(iotdb_tools::ShellConfig {
                host,
                port,
                username: user,
                password,
                dialect,
                database,
                execute,
            })?;
        }
        Commands::ImportData {
            host,
            port,
            user,
            password,
            dialect,
            database,
            table,
            input,
        } => {
            let cfg = iotdb_tools::BatchConnConfig {
                host,
                port,
                username: user,
                password,
                dialect,
                database,
            };
            let rep = iotdb_tools::import_data_csv(&cfg, &input, table.as_deref())?;
            println!(
                "Imported {} rows ({} statements)",
                rep.rows_imported, rep.statements_executed
            );
        }
        Commands::ExportData {
            host,
            port,
            user,
            password,
            dialect,
            database,
            sql,
            output,
        } => {
            let cfg = iotdb_tools::BatchConnConfig {
                host,
                port,
                username: user,
                password,
                dialect,
                database,
            };
            let rep = iotdb_tools::export_data_csv(&cfg, &sql, &output)?;
            println!(
                "Exported {} rows ({} columns) to {}",
                rep.rows_exported,
                rep.columns.len(),
                output.display()
            );
        }
        Commands::LoadTsfile {
            host,
            port,
            user,
            password,
            dialect,
            database,
            path,
            on_success,
            database_level,
        } => {
            let cfg = iotdb_tools::BatchConnConfig {
                host,
                port,
                username: user,
                password,
                dialect,
                database,
            };
            let msg = iotdb_tools::load_tsfile_remote(
                &cfg,
                &path,
                on_success.as_deref(),
                database_level,
            )?;
            println!("{msg}");
        }
        Commands::ExportSchema {
            host,
            port,
            user,
            password,
            dialect,
            database,
            output,
        } => {
            let cfg = iotdb_tools::BatchConnConfig {
                host,
                port,
                username: user,
                password,
                dialect,
                database,
            };
            let rep = iotdb_tools::export_schema_sql(&cfg, &output)?;
            println!(
                "Exported {} schema statements to {}",
                rep.statements_exported,
                output.display()
            );
        }
        Commands::ImportSchema {
            host,
            port,
            user,
            password,
            dialect,
            database,
            input,
        } => {
            let cfg = iotdb_tools::BatchConnConfig {
                host,
                port,
                username: user,
                password,
                dialect,
                database,
            };
            let rep = iotdb_tools::import_schema_sql(&cfg, &input)?;
            println!(
                "Imported {} schema statements from {}",
                rep.statements_executed,
                input.display()
            );
        }
    }
    Ok(())
}

fn write_json_output(json_val: &serde_json::Value, output: Option<PathBuf>) -> Result<()> {
    let rendered = serde_json::to_string_pretty(json_val)?;
    if let Some(out_path) = output {
        if let Some(parent) = out_path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        std::fs::write(&out_path, rendered)?;
    } else {
        println!("{rendered}");
    }
    Ok(())
}
