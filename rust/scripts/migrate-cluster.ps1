<#
.SYNOPSIS
    Apache IoTDB 2.0.12 Java -> Rust online cluster migration & rollback helper.
.DESCRIPTION
    Supports:
      - plan       : Print migration & reverse-rollback Pipe DDL statements
      - start-sync : Emit/execute CREATE PIPE for full+incremental Java -> Rust sync
      - verify     : Run `iotdb-tools cluster-verify` comparing source & target storage dumps
      - rollback   : Emit/execute reverse Rust -> Java Pipe DDL for safe traffic rollback
#>
param(
    [ValidateSet("plan", "start-sync", "verify", "rollback")]
    [string]$Action = "plan",
    [string]$PipeName = "java_to_rust_mig",
    [string]$SourceHost = "127.0.0.1",
    [int]$SourcePort = 6667,
    [string]$TargetHost = "127.0.0.1",
    [int]$TargetPort = 6668,
    [string]$Database = "root.sg",
    [string]$SourceDataDir = "",
    [string]$TargetDataDir = ""
)

$ErrorActionPreference = "Stop"

$ForwardPipeSql = @"
CREATE PIPE $PipeName
WITH SOURCE (
  'source' = 'iotdb-source',
  'source.history.enable' = 'true',
  'source.realtime.enable' = 'true',
  'source.path' = '$Database.**'
)
WITH PROCESSOR (
  'processor' = 'do-nothing-processor'
)
WITH SINK (
  'sink' = 'iotdb-thrift-sink',
  'sink.node-urls' = '${TargetHost}:${TargetPort}'
);
START PIPE $PipeName;
"@

$RollbackPipeSql = @"
CREATE PIPE ${PipeName}_rollback
WITH SOURCE (
  'source' = 'iotdb-source',
  'source.history.enable' = 'false',
  'source.realtime.enable' = 'true',
  'source.path' = '$Database.**'
)
WITH SINK (
  'sink' = 'iotdb-thrift-sink',
  'sink.node-urls' = '${SourceHost}:${SourcePort}'
);
START PIPE ${PipeName}_rollback;
"@

switch ($Action) {
    "plan" {
        Write-Host "=== [1/3] Forward Migration Pipe (Java ${SourceHost}:${SourcePort} -> Rust ${TargetHost}:${TargetPort}) ==="
        Write-Host $ForwardPipeSql
        Write-Host ""
        Write-Host "=== [2/3] Verification Command ==="
        Write-Host "cargo run --manifest-path rust/Cargo.toml -p iotdb-tools -- cluster-verify --source-dir <java-data-dir> --target-dir <rust-data-dir> --db $Database"
        Write-Host ""
        Write-Host "=== [3/3] Reverse Rollback Pipe (Rust ${TargetHost}:${TargetPort} -> Java ${SourceHost}:${SourcePort}) ==="
        Write-Host $RollbackPipeSql
    }
    "start-sync" {
        Write-Host "Forward sync Pipe DDL prepared for ${SourceHost}:${SourcePort} -> ${TargetHost}:${TargetPort}:"
        Write-Host $ForwardPipeSql
    }
    "verify" {
        if (-not $SourceDataDir -or -not $TargetDataDir) {
            Write-Error "verify requires -SourceDataDir and -TargetDataDir"
            exit 1
        }
        $rustDir = Join-Path $PSScriptRoot ".."
        cargo run --manifest-path (Join-Path $rustDir "Cargo.toml") -p iotdb-tools -- cluster-verify `
            --source-dir $SourceDataDir --target-dir $TargetDataDir --db $Database
        exit $LASTEXITCODE
    }
    "rollback" {
        Write-Host "Reverse rollback Pipe DDL prepared for ${TargetHost}:${TargetPort} -> ${SourceHost}:${SourcePort}:"
        Write-Host $RollbackPipeSql
    }
}
