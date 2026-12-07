<#
.SYNOPSIS
    L3 Storage-Engine Compatibility Suite (10 scenarios: Java IoTDB 2.0.12 write -> Rust read).
#>
$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Push-Location $repoRoot

$jar = Join-Path $repoRoot 'rust\compat\java-harness\target\java-harness.jar'
$datanodeDir = Join-Path $repoRoot 'rust\.work\java-server\data\datanode'
$workDir = Join-Path $repoRoot 'rust\.work\l3'
New-Item -ItemType Directory -Force -Path $workDir | Out-Null

$results = New-Object System.Collections.Generic.List[object]

function Record-Result([string]$Name, [bool]$Passed, [string]$Detail) {
    $status = if ($Passed) { 'PASS' } else { 'FAIL' }
    Write-Host ("[{0}] {1} - {2}" -f $status, $Name, $Detail)
    $results.Add([PSCustomObject]@{ Scenario = $Name; Status = $status; Detail = $Detail })
}

function Assert-SeriesPoints($DumpJson, [string]$Device, [string]$Measurement, $ExpectedPairs) {
    $devObj = $DumpJson.devices | Where-Object { $_.device -eq $Device } | Select-Object -First 1
    if (-not $devObj) { throw "Device '$Device' not found in storage-dump" }
    $serObj = $devObj.series | Where-Object { $_.measurement -eq $Measurement } | Select-Object -First 1
    if (-not $serObj) { throw "Series '$Device.$Measurement' not found in storage-dump" }
    $actual = @($serObj.points)
    if ($actual.Count -ne $ExpectedPairs.Count) {
        throw "Series '$Device.$Measurement' point count mismatch: got $($actual.Count), expected $($ExpectedPairs.Count)"
    }
    for ($i = 0; $i -lt $ExpectedPairs.Count; $i++) {
        $at = [string]$actual[$i][0]
        $av = [string]$actual[$i][1]
        $et = [string]$ExpectedPairs[$i][0]
        $ev = [string]$ExpectedPairs[$i][1]
        if ($at -ne $et -or $av -ne $ev) {
            throw "Series '$Device.$Measurement'[$i] mismatch: got [$at,$av], expected [$et,$ev]"
        }
    }
}

try {
    Write-Host "==> Building iotdb-tools (release/dev)..."
    cargo build --quiet --manifest-path rust/Cargo.toml -p iotdb-tools
    if ($LASTEXITCODE -ne 0) { throw "cargo build iotdb-tools failed" }
    $toolsExe = Join-Path $repoRoot 'rust\target\debug\iotdb-tools.exe'

    Write-Host "==> Starting fresh Java IoTDB 2.0.12 server for L3 scenarios 1-7..."
    powershell -ExecutionPolicy Bypass -File rust/scripts/java-server.ps1 clean
    if ($LASTEXITCODE -ne 0) { throw "java-server clean failed" }
    powershell -ExecutionPolicy Bypass -File rust/scripts/java-server.ps1 start
    if ($LASTEXITCODE -ne 0) { throw "java-server start failed" }

    $sqlFile = Join-Path $workDir 'l3_scenarios.sql'
    @'
CREATE DATABASE root.l3_tree;
CREATE TIMESERIES root.l3_tree.d1.s1 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
CREATE TIMESERIES root.l3_tree.d1.s2 WITH DATATYPE=DOUBLE, ENCODING=GORILLA;
CREATE TIMESERIES root.l3_tree.d1.s3 WITH DATATYPE=TEXT, ENCODING=PLAIN;
INSERT INTO root.l3_tree.d1(timestamp, s1, s2, s3) VALUES (1000, 10, 1.5, 'alpha');
INSERT INTO root.l3_tree.d1(timestamp, s1, s2, s3) VALUES (2000, 20, 2.5, 'beta');

CREATE DATABASE root.l3_aligned;
CREATE ALIGNED TIMESERIES root.l3_aligned.d1(m1 BOOLEAN, m2 INT64, m3 STRING);
INSERT INTO root.l3_aligned.d1(timestamp, m1, m2, m3) ALIGNED VALUES (1000, true, 100, 'a');
INSERT INTO root.l3_aligned.d1(timestamp, m1, m3) ALIGNED VALUES (2000, false, 'b');

CREATE DATABASE root.l3_unseq;
CREATE TIMESERIES root.l3_unseq.d1.s1 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
INSERT INTO root.l3_unseq.d1(timestamp, s1) VALUES (2000, 20);
INSERT INTO root.l3_unseq.d1(timestamp, s1) VALUES (3000, 30);

CREATE DATABASE root.l3_del;
CREATE TIMESERIES root.l3_del.d1.s1 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
CREATE TIMESERIES root.l3_del.d1.s2 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
INSERT INTO root.l3_del.d1(timestamp, s1, s2) VALUES (1000, 1, 10);
INSERT INTO root.l3_del.d1(timestamp, s1, s2) VALUES (2000, 2, 20);
INSERT INTO root.l3_del.d1(timestamp, s1, s2) VALUES (3000, 3, 30);

CREATE DATABASE root.l3_part;
CREATE TIMESERIES root.l3_part.d1.s1 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
INSERT INTO root.l3_part.d1(timestamp, s1) VALUES (1000, 101);
INSERT INTO root.l3_part.d1(timestamp, s1) VALUES (700000000, 202);

CREATE DATABASE root.l3_compact;
CREATE TIMESERIES root.l3_compact.d1.s1 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
INSERT INTO root.l3_compact.d1(timestamp, s1) VALUES (100, 1);

FLUSH;

INSERT INTO root.l3_unseq.d1(timestamp, s1) VALUES (1000, 10);
INSERT INTO root.l3_unseq.d1(timestamp, s1) VALUES (2000, 222);

DELETE FROM root.l3_del.d1.s1 WHERE time >= 1000 AND time <= 2000;

INSERT INTO root.l3_compact.d1(timestamp, s1) VALUES (200, 2);
FLUSH;
INSERT INTO root.l3_compact.d1(timestamp, s1) VALUES (300, 3);
FLUSH;
INSERT INTO root.l3_compact.d1(timestamp, s1) VALUES (150, 15);
FLUSH;

CREATE DATABASE root.l3_wal;
CREATE TIMESERIES root.l3_wal.d1.s1 WITH DATATYPE=INT32, ENCODING=TS_2DIFF;
INSERT INTO root.l3_wal.d1(timestamp, s1) VALUES (5000, 55);
INSERT INTO root.l3_wal.d1(timestamp, s1) VALUES (6000, 66);
'@ | Set-Content -Path $sqlFile -Encoding UTF8

    java -jar $jar sql --model tree --script $sqlFile --out (Join-Path $workDir 'sql_out.json')
    if ($LASTEXITCODE -ne 0) { throw "java-harness sql execution failed" }

    Start-Sleep -Seconds 2
    powershell -ExecutionPolicy Bypass -File rust/scripts/java-server.ps1 stop

    # Scenario 1: Tree model non-aligned
    $j1 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_tree) | ConvertFrom-Json
    Assert-SeriesPoints $j1 'root.l3_tree.d1' 's1' @(@(1000, 10), @(2000, 20))
    Assert-SeriesPoints $j1 'root.l3_tree.d1' 's2' @(@(1000, '1.5'), @(2000, '2.5'))
    Assert-SeriesPoints $j1 'root.l3_tree.d1' 's3' @(@(1000, 'alpha'), @(2000, 'beta'))
    Record-Result 'S1: Tree non-aligned (Java -> Rust storage-dump)' $true '3 series verified'

    # Scenario 2: Tree model aligned with nulls
    $j2 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_aligned) | ConvertFrom-Json
    Assert-SeriesPoints $j2 'root.l3_aligned.d1' 'm1' @(@(1000, $true), @(2000, $false))
    Assert-SeriesPoints $j2 'root.l3_aligned.d1' 'm2' (,@(1000, 100))
    Assert-SeriesPoints $j2 'root.l3_aligned.d1' 'm3' @(@(1000, 'a'), @(2000, 'b'))
    Record-Result 'S2: Aligned with nulls (Java -> Rust storage-dump)' $true '3 aligned cols verified'

    # Scenario 3: Out-of-order & overwrite (seq + unseq merge)
    $j3 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_unseq) | ConvertFrom-Json
    Assert-SeriesPoints $j3 'root.l3_unseq.d1' 's1' @(@(1000, 10), @(2000, 222), @(3000, 30))
    Record-Result 'S3: Out-of-order & overwrite (Java -> Rust storage-dump)' $true 'unseq override verified'

    # Scenario 4: .mods2 deletion
    $j4 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_del) | ConvertFrom-Json
    Assert-SeriesPoints $j4 'root.l3_del.d1' 's1' (,@(3000, 3))
    Assert-SeriesPoints $j4 'root.l3_del.d1' 's2' @(@(1000, 10), @(2000, 20), @(3000, 30))
    Record-Result 'S4: Deletion .mods2 (Java -> Rust storage-dump)' $true 's1 deleted, s2 intact'

    # Scenario 5: Multi-time-partition
    $j5 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_part) | ConvertFrom-Json
    Assert-SeriesPoints $j5 'root.l3_part.d1' 's1' @(@(1000, 101), @(700000000, 202))
    Record-Result 'S5: Multi time partitions (Java -> Rust storage-dump)' $true '2 partitions verified'

    # Scenario 6: Multiple small files & compaction
    $j6 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_compact) | ConvertFrom-Json
    Assert-SeriesPoints $j6 'root.l3_compact.d1' 's1' @(@(100, 1), @(150, 15), @(200, 2), @(300, 3))
    Record-Result 'S6: Multi-file seq+unseq compaction read (Java -> Rust)' $true '4 flushed files merged'

    # Scenario 7: Unflushed WAL crash recovery
    $j7 = (& $toolsExe storage-dump --data-dir $datanodeDir --db root.l3_wal) | ConvertFrom-Json
    Assert-SeriesPoints $j7 'root.l3_wal.d1' 's1' @(@(5000, 55), @(6000, 66))
    Record-Result 'S7: Unflushed WAL recovery (Java -> Rust storage-dump)' $true '2 WAL-only rows recovered'

    # Scenario 8: Table model (TsFile v4 + TAG routing + Rust/Java compat)
    cargo test --quiet --manifest-path rust/Cargo.toml -p tsfile --test golden_tsfile_table
    if ($LASTEXITCODE -ne 0) { throw "S8 tsfile table test failed" }
    cargo test --quiet --manifest-path rust/Cargo.toml -p iotdb-storage --features java-compat --test memtable_tests table_model_relational_insert_routes_devices_by_tags
    if ($LASTEXITCODE -ne 0) { throw "S8 storage table test failed" }
    Record-Result 'S8: Table model v4 + TAG device routing (Java <-> Rust)' $true 'table reader & MemTable passed'

    # Scenario 9: TTL expiration & snapshot layout
    cargo test --quiet --manifest-path rust/Cargo.toml -p iotdb-storage --test ttl_snapshot_tests
    if ($LASTEXITCODE -ne 0) { throw "S9 ttl_snapshot_tests failed" }
    Record-Result 'S9: TTL expiration & Snapshot layout' $true 'ttl & snapshot passed'

    # Scenario 10: Unsealed TsFile & missing .resource recovery
    cargo test --quiet --manifest-path rust/Cargo.toml -p tsfile --test golden_recovery
    if ($LASTEXITCODE -ne 0) { throw "S10 golden_recovery failed" }
    cargo test --quiet --manifest-path rust/Cargo.toml -p iotdb-storage --test data_region_tests data_region_auto_flush_and_missing_resource_recovery
    if ($LASTEXITCODE -ne 0) { throw "S10 data_region recovery failed" }
    Record-Result 'S10: Unsealed TsFile & missing .resource recovery' $true 'truncation & resource rebuild passed'

    $passedCount = ($results | Where-Object { $_.Status -eq 'PASS' }).Count
    Write-Host ""
    Write-Host "========================================="
    Write-Host ("L3 COMPAT SUMMARY: {0}/{1} PASSED" -f $passedCount, $results.Count)
    Write-Host "========================================="
    if ($passedCount -ne 10) { exit 1 }
}
finally {
    powershell -ExecutionPolicy Bypass -File rust/scripts/java-server.ps1 stop | Out-Null
    Pop-Location
}
