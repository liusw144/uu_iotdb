$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$harnessJar = Join-Path $repoRoot 'rust\compat\java-harness\target\java-harness.jar'
$javaServer = Join-Path $PSScriptRoot 'java-server.ps1'
$workDir = Join-Path $repoRoot 'rust\.work\bench-t3-16'
New-Item -ItemType Directory -Force -Path $workDir | Out-Null

# Build release binary for fair comparison against JIT-compiled Java
Write-Host "==> Building iotdb-datanode (--release) ..."
cargo build --release --manifest-path (Join-Path $repoRoot 'rust\Cargo.toml') -p iotdb-datanode
if ($LASTEXITCODE -ne 0) { exit 1 }
$rustExe = Join-Path $repoRoot 'rust\target\release\iotdb-datanode.exe'

# Generate reproducible SQL workload: DDL + 1000 rows (100 batches x 10 rows) + FLUSH + 20 queries
$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$writeSqlPath = Join-Path $workDir 'bench_write.sql'
$querySqlPath = Join-Path $workDir 'bench_query.sql'

$wsb = New-Object System.Text.StringBuilder
[void]$wsb.AppendLine("CREATE DATABASE benchdb")
[void]$wsb.AppendLine("USE benchdb")
[void]$wsb.AppendLine("CREATE TABLE metrics (region TAG, dev TAG, temp DOUBLE FIELD, hum INT32 FIELD, load DOUBLE FIELD)")
for ($b = 0; $b -lt 100; $b++) {
    $vals = @()
    for ($d = 0; $d -lt 10; $d++) {
        $ts = ($b * 1000) + $d
        $reg = if ($d -lt 5) { 'us' } else { 'eu' }
        $temp = [Math]::Round(20.0 + ($b * 0.1) + $d, 2)
        $hum = 40 + (($b + $d) % 40)
        $load = [Math]::Round(0.5 + ($d * 0.05), 2)
        $vals += "($ts, '$reg', 'd$d', $temp, $hum, $load)"
    }
    [void]$wsb.AppendLine("INSERT INTO metrics(time, region, dev, temp, hum, load) VALUES " + ($vals -join ", "))
}
[void]$wsb.AppendLine("FLUSH")
[System.IO.File]::WriteAllText($writeSqlPath, $wsb.ToString(), $utf8NoBom)

$qsb = New-Object System.Text.StringBuilder
[void]$qsb.AppendLine("USE benchdb")
for ($i = 0; $i -lt 5; $i++) {
    [void]$qsb.AppendLine("SELECT count(temp), sum(temp), avg(temp), min(temp), max(temp) FROM metrics")
    [void]$qsb.AppendLine("SELECT region, count(temp), avg(temp) FROM metrics GROUP BY region ORDER BY region ASC")
    [void]$qsb.AppendLine("SELECT time, dev, temp FROM metrics WHERE region = 'us' AND time >= 50000 AND time <= 80000 ORDER BY time DESC LIMIT 20")
    [void]$qsb.AppendLine("SELECT dev, avg(load) FROM metrics WHERE dev IN ('d0', 'd5') GROUP BY dev ORDER BY dev ASC")
}
[System.IO.File]::WriteAllText($querySqlPath, $qsb.ToString(), $utf8NoBom)

function Test-TcpPort([int]$Port) {
    $c = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $c.BeginConnect('127.0.0.1', $Port, $null, $null)
        if ($iar.AsyncWaitHandle.WaitOne(100, $false) -and $c.Connected) {
            $c.EndConnect($iar); return $true
        }
        return $false
    } catch { return $false } finally { $c.Close() }
}

# 1. Benchmark Java 2.0.12 standalone
Write-Host "==> Benchmarking Java IoTDB 2.0.12 standalone ..."
$javaStartMs = 0; $javaWriteMs = 0; $javaQueryMs = 0; $javaMemMb = 0
try {
    & $javaServer clean
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    & $javaServer start
    $sw.Stop()
    $javaStartMs = $sw.ElapsedMilliseconds

    $sw.Restart()
    & java -jar $harnessJar sql --model table --host 127.0.0.1 --port 6667 --script $writeSqlPath --out (Join-Path $workDir 'java_w.json')
    $sw.Stop()
    $javaWriteMs = $sw.ElapsedMilliseconds

    $sw.Restart()
    & java -jar $harnessJar sql --model table --host 127.0.0.1 --port 6667 --script $querySqlPath --out (Join-Path $workDir 'java_q.json')
    $sw.Stop()
    $javaQueryMs = $sw.ElapsedMilliseconds

    $javaProcs = Get-CimInstance Win32_Process -Filter "name = 'java.exe'" | Where-Object { $_.CommandLine -and $_.CommandLine.ToLowerInvariant().Contains('java-server') }
    $totalBytes = ($javaProcs | Measure-Object -Property WorkingSetSize -Sum).Sum
    $javaMemMb = [Math]::Round($totalBytes / 1MB, 1)
} finally {
    & $javaServer stop
}

# 2. Benchmark Rust DataNode (--release)
Write-Host "==> Benchmarking Rust DataNode (--release) ..."
$rustDataDir = Join-Path $workDir 'rust-data'
if (Test-Path $rustDataDir) { Remove-Item -Recurse -Force $rustDataDir }
$rustStartMs = 0; $rustWriteMs = 0; $rustQueryMs = 0; $rustMemMb = 0
$rustProc = $null
try {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $rustProc = Start-Process -FilePath $rustExe -ArgumentList @('--host', '127.0.0.1', '--port', '6667', '--data-dir', $rustDataDir) -RedirectStandardOutput (Join-Path $workDir 'rust.out') -RedirectStandardError (Join-Path $workDir 'rust.err') -PassThru -WindowStyle Hidden
    while (-not (Test-TcpPort 6667)) { Start-Sleep -Milliseconds 10 }
    $sw.Stop()
    $rustStartMs = $sw.ElapsedMilliseconds

    $sw.Restart()
    & java -jar $harnessJar sql --model table --host 127.0.0.1 --port 6667 --script $writeSqlPath --out (Join-Path $workDir 'rust_w.json')
    $sw.Stop()
    $rustWriteMs = $sw.ElapsedMilliseconds

    $sw.Restart()
    & java -jar $harnessJar sql --model table --host 127.0.0.1 --port 6667 --script $querySqlPath --out (Join-Path $workDir 'rust_q.json')
    $sw.Stop()
    $rustQueryMs = $sw.ElapsedMilliseconds

    $pInfo = Get-Process -Id $rustProc.Id -ErrorAction SilentlyContinue
    if ($pInfo) { $rustMemMb = [Math]::Round($pInfo.WorkingSet64 / 1MB, 1) }
} finally {
    if ($rustProc -and -not $rustProc.HasExited) { Stop-Process -Id $rustProc.Id -Force -ErrorAction SilentlyContinue }
    Get-Process -Name 'iotdb-datanode' -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
}

$summary = [pscustomobject]@{
    JavaStartMs = $javaStartMs
    RustStartMs = $rustStartMs
    JavaWriteMs = $javaWriteMs
    RustWriteMs = $rustWriteMs
    JavaQueryMs = $javaQueryMs
    RustQueryMs = $rustQueryMs
    JavaMemMb   = $javaMemMb
    RustMemMb   = $rustMemMb
}
$summary | ConvertTo-Json | Write-Host
