<#
.SYNOPSIS
  Windows 10/11 quasi-production benchmark & abrupt crash-recovery harness for UU-IoTDB.

.DESCRIPTION
  Measures:
    1. Cold start latency (ms), idle WorkingSet RSS (MiB), and OS handle count
    2. Concurrent Tree-model write throughput (rows/s, points/s, P50/P95/P99)
    3. Post-FLUSH concurrent query QPS & latency + Table-model batch/GROUP BY
    4. Interactive CLI (`iotdb-tools.exe shell -e`) & Prometheus `/metrics`
    5. Abrupt force-kill (`Stop-Process -Force`) WAL 0-loss recovery
    6. Automatic cleanup of all temporary benchmark files on exit

.EXAMPLE
  powershell -NoProfile -ExecutionPolicy Bypass -File rust\scripts\bench_windows.ps1 -Threads 16 -RowsPerThread 3125 -Measurements 20
#>
param(
    [string]$BinDir = "",
    [int]$Threads = 16,
    [int]$RowsPerThread = 3125,
    [int]$Measurements = 20,
    [int]$QueriesPerThread = 50,
    [int]$CrashRows = 200,
    [int]$RpcPort = 16667,
    [int]$RestPort = 18088,
    [int]$MetricsPort = 19091
)

$ErrorActionPreference = 'Stop'
$scriptDir = $PSScriptRoot
$repoRoot = (Resolve-Path (Join-Path $scriptDir '..\..')).Path

if (-not $BinDir) {
    $relDir = Join-Path $repoRoot 'rust\target\release'
    $sbinDir = Join-Path $repoRoot 'sbin'
    if (Test-Path (Join-Path $relDir 'iotdb-datanode.exe')) {
        $BinDir = $relDir
    } elseif (Test-Path (Join-Path $sbinDir 'iotdb-datanode.exe')) {
        $BinDir = $sbinDir
    } else {
        Write-Host "==> Building release binaries (iotdb-datanode + iotdb-tools)..."
        cargo build --manifest-path (Join-Path $repoRoot 'rust\Cargo.toml') --release -p iotdb-datanode -p iotdb-tools
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
        $BinDir = $relDir
    }
}

$dnExe = (Resolve-Path (Join-Path $BinDir 'iotdb-datanode.exe')).Path
$toolsExe = Join-Path $BinDir 'iotdb-tools.exe'
$benchPy = (Resolve-Path (Join-Path $scriptDir 'bench_load.py')).Path

$dnSizeMB = [Math]::Round((Get-Item $dnExe).Length / 1MB, 2)
$cpu = Get-CimInstance Win32_Processor | Select-Object -First 1
$os = Get-CimInstance Win32_OperatingSystem

$dataDir = Join-Path $env:TEMP ("uu_iotdb_win_bench_" + [Guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Path $dataDir -Force | Out-Null
$proc = $null

function Start-DataNode([string]$dir) {
    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $p = Start-Process -FilePath $dnExe `
        -ArgumentList "--host 127.0.0.1 --port $RpcPort --rest-port $RestPort --metrics-port $MetricsPort --data-dir `"$dir`"" `
        -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput (Join-Path $dir 'stdout.log') `
        -RedirectStandardError (Join-Path $dir 'stderr.log')
    for ($i = 0; $i -lt 120; $i++) {
        try {
            $r = Invoke-WebRequest -Uri "http://127.0.0.1:$MetricsPort/healthz" -UseBasicParsing -TimeoutSec 2
            if ($r.StatusCode -eq 200) {
                $sw.Stop()
                return @{ Proc = $p; Ms = $sw.ElapsedMilliseconds }
            }
        } catch {}
        Start-Sleep -Milliseconds 50
    }
    throw "iotdb-datanode.exe failed to become healthy within timeout"
}

try {
    Write-Output "============================================================"
    Write-Output " UU-IoTDB Windows Quasi-Production Verification Suite"
    Write-Output " OS     : $($os.Caption) ($($os.Version))"
    Write-Output " CPU    : $($cpu.Name) ($($cpu.NumberOfCores)C/$($cpu.NumberOfLogicalProcessors)T)"
    Write-Output " RAM    : $([Math]::Round($os.TotalVisibleMemorySize / 1MB, 1)) GiB total"
    Write-Output " Binary : $dnExe ($dnSizeMB MiB)"
    Write-Output "============================================================"

    $s1 = Start-DataNode $dataDir
    $proc = $s1.Proc
    $idleRss = [Math]::Round($proc.WorkingSet64 / 1MB, 2)
    $idleHandles = $proc.HandleCount
    Write-Output "[1/5] Cold Start: $($s1.Ms) ms | Idle RSS: $idleRss MiB | Handles: $idleHandles"

    $totalPts = $Threads * $RowsPerThread * $Measurements
    Write-Output "[2/5] Running concurrent write + FLUSH + query benchmark (${Threads}T x $RowsPerThread rows x $Measurements fields = $totalPts points)..."
    python $benchPy --host 127.0.0.1 --rest-port $RestPort --phase bench `
        --threads $Threads --rows-per-thread $RowsPerThread `
        --measurements $Measurements --queries-per-thread $QueriesPerThread
    if ($LASTEXITCODE -ne 0) { throw "Benchmark phase failed" }

    $proc.Refresh()
    $peakRss = [Math]::Round($proc.WorkingSet64 / 1MB, 2)
    $peakHandles = $proc.HandleCount
    $diskMB = [Math]::Round(((Get-ChildItem $dataDir -Recurse -File | Measure-Object -Property Length -Sum).Sum) / 1MB, 2)
    Write-Output "[3/5] Post-load RSS: $peakRss MiB | Handles: $peakHandles | Disk: $diskMB MiB"

    if (Test-Path $toolsExe) {
        Write-Output "[4/5] Verifying interactive CLI (iotdb-tools.exe shell -e)..."
        & $toolsExe shell -H 127.0.0.1 -p $RestPort -e "SELECT s0, s1 FROM root.bench.d0 LIMIT 3"
    }

    Write-Output "[5/5] Abrupt force-kill (Stop-Process -Force) & WAL recovery test ($CrashRows unflushed rows)..."
    python $benchPy --host 127.0.0.1 --rest-port $RestPort --phase pre-crash --crash-rows $CrashRows
    if ($LASTEXITCODE -ne 0) { throw "Pre-crash phase failed" }

    Stop-Process -Id $proc.Id -Force
    $proc.WaitForExit()
    $proc = $null

    $s2 = Start-DataNode $dataDir
    $proc = $s2.Proc
    python $benchPy --host 127.0.0.1 --rest-port $RestPort --phase post-crash --crash-rows $CrashRows
    if ($LASTEXITCODE -ne 0) { throw "Post-crash verification failed" }

    Write-Output "============================================================"
    Write-Output " Summary:"
    Write-Output "   Cold Start        : $($s1.Ms) ms"
    Write-Output "   Crash Recovery    : $($s2.Ms) ms ($CrashRows/$CrashRows unflushed WAL rows recovered)"
    Write-Output "   Idle -> Load RSS  : $idleRss MiB -> $peakRss MiB"
    Write-Output "   OS Handles        : $idleHandles -> $peakHandles"
    Write-Output "   Disk Footprint    : $diskMB MiB"
    Write-Output "============================================================"
} finally {
    if ($proc -and -not $proc.HasExited) {
        Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
        $proc.WaitForExit()
    }
    # Retry cleanup briefly so Windows finishes releasing file handles after force-kill.
    for ($try = 0; $try -lt 10; $try++) {
        if (-not (Test-Path $dataDir)) { break }
        Remove-Item -Path $dataDir -Recurse -Force -ErrorAction SilentlyContinue
        if (Test-Path $dataDir) { Start-Sleep -Milliseconds 150 }
    }
    Write-Output "Cleanup verified: TempDirStillExists=$(Test-Path $dataDir)"
}
