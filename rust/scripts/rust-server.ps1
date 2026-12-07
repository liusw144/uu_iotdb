param(
    [Parameter(Mandatory = $true, Position = 0)]
    [ValidateSet('start', 'stop', 'status', 'clean')]
    [string]$Action,
    [int]$Port = 6667
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$workDir = Join-Path $repoRoot 'rust\.work\rust-server'
$pidFile = Join-Path $workDir 'datanode.pid'

function Test-TcpPort([int]$p) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $iar = $client.BeginConnect('127.0.0.1', $p, $null, $null)
        if ($iar.AsyncWaitHandle.WaitOne(200, $false) -and $client.Connected) {
            $client.EndConnect($iar)
            return $true
        }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

switch ($Action) {
    'status' {
        $running = Test-TcpPort $Port
        Write-Host ("RustDataNode Port{0}={1}" -f $Port, $running)
    }
    'stop' {
        if (Test-Path $pidFile) {
            $procId = [int](Get-Content $pidFile -Raw).Trim()
            Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
            Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
        }
        Get-Process -Name 'iotdb-datanode' -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
        Write-Host "==> Rust DataNode stopped."
    }
    'clean' {
        & $PSCommandPath stop -Port $Port
        $dataDir = Join-Path $workDir 'data'
        if (Test-Path $dataDir) {
            Remove-Item -Recurse -Force $dataDir
        }
        Write-Host "==> Rust DataNode data cleaned."
    }
    'start' {
        New-Item -ItemType Directory -Force -Path $workDir | Out-Null
        $dataDir = Join-Path $workDir 'data'
        cargo build --quiet --manifest-path (Join-Path $repoRoot 'rust\Cargo.toml') -p iotdb-datanode
        if ($LASTEXITCODE -ne 0) { exit 1 }
        $exe = Join-Path $repoRoot 'rust\target\debug\iotdb-datanode.exe'
        $outLog = Join-Path $workDir 'stdout.log'
        $errLog = Join-Path $workDir 'stderr.log'
        $proc = Start-Process -FilePath $exe -ArgumentList @('--host', '127.0.0.1', '--port', "$Port", '--data-dir', $dataDir) -RedirectStandardOutput $outLog -RedirectStandardError $errLog -PassThru -WindowStyle Hidden
        Set-Content -Path $pidFile -Value $proc.Id
        $deadline = (Get-Date).AddSeconds(15)
        while ((Get-Date) -lt $deadline) {
            if (Test-TcpPort $Port) {
                Write-Host "==> Rust DataNode started (PID=$($proc.Id)) on 127.0.0.1:$Port"
                exit 0
            }
            Start-Sleep -Milliseconds 100
        }
        Write-Error "Timed out waiting for Rust DataNode on port $Port"
        exit 1
    }
}
