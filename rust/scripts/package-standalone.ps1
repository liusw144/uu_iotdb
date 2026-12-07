param(
    [ValidateSet('debug', 'release')]
    [string]$Profile = 'debug',
    [string]$OutDir = ''
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
if ([string]::IsNullOrWhiteSpace($OutDir)) {
    $OutDir = Join-Path $repoRoot 'rust\.work\dist\apache-iotdb-rust-2.0.12-standalone'
}

Write-Host "==> Building iotdb-datanode ($Profile) ..."
if ($Profile -eq 'release') {
    cargo build --release --manifest-path (Join-Path $repoRoot 'rust\Cargo.toml') -p iotdb-datanode
} else {
    cargo build --manifest-path (Join-Path $repoRoot 'rust\Cargo.toml') -p iotdb-datanode
}
if ($LASTEXITCODE -ne 0) { exit 1 }

$exeSrc = Join-Path $repoRoot "rust\target\$Profile\iotdb-datanode.exe"
$confSrc = Join-Path $repoRoot 'iotdb-core\node-commons\src\assembly\resources\conf\iotdb-system.properties'

if (Test-Path $OutDir) { Remove-Item -Recurse -Force $OutDir }
New-Item -ItemType Directory -Force -Path (Join-Path $OutDir 'bin'), (Join-Path $OutDir 'conf'), (Join-Path $OutDir 'sbin'), (Join-Path $OutDir 'data'), (Join-Path $OutDir 'logs') | Out-Null

Copy-Item $exeSrc (Join-Path $OutDir 'bin\iotdb-datanode.exe')
if (Test-Path $confSrc) {
    Copy-Item $confSrc (Join-Path $OutDir 'conf\iotdb-system.properties')
}

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$startScript = @'
param([int]$Port = 6667, [int]$MetricsPort = 9091)
$homeDir = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
$exe = Join-Path $homeDir 'bin\iotdb-datanode.exe'
$conf = Join-Path $homeDir 'conf\iotdb-system.properties'
$data = Join-Path $homeDir 'data'
& $exe --config $conf --port $Port --data-dir $data --metrics-port $MetricsPort
'@
[System.IO.File]::WriteAllText((Join-Path $OutDir 'sbin\start-standalone.ps1'), $startScript, $utf8NoBom)

Write-Host "==> Packaged standalone Rust IoTDB distribution at: $OutDir"
