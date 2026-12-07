<#
.SYNOPSIS
    Builds and packages Apache IoTDB 2.0.12 Rust distribution (Windows / Linux layout).
.DESCRIPTION
    Assembles sbin/, conf/, ext/{udf,trigger,pipe}/, SHA256SUMS.txt, and a self-contained zip
    requiring zero JRE unless optional Java plugins are enabled.
#>
param(
    [string]$OutDir = "",
    [string]$Target = "x86_64-pc-windows-msvc",
    [switch]$SkipBuild
)

$ErrorActionPreference = "Stop"
$rustRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$repoRoot = (Resolve-Path (Join-Path $rustRoot "..")).Path
if (-not $OutDir) {
    $OutDir = Join-Path $rustRoot ".work\release"
}

if (-not $SkipBuild) {
    Write-Host "==> Building release binaries (iotdb-datanode, iotdb-confignode, iotdb-tools)..."
    cargo build --manifest-path (Join-Path $rustRoot "Cargo.toml") --release -p iotdb-datanode -p iotdb-confignode -p iotdb-tools
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

$distName = "apache-iotdb-2.0.12-rust-$Target"
$stageDir = Join-Path $OutDir $distName
if (Test-Path $stageDir) { Remove-Item -Recurse -Force $stageDir }

New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "sbin") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "conf") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "ext\udf") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "ext\trigger") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "ext\pipe") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "data") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $stageDir "logs") | Out-Null

$releaseDir = Join-Path $rustRoot "target\release"
$ext = if ($Target -like "*windows*") { ".exe" } else { "" }
foreach ($bin in @("iotdb-datanode", "iotdb-confignode", "iotdb-tools")) {
    $src = Join-Path $releaseDir "$bin$ext"
    if (Test-Path $src) {
        Copy-Item $src (Join-Path $stageDir "sbin\$bin$ext") -Force
    }
}

$sysProps = Join-Path $repoRoot "iotdb-core\node-commons\src\assembly\resources\conf\iotdb-system.properties"
if (Test-Path $sysProps) {
    Copy-Item $sysProps (Join-Path $stageDir "conf\iotdb-system.properties") -Force
}

# Generate SHA256SUMS.txt
$sums = @()
Get-ChildItem (Join-Path $stageDir "sbin") -File | ForEach-Object {
    $h = (Get-FileHash $_.FullName -Algorithm SHA256).Hash.ToLower()
    $sums += "$h  sbin/$($_.Name)"
}
$sums | Set-Content (Join-Path $stageDir "SHA256SUMS.txt") -Encoding ascii

$zipPath = Join-Path $OutDir "$distName.zip"
if (Test-Path $zipPath) { Remove-Item -Force $zipPath }
Compress-Archive -Path $stageDir -DestinationPath $zipPath -Force
Write-Host "==> Packaged release archive: $zipPath"
