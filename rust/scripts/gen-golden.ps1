param(
    [ValidateSet('all', 'encoding', 'compress', 'tsfile')]
    [string]$Only = 'all',
    [switch]$InitManifest
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$harnessScript = Join-Path $PSScriptRoot 'harness.ps1'
$goldenDir = Join-Path $repoRoot 'rust\compat\golden'
$manifestPath = Join-Path $goldenDir 'manifest.json'

$cmdArgs = @(
    'gen-golden',
    '--manifest', $manifestPath,
    '--out-dir', $goldenDir,
    '--only', $Only
)
if ($InitManifest) {
    $cmdArgs += '--init-manifest'
}

& pwsh -File $harnessScript @cmdArgs
if ($LASTEXITCODE -ne 0) {
    exit $LASTEXITCODE
}

if ($Only -eq 'all') {
    $ioDir = Join-Path $goldenDir 'io'
    & pwsh -File $harnessScript serialize `
        --kind IOUtils `
        --out (Join-Path $ioDir 'ioutils.bin') `
        --meta (Join-Path $ioDir 'ioutils.json')
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    & pwsh -File $harnessScript serialize `
        --kind DeviceID `
        --out (Join-Path $ioDir 'device_id.bin') `
        --meta (Join-Path $ioDir 'device_id.json')
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    $statsDir = Join-Path $goldenDir 'statistics'
    & pwsh -File $harnessScript serialize `
        --kind Statistics `
        --out (Join-Path $statsDir 'statistics.bin') `
        --meta (Join-Path $statsDir 'statistics.json')
    $headerDir = Join-Path $goldenDir 'header'
    & pwsh -File $harnessScript serialize `
        --kind Header `
        --out (Join-Path $headerDir 'header.bin') `
        --meta (Join-Path $headerDir 'header.json')
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    $bloomDir = Join-Path $goldenDir 'bloom'
    & pwsh -File $harnessScript serialize `
        --kind BloomFilter `
        --out (Join-Path $bloomDir 'bloom.bin') `
        --meta (Join-Path $bloomDir 'bloom.json')
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }

    $metaDir = Join-Path $goldenDir 'metadata'
    & pwsh -File $harnessScript serialize `
        --kind Metadata `
        --out (Join-Path $metaDir 'metadata.bin') `
        --meta (Join-Path $metaDir 'metadata.json')
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
}
