param(
    [Parameter(Mandatory = $true)]
    [string[]]$Class,

    [ValidateSet('java', 'rust')]
    [string]$Target = 'java',

    [ValidateSet('sql', 'restart')]
    [string]$CleanMode = 'sql'
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$itPom = Join-Path $repoRoot 'integration-test\pom.xml'
$reportsDir = Join-Path $repoRoot 'integration-test\target\failsafe-reports'
$csvPath = Join-Path $repoRoot 'rust\porting\it-inventory.csv'
$harnessScript = Join-Path $PSScriptRoot 'harness.ps1'
$serverScript = if ($Target -eq 'java') {
    Join-Path $PSScriptRoot 'java-server.ps1'
} else {
    Join-Path $PSScriptRoot 'rust-server.ps1'
}

if (-not (Test-Path $serverScript)) {
    Write-Error "Server control script not found: $serverScript"
    exit 1
}

# Flatten comma-separated class arguments if passed as a single string
$targetClasses = @()
foreach ($c in $Class) {
    foreach ($part in ($c -split ',')) {
        $trimmed = $part.Trim()
        if ($trimmed) { $targetClasses += $trimmed }
    }
}

$inventory = Import-Csv -Path $csvPath
$itTestClassesDir = Join-Path $repoRoot 'integration-test\target\test-classes'
if (-not (Test-Path $itTestClassesDir)) {
    Write-Host "==> Compiling integration-test classes..."
    mvn -B -f $itPom test-compile `
        '-Dspotless.skip=true' `
        '-Dcheckstyle.skip=true' `
        '-Drat.skip=true' `
        '-Denforcer.skip=true' `
        '-Dformatter.skip=true' `
        '-Dxml-format.skip=true'
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

Write-Host "==> Starting clean $Target server..."
& pwsh -File $serverScript clean
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
& pwsh -File $serverScript start
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }

$summary = @()
try {
    $idx = 0
    foreach ($clsQuery in $targetClasses) {
        $idx++
        $matched = $inventory | Where-Object {
            $_.class -eq $clsQuery -or ($_.class -split '\.')[-1] -eq $clsQuery
        } | Select-Object -First 1

        if (-not $matched) {
            Write-Warning "Class '$clsQuery' not found in it-inventory.csv, skipping."
            continue
        }
        $fqcn = $matched.class
        $shortName = ($fqcn -split '\.')[-1]

        if ($idx -gt 1) {
            if ($CleanMode -eq 'restart') {
                & pwsh -File $serverScript clean | Out-Null
                & pwsh -File $serverScript start | Out-Null
            } else {
                & pwsh -File $harnessScript reset --host 127.0.0.1 --port 6667 | Out-Null
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "==> Reset failed, restarting $Target server..."
                    & pwsh -File $serverScript clean | Out-Null
                    & pwsh -File $serverScript start | Out-Null
                }
            }
        }

        $reportXml = Join-Path $reportsDir "TEST-$fqcn.xml"
        if (Test-Path $reportXml) { Remove-Item -Force $reportXml }

        Write-Host ("==> [{0}/{1}] Running {2} against {3}..." -f $idx, $targetClasses.Count, $shortName, $Target)
        $baseMvnArgs = @(
            '-B',
            '-q',
            '-f', $itPom,
            'failsafe:integration-test@integration-test',
            '-DintegrationTest.testEnv=Remote',
            '-DintegrationTest.includedGroups=',
            '-DintegrationTest.excludedGroups=org.apache.iotdb.itbase.category.ManualIT',
            '-DRemoteIp=127.0.0.1',
            '-DRemotePort=6667',
            "-Dit.test=$fqcn",
            '-DfailIfNoTests=false'
        )
        $offlineArgs = @('-o') + $baseMvnArgs
        & mvn @offlineArgs | Out-Host
        if (-not (Test-Path $reportXml)) {
            # Fallback to online mode if Maven plugin cache missed in offline mode
            & mvn @baseMvnArgs | Out-Host
        }

        $status = 'FAIL'
        $detail = 'no-report'
        if (Test-Path $reportXml) {
            [xml]$doc = Get-Content -Path $reportXml -Encoding UTF8
            $ts = $doc.testsuite
            $tests = [int]$ts.tests
            $failures = [int]$ts.failures
            $errors = [int]$ts.errors
            $skipped = [int]$ts.skipped
            $detail = "tests=$tests,fail=$failures,err=$errors,skip=$skipped"
            if ($tests -gt 0 -and $failures -eq 0 -and $errors -eq 0) {
                $status = 'PASS'
            } elseif ($Target -eq 'java') {
                $status = 'N/A-REMOTE'
            } else {
                $status = 'FAIL'
            }
        } elseif ($Target -eq 'java') {
            $status = 'N/A-REMOTE'
        }

        if ($Target -eq 'java') {
            $matched.java_status = $status
        } else {
            $matched.rust_status = $status
        }

        Write-Host ("    Result: {0} ({1})" -f $status, $detail)
        $summary += [PSCustomObject]@{
            Class  = $shortName
            Target = $Target
            Status = $status
            Detail = $detail
        }
    }
} finally {
    # Persist updated inventory before stopping server
    $lines = New-Object System.Collections.Generic.List[string]
    $lines.Add('class,path,area,model,categories,java_status,rust_status')
    foreach ($row in $inventory) {
        $lines.Add("$($row.class),$($row.path),$($row.area),$($row.model),$($row.categories),$($row.java_status),$($row.rust_status)")
    }
    $lines | Set-Content -Path $csvPath -Encoding UTF8

    Write-Host "==> Stopping $Target server..."
    & pwsh -File $serverScript stop
}

Write-Host "=== IT Run Summary ==="
$summary | Format-Table -AutoSize
