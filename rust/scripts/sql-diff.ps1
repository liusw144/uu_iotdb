param(
    [Parameter(Mandatory = $true)]
    [string]$Corpus,
    [ValidateSet('table', 'tree')]
    [string]$Model = 'table',
    [switch]$Update,
    [string]$ReportPath = '',
    [int]$Port = 6667
)

$ErrorActionPreference = 'Stop'
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
$harnessJar = Join-Path $repoRoot 'rust\compat\java-harness\target\java-harness.jar'
$javaServer = Join-Path $PSScriptRoot 'java-server.ps1'
$rustServer = Join-Path $PSScriptRoot 'rust-server.ps1'
$expectedRoot = Join-Path $repoRoot "rust\compat\expected\$Model"
$actualRoot = Join-Path $repoRoot "rust\.work\sql-diff\$Model"

if ([string]::IsNullOrWhiteSpace($ReportPath)) {
    $ReportPath = Join-Path $repoRoot 'rust\porting\sql-diff-report.md'
}

if (-not (Test-Path $harnessJar)) {
    Write-Error "java-harness.jar not found at $harnessJar"
    exit 1
}

$corpusFull = (Resolve-Path $Corpus).Path
$sqlFiles = @()
if (Test-Path $corpusFull -PathType Container) {
    $sqlFiles = @(Get-ChildItem -Path $corpusFull -Filter '*.sql' | Sort-Object Name)
} else {
    $sqlFiles = @(Get-Item -Path $corpusFull)
}

if ($sqlFiles.Count -eq 0) {
    Write-Error "No .sql files found at $Corpus"
    exit 1
}

New-Item -ItemType Directory -Force -Path $expectedRoot | Out-Null
New-Item -ItemType Directory -Force -Path $actualRoot | Out-Null

function ConvertTo-CanonicalJson($obj) {
    if ($null -eq $obj) { return 'null' }
    return ($obj | ConvertTo-Json -Depth 10 -Compress)
}

$totalStmts = 0
$matchedStmts = 0
$diffCategories = @{}
$fileSummaries = @()
$sampleDiffs = @()

function Add-DiffCategory([string]$cat) {
    if (-not $diffCategories.ContainsKey($cat)) {
        $diffCategories[$cat] = 0
    }
    $diffCategories[$cat] = $diffCategories[$cat] + 1
}

foreach ($file in $sqlFiles) {
    $base = [System.IO.Path]::GetFileNameWithoutExtension($file.Name)
    $expFile = Join-Path $expectedRoot "$base.json"
    $actFile = Join-Path $actualRoot "$base.json"

    # 1. Generate or reuse Java expected output
    if ($Update -or -not (Test-Path $expFile)) {
        Write-Host "==> [Java] Running $($file.Name) ..."
        try {
            & $javaServer clean
            & $javaServer start
            if ($LASTEXITCODE -ne 0) { throw "java-server start failed" }
            & java -jar $harnessJar sql --model $Model --host 127.0.0.1 --port 6667 --script $file.FullName --out $expFile
            if ($LASTEXITCODE -ne 0) { throw "java-harness failed on Java server for $($file.Name)" }
        } finally {
            & $javaServer stop
        }
    }

    # 2. Run against Rust DataNode
    Write-Host "==> [Rust] Running $($file.Name) ..."
    try {
        & $rustServer clean -Port $Port
        & $rustServer start -Port $Port
        if ($LASTEXITCODE -ne 0) { throw "rust-server start failed" }
        & java -jar $harnessJar sql --model $Model --host 127.0.0.1 --port $Port --script $file.FullName --out $actFile
        if ($LASTEXITCODE -ne 0) { throw "java-harness failed on Rust server for $($file.Name)" }
    } finally {
        & $rustServer stop -Port $Port
    }

    # 3. Compare statement by statement
    $expParsed = Get-Content $expFile -Raw | ConvertFrom-Json
    $actParsed = Get-Content $actFile -Raw | ConvertFrom-Json
    $expList = if ($expParsed -is [System.Array]) { $expParsed } else { @($expParsed) }
    $actList = if ($actParsed -is [System.Array]) { $actParsed } else { @($actParsed) }

    $count = [Math]::Max($expList.Count, $actList.Count)
    $fileTotal = 0
    $filePass = 0

    for ($i = 0; $i -lt $count; $i++) {
        $fileTotal++
        $totalStmts++
        if ($i -ge $expList.Count -or $i -ge $actList.Count) {
            Add-DiffCategory 'COUNT_MISMATCH'
            continue
        }
        $e = $expList[$i]
        $a = $actList[$i]
        $sqlText = $e.sql

        if ($e.ok -and -not $a.ok) {
            Add-DiffCategory 'JAVA_OK_RUST_ERR'
            if ($sampleDiffs.Count -lt 50) {
                $sampleDiffs += [pscustomobject]@{ File = $file.Name; Index = $i + 1; Kind = 'JAVA_OK_RUST_ERR'; Sql = $sqlText; Detail = "Rust err: $($a.code) $($a.message)" }
            }
            continue
        }
        if (-not $e.ok -and $a.ok) {
            Add-DiffCategory 'JAVA_ERR_RUST_OK'
            if ($sampleDiffs.Count -lt 50) {
                $sampleDiffs += [pscustomobject]@{ File = $file.Name; Index = $i + 1; Kind = 'JAVA_ERR_RUST_OK'; Sql = $sqlText; Detail = "Java err: $($e.code) $($e.message)" }
            }
            continue
        }
        if (-not $e.ok -and -not $a.ok) {
            if ($e.code -ne $a.code) {
                Add-DiffCategory 'ERROR_CODE_MISMATCH'
                if ($sampleDiffs.Count -lt 50) {
                    $sampleDiffs += [pscustomobject]@{ File = $file.Name; Index = $i + 1; Kind = 'ERROR_CODE_MISMATCH'; Sql = $sqlText; Detail = "Java=$($e.code) ($($e.message)) vs Rust=$($a.code) ($($a.message))" }
                }
                continue
            }
            $filePass++
            $matchedStmts++
            continue
        }

        $expCols = ConvertTo-CanonicalJson $e.columns
        $actCols = ConvertTo-CanonicalJson $a.columns
        if ($expCols -ne $actCols) {
            Add-DiffCategory 'COLUMNS_MISMATCH'
            if ($sampleDiffs.Count -lt 50) {
                $sampleDiffs += [pscustomobject]@{ File = $file.Name; Index = $i + 1; Kind = 'COLUMNS_MISMATCH'; Sql = $sqlText; Detail = "Java=$expCols vs Rust=$actCols" }
            }
            continue
        }

        $expTypes = ConvertTo-CanonicalJson $e.types
        $actTypes = ConvertTo-CanonicalJson $a.types
        if ($expTypes -ne $actTypes) {
            Add-DiffCategory 'TYPES_MISMATCH'
            if ($sampleDiffs.Count -lt 50) {
                $sampleDiffs += [pscustomobject]@{ File = $file.Name; Index = $i + 1; Kind = 'TYPES_MISMATCH'; Sql = $sqlText; Detail = "Java=$expTypes vs Rust=$actTypes" }
            }
            continue
        }

        $expRows = ConvertTo-CanonicalJson $e.rows
        $actRows = ConvertTo-CanonicalJson $a.rows
        if ($expRows -ne $actRows) {
            Add-DiffCategory 'ROWS_MISMATCH'
            if ($sampleDiffs.Count -lt 50) {
                $sampleDiffs += [pscustomobject]@{ File = $file.Name; Index = $i + 1; Kind = 'ROWS_MISMATCH'; Sql = $sqlText; Detail = "Java=$expRows vs Rust=$actRows" }
            }
            continue
        }

        $filePass++
        $matchedStmts++
    }

    $pct = if ($fileTotal -eq 0) { 100.0 } else { [Math]::Round(($filePass * 100.0) / $fileTotal, 2) }
    $fileSummaries += [pscustomobject]@{ File = $file.Name; Pass = $filePass; Total = $fileTotal; Rate = $pct }
}

$overallPct = if ($totalStmts -eq 0) { 100.0 } else { [Math]::Round(($matchedStmts * 100.0) / $totalStmts, 2) }

$sb = New-Object System.Text.StringBuilder
[void]$sb.AppendLine("# SQL 差分测试报告 ($Model)")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("- **日期**: $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')")
[void]$sb.AppendLine("- **语料**: ``$Corpus``")
[void]$sb.AppendLine("- **总计通过**: **$matchedStmts / $totalStmts ($overallPct%)**")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("## 文件通过率")
[void]$sb.AppendLine("")
[void]$sb.AppendLine("| 文件 | 通过 | 总数 | 通过率 |")
[void]$sb.AppendLine("|------|------|------|--------|")
foreach ($fs in $fileSummaries) {
    [void]$sb.AppendLine("| $($fs.File) | $($fs.Pass) | $($fs.Total) | $($fs.Rate)% |")
}

if ($diffCategories.Count -gt 0) {
    [void]$sb.AppendLine("")
    [void]$sb.AppendLine("## 差异聚类")
    [void]$sb.AppendLine("")
    [void]$sb.AppendLine("| 差异类别 | 数量 |")
    [void]$sb.AppendLine("|----------|------|")
    foreach ($k in ($diffCategories.Keys | Sort-Object)) {
        [void]$sb.AppendLine("| $k | $($diffCategories[$k]) |")
    }
}

if ($sampleDiffs.Count -gt 0) {
    [void]$sb.AppendLine("")
    [void]$sb.AppendLine("## 差异样例")
    [void]$sb.AppendLine("")
    foreach ($d in $sampleDiffs) {
        [void]$sb.AppendLine("- **$($d.File)#$($d.Index)** [$($d.Kind)] ``$($d.Sql)`` -> $($d.Detail)")
    }
}

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
[System.IO.File]::WriteAllText($ReportPath, $sb.ToString(), $utf8NoBom)

Write-Host "==> SQL Diff Summary ($Model): $matchedStmts / $totalStmts ($overallPct%) -> $ReportPath"
if ($matchedStmts -ne $totalStmts) {
    exit 1
}
exit 0
