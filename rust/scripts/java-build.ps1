$ErrorActionPreference = 'Stop'
$repoRoot = Resolve-Path (Join-Path $PSScriptRoot '..\..')

# Ensure JAVA_HOME points to JDK >= 17
if (-not $env:JAVA_HOME -or -not (Test-Path (Join-Path $env:JAVA_HOME 'bin\java.exe'))) {
    $machJava = [Environment]::GetEnvironmentVariable('JAVA_HOME', 'Machine')
    if ($machJava -and (Test-Path (Join-Path $machJava 'bin\java.exe'))) {
        $env:JAVA_HOME = $machJava
    }
}
if ($env:JAVA_HOME) {
    $env:PATH = "$(Join-Path $env:JAVA_HOME 'bin');$env:PATH"
}

$verOut = & java -version 2>&1 | Out-String
if ($verOut -match 'version "(\d+)') {
    $major = [int]$Matches[1]
    if ($major -lt 17) {
        Write-Error "JDK >= 17 required, found: $verOut"
        exit 1
    }
    Write-Host "==> Using JDK $major ($env:JAVA_HOME)"
} else {
    Write-Error "Failed to parse java -version: $verOut"
    exit 1
}

Push-Location $repoRoot
try {
    Write-Host "==> Building IoTDB 2.0.12 distribution and installing jars to local .m2..."
    $mvnArgs = @(
        'install',
        '-B',
        '-DskipTests',
        '-Diotdb.test.skip=true',
        '-Dspotless.skip=true',
        '-Dcheckstyle.skip=true',
        '-Drat.skip=true',
        '-Denforcer.skip=true',
        '-Dmaven.javadoc.skip=true',
        '-Dformatter.skip=true',
        '-Dxml-format.skip=true',
        '-pl', 'distribution,iotdb-client/session',
        '-am'
    )
    & mvn @mvnArgs
    if ($LASTEXITCODE -ne 0) {
        exit $LASTEXITCODE
    }
    Write-Host "==> Java build succeeded."
} finally {
    Pop-Location
}
