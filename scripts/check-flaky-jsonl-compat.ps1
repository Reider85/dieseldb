# check-flaky-jsonl-compat.ps1 - verify the flaky-jsonl profile runs ONLY
# the quarantined JSONL 1M-row benchmark (JsonlStorageAdvancedTest).
# Mirror of scripts/check-flaky-jsonl-compat.sh for Windows / make test-flaky.
#
# Fails when:
#   1. a path in the flaky-jsonl <exclude> list no longer exists (stale), or
#   2. a @Tag("flaky") class other than JsonlStorageAdvancedTest is missing
#      from the exclude list (it would silently run in the JSONL step again).

$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$testDir = Join-Path $repoRoot "src\test\java"
$pomPath = Join-Path $repoRoot "pom.xml"
$benchmarkClass = "diesel/JsonlStorageAdvancedTest.java"

# Extract the <exclude> paths from the flaky-jsonl profile in pom.xml.
$pomXml = Get-Content $pomPath -Raw
$inProfile = $false
$excludedPaths = @()
foreach ($line in ($pomXml -split "`r?`n")) {
    if ($line -match '<id>flaky-jsonl</id>') {
        $inProfile = $true
        continue
    }
    if ($inProfile -and $line -match '</profile>') {
        $inProfile = $false
        continue
    }
    if ($inProfile -and $line -match '<exclude>') {
        if ($line -match '<exclude>([^<]+)</exclude>') {
            $excludedPaths += $matches[1]
        }
    }
}
$excludedPaths = @($excludedPaths | Sort-Object -Unique)

# Enumerate every @Tag("flaky") class (relative path with forward slashes).
$flakyClasses = @()
Get-ChildItem -Path $testDir -Recurse -Filter "*.java" | ForEach-Object {
    if (Select-String -Path $_.FullName -Pattern '@Tag\(\s*"flaky"\s*\)' -Quiet) {
        $rel = $_.FullName.Substring($testDir.Length).TrimStart('\', '/') -replace '\\', '/'
        $flakyClasses += $rel
    }
}
$flakyClasses = @($flakyClasses | Sort-Object -Unique)

if ($flakyClasses.Count -eq 0) {
    Write-Host "WARN: no @Tag(""flaky"") classes found - did the test layout change?"
    exit 0
}

# Stale excludes.
$staleExcludes = @()
foreach ($excl in $excludedPaths) {
    $exclFile = Join-Path $testDir ($excl -replace '/', '\')
    if (-not (Test-Path $exclFile)) {
        $staleExcludes += $excl
    }
}
if ($staleExcludes.Count -gt 0) {
    Write-Host "ERROR: flaky-jsonl profile excludes non-existent test file(s):" -ForegroundColor Red
    foreach ($excl in $staleExcludes) {
        Write-Host "  $excl" -ForegroundColor Red
    }
    Write-Host "Update pom.xml <profile><id>flaky-jsonl</id> to remove the stale <exclude>." -ForegroundColor Red
    exit 1
}

# Every @Tag("flaky") class except the JSONL benchmark itself must be excluded.
$missingExcludes = @()
foreach ($cls in $flakyClasses) {
    if ($cls -eq $benchmarkClass) {
        continue
    }
    if ($excludedPaths -notcontains $cls) {
        $missingExcludes += $cls
    }
}
if ($missingExcludes.Count -gt 0) {
    Write-Host "ERROR: @Tag(""flaky"") class(es) missing from flaky-jsonl <exclude> list:" -ForegroundColor Red
    foreach ($cls in $missingExcludes) {
        Write-Host "  $cls" -ForegroundColor Red
    }
    Write-Host "Only $benchmarkClass may run in the flaky-jsonl profile." -ForegroundColor Red
    Write-Host "Add the missing path(s) to the flaky-jsonl <excludes> block in pom.xml." -ForegroundColor Red
    exit 1
}

Write-Host "Verified: flaky-jsonl runs only $benchmarkClass ($($excludedPaths -join ', ') excluded)."
exit 0
