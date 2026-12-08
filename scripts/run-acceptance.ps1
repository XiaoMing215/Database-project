param(
    [Parameter(Mandatory=$true)][string]$Bench,
    [Parameter(Mandatory=$true)][string]$Crash,
    [Parameter(Mandatory=$true)][string]$Recovery,
    [Parameter(Mandatory=$true)][string]$Fault,
    [Parameter(Mandatory=$true)][string]$Output,
    [switch]$Smoke,
    [switch]$Full
)
$ErrorActionPreference = 'Stop'
if ($Smoke -eq $Full) { throw 'Select exactly one of -Smoke or -Full.' }
if (Test-Path $Output) { throw 'Output must be a new directory.' }
foreach ($binary in @($Bench,$Crash,$Recovery,$Fault)) { if (-not (Test-Path $binary)) { throw "Binary missing: $binary" } }
New-Item -ItemType Directory -Path $Output | Out-Null
$Output = (Resolve-Path $Output).Path
if ($Smoke) { $batches=25; $importBatch=1000; $series=1000; $window=100; $seconds=5; $flushEvery=10; $expireInterval=2 }
else { $batches=5000; $importBatch=5000; $series=10000; $window=1000; $seconds=3600; $flushEvery=200; $expireInterval=600 }
$root = Join-Path $Output 'import'
& $Bench --root $root --mode write --writers 4 --series $series --batch $importBatch --batches $batches --warmup 2 --repeats 1 --flush-every-batches $flushEvery --window-ms $window | Out-File (Join-Path $Output 'import.jsonl') -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Import failed.' }
$database = Join-Path $root 'rep-0'
& $Bench --root $database --existing --mode mixed --writers 4 --readers 16 --series $series --batch 100 --batches 1 --queries 1 --query-series 10 --warmup 2 --repeats 1 --window-ms $window --duration-seconds $seconds --expire-interval-seconds $expireInterval | Out-File (Join-Path $Output 'mixed.jsonl') -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Mixed load failed.' }
& $Crash $database $window | Out-File (Join-Path $Output 'crash.jsonl') -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Crash recovery failed.' }
$imported = Get-Content (Join-Path $Output 'import.jsonl') | ConvertFrom-Json
$mixed = Get-Content (Join-Path $Output 'mixed.jsonl') | ConvertFrom-Json
$crashed = Get-Content (Join-Path $Output 'crash.jsonl') | ConvertFrom-Json
$expected = [long]$mixed.visible_points
& $Recovery $database $window $expected | Out-File (Join-Path $Output 'recovery.jsonl') -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Final scan failed.' }
& $Fault --root (Join-Path $Output 'fault-cases') | Out-File (Join-Path $Output 'faults.jsonl') -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Fault matrix failed.' }
$faults = @(Get-Content (Join-Path $Output 'faults.jsonl') | ForEach-Object { $_ | ConvertFrom-Json })
if ($faults.Count -lt 50 -or @($faults | Where-Object { -not $_.passed }).Count -ne 0) { throw 'Fault matrix incomplete.' }
if ($mixed.expiration_count -lt 1) { throw 'No expiration occurred during mixed load.' }
if ($Full -and ($imported.points -lt 100000000 -or $imported.seconds -gt 3600 -or $mixed.seconds -lt 3600 -or $mixed.maintenance_flushes -lt 1 -or $mixed.maintenance_compactions -lt 1 -or $imported.peak_rss_kib -gt 524288 -or $mixed.peak_rss_kib -gt 524288 -or $crashed.recovery_open_ms -gt 60000)) { throw 'Numeric acceptance goal failed.' }
Write-Host "Acceptance completed; raw results: $Output"
