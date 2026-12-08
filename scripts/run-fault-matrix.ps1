param(
    [Parameter(Mandatory=$true)][string]$Binary,
    [Parameter(Mandatory=$true)][string]$Output
)
$ErrorActionPreference = 'Stop'
if ((Test-Path $Output) -or -not (Test-Path $Binary)) { throw 'Binary must exist and output must be a new directory.' }
$Binary = (Resolve-Path $Binary).Path
New-Item -ItemType Directory -Path $Output | Out-Null
$Output = (Resolve-Path $Output).Path
$Result = Join-Path $Output 'results.jsonl'
& $Binary --root (Join-Path $Output 'cases') | Out-File -FilePath $Result -Encoding utf8
if ($LASTEXITCODE -ne 0) { throw 'Fault matrix failed.' }
$rows = @(Get-Content $Result | ForEach-Object { $_ | ConvertFrom-Json })
if ($rows.Count -lt 50 -or @($rows | Where-Object { -not $_.passed }).Count -ne 0) { throw 'Fault matrix has fewer than 50 passing cases.' }
Write-Host "$($rows.Count) independent fault cases passed; raw: $Result"
