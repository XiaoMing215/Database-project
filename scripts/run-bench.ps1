param(
    [Parameter(Mandatory=$true)][string]$Binary,
    [Parameter(Mandatory=$true)][string]$Output,
    [switch]$Smoke,
    [switch]$Matrix,
    [switch]$Soak
)
$ErrorActionPreference = 'Stop'
if ((@($Smoke,$Matrix,$Soak) | Where-Object { $_ }).Count -ne 1) { throw 'Select exactly one of -Smoke, -Matrix, or -Soak.' }
if ((Test-Path $Output) -or -not (Test-Path $Binary)) { throw 'Binary must exist and output must be a new directory.' }
$Binary = (Resolve-Path $Binary).Path
New-Item -ItemType Directory -Path $Output | Out-Null
$Output = (Resolve-Path $Output).Path
$Result = Join-Path $Output 'results.jsonl'
$script:Index = 0
function Invoke-Case([string]$Label, [string[]]$CaseArguments) {
    $script:Index++
    Write-Host "case $script:Index`: $Label"
    $root = Join-Path $Output "db-$script:Index"
    & $Binary --root $root --seed 42 --repeats 3 --warmup 2 @CaseArguments | Out-File -FilePath $Result -Encoding utf8 -Append
    if ($LASTEXITCODE -ne 0) { throw "Benchmark failed: $Label" }
}
if ($Soak) {
    Invoke-Case 'mixed-10min' @('--mode','mixed','--writers','4','--readers','16','--series','10000','--batch','100','--batches','1','--queries','1','--query-series','10','--window-ms','100','--duration-seconds','600')
} elseif ($Smoke) {
    Invoke-Case 'mixed-smoke' @('--mode','mixed','--writers','4','--readers','16','--series','100','--batch','100','--batches','2','--queries','2')
} else {
    foreach ($writers in @(1,2,4)) { foreach ($batch in @(1,100,1000,5000)) {
        Invoke-Case "write-$writers-$batch" @('--mode','write','--writers',"$writers",'--series','10000','--batch',"$batch",'--batches','3')
    }}
    foreach ($distribution in @('hot1pct','hot10pct','hot1')) { foreach ($writers in @(1,4)) {
        Invoke-Case "hot-$distribution-$writers" @('--mode','write','--distribution',$distribution,'--writers',"$writers",'--series','10000','--batch','1000','--batches','3')
    }}
    Invoke-Case 'invalid' @('--mode','invalid','--writers','1','--series','10000','--batch','1000','--batches','1')
    Invoke-Case 'flush' @('--mode','flush','--writers','4','--series','10000','--batch','1000','--batches','5')
    foreach ($readers in @(1,16)) { foreach ($series in @(1,10,100,1000)) { foreach ($end in @('3','7','9223372036854775807')) {
        Invoke-Case "query-$readers-$series-$end" @('--mode','query','--writers','1','--readers',"$readers",'--series','1000','--batch','1000','--batches','10','--queries','5','--query-series',"$series",'--query-end',$end)
    }}}
    Invoke-Case 'mixed' @('--mode','mixed','--writers','4','--readers','16','--series','10000','--batch','1000','--batches','5','--queries','20','--query-series','10')
    Invoke-Case 'recovery-small' @('--mode','recovery','--writers','4','--series','10000','--batch','1000','--batches','5')
}
$rows = Get-Content $Result | ForEach-Object { $_ | ConvertFrom-Json }
foreach ($group in ($rows | Group-Object { "$($_.mode)|$($_.distribution)|$($_.writers)|$($_.readers)|$($_.batch)|$($_.query_series)|$($_.query_end)|$($_.duration_seconds)" })) {
    $writeRates = @($group.Group | ForEach-Object { [double]$_.points_per_second } | Sort-Object)
    $queryRates = @($group.Group | ForEach-Object { [double]$_.queries_per_second } | Sort-Object)
    $middle = [int][Math]::Floor(($writeRates.Count - 1) / 2)
    Write-Host "$($group.Name): points/s median=$($writeRates[$middle]) range=$($writeRates[0])..$($writeRates[-1]); queries/s median=$($queryRates[$middle]) range=$($queryRates[0])..$($queryRates[-1])"
}
Write-Host "raw results: $Result ($($rows.Count) repetitions)"
