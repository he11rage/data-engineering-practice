[CmdletBinding()]
param(
    [string]$DagId = "all",

    [ValidateRange(1, 10080)]
    [int]$FreshnessMinutes = 1500,

    [ValidateRange(1, 1440)]
    [int]$MaxRuntimeMinutes = 60,

    [ValidateRange(1, 20)]
    [int]$RecentRunLimit = 5,

    [string]$OutputDirectory = "reports"
)

. (Join-Path $PSScriptRoot "common.ps1")

Assert-CourseDocker

$health = Get-CourseContainerHealth -Service "airflow-apiserver"
if ($health -ne "healthy") {
    throw "Airflow API server не готов: $health. Сначала запустите .\scripts\start.ps1 -NoBuild."
}

$envPath = Get-CourseEnvFile
$containerJson = "/tmp/airflow-monitor.json"
$containerHtml = "/tmp/airflow-monitor.html"
& $script:DockerExe compose `
    -f $script:ComposeFile `
    --env-file $envPath `
    exec airflow-scheduler `
    python /opt/airflow/dags/tools/airflow_monitor.py `
    --base-url http://airflow-apiserver:8080 `
    --dag-id $DagId `
    --freshness-minutes $FreshnessMinutes `
    --max-runtime-minutes $MaxRuntimeMinutes `
    --recent-run-limit $RecentRunLimit `
    --json-output $containerJson `
    --html-output $containerHtml

$monitorExitCode = $LASTEXITCODE
if ($monitorExitCode -in @(0, 2)) {
    $resolvedOutput = [IO.Path]::GetFullPath((Join-Path $script:CourseRoot $OutputDirectory))
    New-Item -ItemType Directory -Path $resolvedOutput -Force | Out-Null

    & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath `
        cp "airflow-scheduler:$containerJson" (Join-Path $resolvedOutput "airflow-monitor.json")
    if ($LASTEXITCODE -ne 0) { throw "Не удалось скопировать JSON-отчёт из контейнера." }

    & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath `
        cp "airflow-scheduler:$containerHtml" (Join-Path $resolvedOutput "airflow-monitor.html")
    if ($LASTEXITCODE -ne 0) { throw "Не удалось скопировать HTML-отчёт из контейнера." }

    $snapshotStamp = Get-Date -Format "yyyyMMdd-HHmmss"
    $historyDirectory = Join-Path $resolvedOutput "history"
    New-Item -ItemType Directory -Path $historyDirectory -Force | Out-Null
    Copy-Item -LiteralPath (Join-Path $resolvedOutput "airflow-monitor.json") `
        -Destination (Join-Path $historyDirectory "airflow-monitor-$snapshotStamp.json")
    Copy-Item -LiteralPath (Join-Path $resolvedOutput "airflow-monitor.html") `
        -Destination (Join-Path $historyDirectory "airflow-monitor-$snapshotStamp.html")

    Write-Host "JSON: $(Join-Path $resolvedOutput 'airflow-monitor.json')"
    Write-Host "HTML: $(Join-Path $resolvedOutput 'airflow-monitor.html')"
    Write-Host "Снимок: $historyDirectory ($snapshotStamp)"
}

exit $monitorExitCode
