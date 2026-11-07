[CmdletBinding()]
param(
    [switch]$NoBuild,
    [ValidateRange(30, 600)]
    [int]$TimeoutSeconds = 180
)

. (Join-Path $PSScriptRoot "common.ps1")

Assert-CourseDocker
Initialize-CourseEnv
Assert-CourseS3Env

Write-Host "Проверяем Compose-конфигурацию..."
Invoke-CourseCompose -Arguments @("config", "--quiet")

if (-not $NoBuild) {
    Write-Host "Собираем образы практики (повторная сборка использует кэш)..."
    Invoke-CourseCompose -Arguments @("build", "airflow-apiserver", "dbt", "spark")
}

Write-Host "Инициализируем Airflow..."
Invoke-CourseCompose -Arguments @("up", "airflow-init")

Write-Host "Запускаем постоянные сервисы..."
Invoke-CourseCompose -Arguments @("up", "-d")

$services = @("postgres", "clickhouse", "airflow-apiserver", "airflow-scheduler", "airflow-dag-processor")
$deadline = (Get-Date).AddSeconds($TimeoutSeconds)

do {
    $states = @{}
    foreach ($service in $services) {
        $states[$service] = Get-CourseContainerHealth -Service $service
    }

    $notReady = @($services | Where-Object { $states[$_] -ne "healthy" })
    if ($notReady.Count -eq 0) {
        break
    }

    if ((Get-Date) -ge $deadline) {
        Invoke-CourseCompose -Arguments @("ps")
        $summary = ($services | ForEach-Object { "$_=$($states[$_])" }) -join ", "
        throw "Сервисы не стали healthy за $TimeoutSeconds секунд: $summary"
    }

    Start-Sleep -Seconds 3
} while ($true)

Write-Host ""
Write-Host "Стенд готов: http://localhost:8080"
Write-Host "Проверка: .\scripts\check.ps1"
Write-Host "Диагностика: .\scripts\collect-diagnostics.ps1"
