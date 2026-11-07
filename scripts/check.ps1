[CmdletBinding()]
param(
    [switch]$RunPipelines,
    [ValidateRange(60, 1800)]
    [int]$PipelineTimeoutSeconds = 600
)

. (Join-Path $PSScriptRoot "common.ps1")

Assert-CourseDocker
Initialize-CourseEnv
Assert-CourseS3Env
Invoke-CourseCompose -Arguments @("config", "--quiet")

$services = @("postgres", "clickhouse", "airflow-apiserver", "airflow-scheduler", "airflow-dag-processor")
$failed = $false

Write-Host "Состояние контейнеров:"
foreach ($service in $services) {
    $health = Get-CourseContainerHealth -Service $service
    Write-Host ("  {0,-24} {1}" -f $service, $health)
    if ($health -ne "healthy") {
        $failed = $true
    }
}

if ($failed) {
    throw "Не все сервисы готовы. Запустите .\scripts\start.ps1, затем повторите проверку."
}

Write-Host "Проверяем health API Airflow..."
$airflowHealth = Invoke-RestMethod -Uri "http://localhost:8080/api/v2/monitor/health" -TimeoutSec 15
foreach ($component in @("metadatabase", "scheduler", "dag_processor")) {
    if ($airflowHealth.$component.status -ne "healthy") {
        throw "Airflow component $component is not healthy."
    }
}

Write-Host "Проверяем импорт DAG..."
Invoke-CourseCompose -Arguments @("exec", "-T", "airflow-scheduler", "airflow", "dags", "list-import-errors")
Invoke-CourseCompose -Arguments @("exec", "-T", "airflow-scheduler", "airflow", "dags", "list")

Write-Host "Проверяем доступность ClickHouse..."
$clickhousePingCommand = 'clickhouse-client --user=$CLICKHOUSE_USER --password=$CLICKHOUSE_PASSWORD --query=SELECT/**/1'
Invoke-CourseCompose -Arguments @("exec", "-T", "clickhouse", "sh", "-lc", $clickhousePingCommand)

if ($RunPipelines) {
    function Invoke-PipelineRun {
        param([Parameter(Mandatory = $true)][string]$DagId)

        $runId = "practice__$DagId`__" + [DateTime]::UtcNow.ToString("yyyyMMddTHHmmssfffZ")
        Invoke-CourseCompose -Arguments @(
            "exec", "-T", "airflow-scheduler", "airflow", "dags", "trigger",
            "--run-id", $runId, $DagId
        ) | Out-Null

        $deadline = (Get-Date).AddSeconds($PipelineTimeoutSeconds)
        $previousState = ""
        do {
            $json = Invoke-CourseCompose -Arguments @(
                "exec", "-T", "airflow-scheduler", "airflow", "dags", "list-runs",
                $DagId, "--output", "json"
            )
            $runs = $json | ConvertFrom-Json
            $run = @($runs | Where-Object { $_.run_id -eq $runId }) | Select-Object -First 1

            if ($null -ne $run -and $run.state -ne $previousState) {
                Write-Host "  $DagId`: $($run.state) ($runId)"
                $previousState = $run.state
            }

            if ($null -ne $run -and $run.state -eq "success") {
                return
            }
            if ($null -ne $run -and $run.state -eq "failed") {
                throw "DAG $DagId завершился со статусом failed. Откройте запуск $runId в Airflow UI."
            }
            if ((Get-Date) -ge $deadline) {
                throw "DAG $DagId не завершился за $PipelineTimeoutSeconds секунд. Откройте запуск $runId в Airflow UI."
            }

            Start-Sleep -Seconds 5
        } while ($true)
    }

    foreach ($pipeline in @(
        @{ Name = "Spark core"; DagId = "spark_customer_core" },
        @{ Name = "dbt/ClickHouse"; DagId = "dbt_clickhouse_pipeline" },
        @{ Name = "Spark/Cloud.ru S3"; DagId = "spark_s3_write_test" }
    )) {
        Write-Host "Запускаем $($pipeline.Name) DAG..."
        Invoke-PipelineRun -DagId $pipeline.DagId
    }

    Write-Host "Проверяем результат dbt в ClickHouse..."
    $clickhouseModelCommand = 'clickhouse-client --user=$CLICKHOUSE_USER --password=$CLICKHOUSE_PASSWORD --query=SELECT/**/count\(\)/**/FROM/**/analytics.course_healthcheck'
    Invoke-CourseCompose -Arguments @("exec", "-T", "clickhouse", "sh", "-lc", $clickhouseModelCommand)

    Write-Host "Проверяем внешнюю S3-таблицу ClickHouse..."
    $clickhouseS3Command = 'clickhouse-client --user=$CLICKHOUSE_USER --password=$CLICKHOUSE_PASSWORD --multiquery --queries-file=/opt/course/s3_test.sql'
    Invoke-CourseCompose -Arguments @("exec", "-T", "clickhouse", "sh", "-lc", $clickhouseS3Command)
}

Write-Host "Проверка завершена успешно."
