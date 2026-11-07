Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$script:CourseRoot = Split-Path -Parent $PSScriptRoot
$script:ComposeFile = Join-Path $script:CourseRoot "infrastructure/compose.yaml"
$script:EnvFile = Join-Path $script:CourseRoot "infrastructure/.env"
$script:EnvExampleFile = Join-Path $script:CourseRoot "infrastructure/.env.example"
$script:ProjectName = "data-engineering-course"

# DockerOperator обращается к Docker Engine напрямую, поэтому bind mounts должны
# содержать абсолютный путь на хосте. Не сохраняем персональный путь в .env:
# каждый сценарий вычисляет его из своего расположения.
$env:COURSE_HOST_ROOT = [IO.Path]::GetFullPath($script:CourseRoot)

function Resolve-CourseDocker {
    $command = Get-Command docker.exe -ErrorAction SilentlyContinue
    if ($null -ne $command) {
        return $command.Source
    }

    $knownPath = "C:/Program Files/Docker/Docker/resources/bin/docker.exe"
    if (Test-Path -LiteralPath $knownPath) {
        return $knownPath
    }

    throw "Docker CLI не найден. Установите и запустите Docker Desktop."
}

$script:DockerExe = Resolve-CourseDocker

function Get-CourseEnvFile {
    if (Test-Path -LiteralPath $script:EnvFile) {
        return $script:EnvFile
    }
    return $script:EnvExampleFile
}

function Assert-CourseDocker {
    & $script:DockerExe info *> $null
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Engine недоступен. Запустите Docker Desktop и повторите команду."
    }
}

function Initialize-CourseEnv {
    if (-not (Test-Path -LiteralPath $script:EnvFile)) {
        Copy-Item -LiteralPath $script:EnvExampleFile -Destination $script:EnvFile
        Write-Host "Создан infrastructure/.env из безопасного шаблона."
        Write-Host "Заполните обязательные параметры Cloud.ru S3 в infrastructure/.env и повторите команду."
    }
}

function Get-CourseEnvValues {
    $values = @{}
    foreach ($line in Get-Content -LiteralPath $script:EnvFile -Encoding UTF8) {
        if ($line -match '^\s*#' -or $line -notmatch '=') {
            continue
        }

        $name, $value = $line -split '=', 2
        $values[$name.Trim()] = $value.Trim().Trim('"').Trim("'")
    }
    return $values
}

function Assert-CourseS3Env {
    $values = Get-CourseEnvValues
    $required = @(
        "S3_CRU_KEY",
        "S3_CRU_SECRET_KEY",
        "S3_CRU_DEFAULT_REGION_NAME",
        "S3_CRU_ENDPOINT"
    )
    $missing = @(
        $required | Where-Object {
            -not $values.ContainsKey($_) -or
            [string]::IsNullOrWhiteSpace($values[$_]) -or
            $values[$_] -match '^<.*>$'
        }
    )

    if ($missing.Count -gt 0) {
        throw "До сборки заполните обязательные параметры Cloud.ru S3 в infrastructure/.env: $($missing -join ', ')."
    }
}

function Invoke-CourseCompose {
    param(
        [Parameter(Mandatory = $true)]
        [string[]]$Arguments
    )

    $envPath = Get-CourseEnvFile
    & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "docker compose завершился с кодом ${LASTEXITCODE}: $($Arguments -join ' ')"
    }
}

function Get-CourseContainerName {
    param([Parameter(Mandatory = $true)][string]$Service)
    return "$script:ProjectName-$Service-1"
}

function Get-CourseContainerHealth {
    param([Parameter(Mandatory = $true)][string]$Service)

    $container = Get-CourseContainerName -Service $Service
    $status = & $script:DockerExe inspect $container --format "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}" 2>$null
    if ($LASTEXITCODE -ne 0) {
        return "missing"
    }
    return ($status | Select-Object -First 1).Trim()
}
