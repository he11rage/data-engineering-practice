[CmdletBinding()]
param()

. (Join-Path $PSScriptRoot "common.ps1")

Assert-CourseDocker
Write-Host "Останавливаем стенд практики без удаления данных..."
Invoke-CourseCompose -Arguments @("stop")

$running = & $script:DockerExe ps --filter "label=com.docker.compose.project=$script:ProjectName" --format "{{.Names}}"
if ($LASTEXITCODE -ne 0) {
    throw "Не удалось проверить остановку контейнеров."
}
if ($running) {
    throw "Некоторые контейнеры проекта продолжают работать: $($running -join ', ')"
}

Write-Host "Все контейнеры стенда остановлены. Volumes и данные сохранены."
