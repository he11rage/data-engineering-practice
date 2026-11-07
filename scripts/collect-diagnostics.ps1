[CmdletBinding()]
param(
    [ValidateRange(50, 2000)]
    [int]$LogTail = 300
)

. (Join-Path $PSScriptRoot "common.ps1")

$timestamp = Get-Date -Format "yyyyMMdd-HHmmss"
$diagnosticsRoot = Join-Path $script:CourseRoot "diagnostics"
$reportDirectory = Join-Path $diagnosticsRoot "course-diagnostics-$timestamp"
$reportPath = Join-Path $reportDirectory "report.txt"
$archivePath = "$reportDirectory.zip"

New-Item -ItemType Directory -Path $reportDirectory -Force | Out-Null

$secretValues = @()
$envSummary = @()
if (Test-Path -LiteralPath $script:EnvFile) {
    foreach ($line in Get-Content -LiteralPath $script:EnvFile -Encoding UTF8) {
        if ($line -match '^\s*([^#][^=]*)=(.*)$') {
            $key = $matches[1].Trim()
            $value = $matches[2].Trim()
            $envSummary += "$key=" + $(if ($value) { "<set>" } else { "<empty>" })
            if ($key -match '(?i)(PASSWORD|SECRET|TOKEN|KEY|FERNET|JWT)' -and $value) {
                $secretValues += $value
            }
        }
    }
} else {
    $envSummary += "infrastructure/.env отсутствует"
}

function Protect-DiagnosticText {
    param([AllowEmptyString()][string]$Text)
    $safe = $Text
    foreach ($secret in $secretValues) {
        $safe = $safe.Replace($secret, "<redacted>")
    }
    return $safe
}

function Add-DiagnosticSection {
    param(
        [Parameter(Mandatory = $true)][string]$Title,
        [Parameter(Mandatory = $true)][scriptblock]$Command
    )

    Add-Content -LiteralPath $reportPath -Encoding UTF8 -Value "`n===== $Title ====="
    try {
        $text = (& $Command 2>&1 | Out-String)
    } catch {
        $text = "ERROR: $($_.Exception.Message)"
    }
    Add-Content -LiteralPath $reportPath -Encoding UTF8 -Value (Protect-DiagnosticText -Text $text)
}

Set-Content -LiteralPath $reportPath -Encoding UTF8 -Value "Course diagnostics created: $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss zzz')"
Add-Content -LiteralPath $reportPath -Encoding UTF8 -Value "Environment values are omitted; configured keys only:"
Add-Content -LiteralPath $reportPath -Encoding UTF8 -Value $envSummary

$envPath = Get-CourseEnvFile
Add-DiagnosticSection -Title "Docker version" -Command { & $script:DockerExe version }
Add-DiagnosticSection -Title "Docker Compose version" -Command { & $script:DockerExe compose version }
Add-DiagnosticSection -Title "Compose services" -Command { & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath config --services }
Add-DiagnosticSection -Title "Compose images" -Command { & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath config --images }
Add-DiagnosticSection -Title "Container state" -Command { & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath ps -a }
Add-DiagnosticSection -Title "DAG import errors" -Command { & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath exec -T airflow-scheduler airflow dags list-import-errors }
Add-DiagnosticSection -Title "DAG list" -Command { & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath exec -T airflow-scheduler airflow dags list }
Add-DiagnosticSection -Title "Recent logs" -Command { & $script:DockerExe compose -f $script:ComposeFile --env-file $envPath logs --no-color --tail $LogTail }
Add-DiagnosticSection -Title "Volumes" -Command { & $script:DockerExe volume ls --filter "label=com.docker.compose.project=$script:ProjectName" }

Compress-Archive -LiteralPath $reportDirectory -DestinationPath $archivePath -CompressionLevel Optimal

Write-Host "Диагностика сохранена: $archivePath"
Write-Host "Перед отправкой можно открыть report.txt и проверить его содержимое."
