<#
.SYNOPSIS
    Preview a change locally before merging: check it out, run the tests, start the full stack.

.EXAMPLE
    .\scripts\preview.ps1 12                       # pull request #12
    .\scripts\preview.ps1 feature/my-branch        # a branch
    .\scripts\preview.ps1                          # whatever is checked out now

    Removes the previous stack and its data first (skip with -KeepData), so Kafka UI shows only this run.
    Leaves the stack running; Kafka UI: http://localhost:8080, database: localhost:5432 (stager/stager, habitat). Stop it with: docker compose down
#>
param(
    [string]$Ref = "",
    [switch]$NoBrowser,
    [switch]$KeepData
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

function Invoke-Step([string]$Title, [scriptblock]$Action) {
    Write-Host "`n=== $Title ===" -ForegroundColor Cyan
    & $Action
    if ($LASTEXITCODE -ne 0) { throw "$Title failed (exit code $LASTEXITCODE)" }
}

if ($Ref) {
    if (git status --porcelain) { throw "Working tree has uncommitted changes; commit or stash them first." }
    if ($Ref -match '^\d+$') {
        Invoke-Step "Check out pull request #$Ref" { gh pr checkout $Ref }
    } else {
        Invoke-Step "Check out branch $Ref" { git fetch origin; git switch $Ref }
    }
}

$python = Join-Path $root ".venv\Scripts\python.exe"
if (-not (Test-Path $python)) { $python = "python" }

Invoke-Step "Generator unit tests" {
    & $python -m pip install -q -r generator/requirements-dev.txt
    Push-Location generator
    try { & $python -m pytest -q } finally { Pop-Location }
}

if (-not $KeepData) {
    # Kafka keeps messages from earlier runs; start empty so Kafka UI shows only this change.
    Invoke-Step "Reset the stack and its data" {
        docker compose --profile rabbitmq --profile load down -v --remove-orphans
    }
}

Invoke-Step "Build and start the stack" { & $python scripts/smoke_test.py --all-services }

Invoke-Step "Stager unit and integration tests" {
    & $python -m pip install -q -r stager/requirements-dev.txt
    $env:STAGER_TEST_DATABASE_URL = "postgresql://stager:stager@localhost:5432/postgres"
    $env:STAGER_TEST_KAFKA_BOOTSTRAP = "localhost:9094"
    Push-Location stager
    try { & $python -m pytest -q -rs } finally { Pop-Location; Remove-Item Env:STAGER_TEST_DATABASE_URL, Env:STAGER_TEST_KAFKA_BOOTSTRAP }
}

Invoke-Step "What the stager wrote, and who reads what" {
    docker compose exec -T timescaledb psql -U stager -d habitat -c @'
SELECT habitat_id, count(*) AS messages, min(recorded_ts) AS first, max(recorded_ts) AS last
FROM stager.habitat_telemetry GROUP BY habitat_id ORDER BY 1;
'@
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh `
        --bootstrap-server localhost:9092 --describe --group stager --members --verbose
}

$url = "http://localhost:8080/ui/clusters/dev/all-topics/habitat.telemetry"
Write-Host "`nPreview running on $(git branch --show-current). Kafka UI: $url" -ForegroundColor Green
Write-Host "Database (DataGrip): localhost:5432, database habitat, schema stager, user/password stager/stager" -ForegroundColor Green
if (-not $NoBrowser) { Start-Process $url }
