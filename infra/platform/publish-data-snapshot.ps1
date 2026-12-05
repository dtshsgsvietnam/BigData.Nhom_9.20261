[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Manifest,
    [Parameter(Mandatory)][ValidatePattern('^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$')][string]$Scope,
    [Parameter(Mandatory)][ValidatePattern('^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$')][string]$RunId
)

$ErrorActionPreference = "Stop"
$manifestPath = (Resolve-Path -LiteralPath $Manifest).Path
$document = Get-Content -Raw -LiteralPath $manifestPath | ConvertFrom-Json
if ($document.manifest_version -ne "raw-manifest-v1") { throw "Expected a PB-106 raw manifest" }
$snapshot = $document.snapshot_id
$root = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
$session = "data/platform-lab/$Scope"
$previousSparkEnv = $env:WAO_SPARK_ENV_FILE
$previousPythonPath = $env:PYTHONPATH

function Invoke-Lab {
    & docker @compose @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed (exit $LASTEXITCODE)" }
}

Push-Location $root
try {
    if (Test-Path -LiteralPath $session) {
        $previous = Get-Content -Raw -LiteralPath "$session/scope.json" | ConvertFrom-Json
        if ($previous.snapshot_id -cne $snapshot -or $previous.run_id -cne $RunId) {
            throw "This scope belongs to a different snapshot or run"
        }
    } else {
        & python -X utf8 infra/platform/setup.py $Scope --snapshot $snapshot --run-id $RunId
        if ($LASTEXITCODE -ne 0) { throw "Scope setup failed" }
    }
    $env:WAO_SPARK_ENV_FILE = (Resolve-Path "$session/.env.spark").Path
    $env:PYTHONPATH = "data/platform-lab/python"
    $compose = @("compose", "--env-file", "data/platform-lab/.env", "-f", "infra/platform/compose.yaml")
    foreach ($role in @("history-processor", "replay-producer", "replay-processor")) {
        Invoke-Lab run --rm -T minio-admin grant $Scope $role
    }
    try {
        Invoke-Lab run --rm -T minio-admin grant $Scope raw-url-issuer
        & python -X utf8 infra/platform/minio/raw_handoff.py $session publish $manifestPath
        if ($LASTEXITCODE -ne 0) { throw "Raw publish failed" }
    } finally {
        Invoke-Lab run --rm -T minio-admin revoke-url-issuer $Scope
    }
    & python -X utf8 infra/platform/minio/raw_handoff.py $session verify-revocation
    if ($LASTEXITCODE -ne 0) { throw "Failed to verify publisher revocation" }
} finally {
    $env:WAO_SPARK_ENV_FILE = $previousSparkEnv
    $env:PYTHONPATH = $previousPythonPath
    Pop-Location
}
