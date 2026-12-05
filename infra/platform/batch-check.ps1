[CmdletBinding()]
param(
    [string]$DataCheckout,
    [Parameter(Mandatory)][ValidatePattern('^[a-z0-9][a-z0-9-]{0,31}$')][string]$Run
)

$ErrorActionPreference = "Stop"
$data = if ($DataCheckout) { (Resolve-Path -LiteralPath $DataCheckout).Path }
$root = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
$scope = "scope-e2e-$Run"
$snapshot = "platform-wikimedia-excerpt-$Run"
$curated = "curated-e2e-$Run"
$aggregate = "agg-e2e-$Run"
$session = "data/platform-lab/$scope"
$source = "data/platform-lab/e2e-source-$Run"
$work = "data/platform-lab/e2e-work-$Run"
$envNames = @("PYTHONPATH", "WAO_SPARK_ENV_FILE", "WAO_DATA_CHECKOUT", "WAO_BATCH_WORKSPACE")
$priorEnv = @{}
foreach ($name in $envNames) { $priorEnv[$name] = [Environment]::GetEnvironmentVariable($name) }

function Invoke-Python {
    & python -X utf8 @args
    if ($LASTEXITCODE -ne 0) { throw "Python check failed (exit $LASTEXITCODE)" }
}
function Invoke-Compose {
    & docker @lab @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed (exit $LASTEXITCODE)" }
}

Push-Location $root
try {
    Invoke-Python infra/platform/setup.py $scope --snapshot $snapshot --run-id $curated
    $null = New-Item -ItemType Directory -Path $work
    if (!$data) {
        $archive = "data/platform-lab/e2e-code-$Run.zip"
        $staged = "data/platform-lab/e2e-code-$Run"
        & git archive --format=zip -o $archive HEAD config ingestion processing scripts storage
        if ($LASTEXITCODE -ne 0) { throw "Unable to archive the committed DATA modules from HEAD" }
        Expand-Archive -LiteralPath $archive -DestinationPath $staged
        $data = (Resolve-Path -LiteralPath $staged).Path
    }
    $env:PYTHONPATH = $data
    Invoke-Python infra/platform/spark/prepare_batch_check.py --snapshot $snapshot --output $source
    & "$PSScriptRoot/lab.ps1" -Action up -Scope $scope

    $env:WAO_SPARK_ENV_FILE = (Resolve-Path "$session/.env.spark").Path
    $env:WAO_DATA_CHECKOUT = $data
    $env:WAO_BATCH_WORKSPACE = (Resolve-Path $work).Path
    $env:PYTHONPATH = "data/platform-lab/python"
    $lab = @("compose", "--env-file", "data/platform-lab/.env", "-f", "infra/platform/compose.yaml",
             "-f", "infra/platform/batch-check.compose.yaml")
    Invoke-Compose up -d --wait --wait-timeout 180 minio clickhouse superset
    Invoke-Python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:19000/minio/health/ready', timeout=5).close()"
    foreach ($role in @("history-processor", "replay-producer", "raw-url-issuer")) {
        Invoke-Compose run --rm -T minio-admin grant $scope $role
    }
    try {
        Invoke-Python infra/platform/minio/raw_handoff.py $session publish "$source/manifest.json" --verify-guard
    } finally {
        Invoke-Compose run --rm -T minio-admin revoke-url-issuer $scope
    }
    Invoke-Python infra/platform/minio/raw_handoff.py $session verify-revocation
    Invoke-Python infra/platform/minio/raw_handoff.py $session fetch "$work/input"
    Invoke-Python infra/platform/minio/raw_handoff.py $session fetch "$work/replay-input" --role REPLAY

    Invoke-Compose build spark-data-client
    Invoke-Compose up -d --no-build spark-master spark-worker-a spark-worker-b
    $flags = @(
        "--master", "spark://spark-master:7077",
        "--conf", "spark.driver.host=spark-data-client",
        "--conf", "spark.driver.bindAddress=0.0.0.0",
        "--conf", "spark.cores.max=2",
        "--conf", "spark.executor.cores=1",
        "--conf", "spark.executor.memory=768m",
        "--conf", "spark.sql.shuffle.partitions=2",
        "/platform/batch_entry.py",
        "--manifest", "/batch/input/manifest.json",
        "--output-root", "/batch/output",
        "--curated-run", $curated,
        "--aggregate-run", $aggregate
    )
    Invoke-Compose run --no-deps --rm -T --use-aliases spark-data-client @flags
    $manifest = "$work/output/wao/outputs/history/$snapshot/$aggregate/aggregate_manifest.json"
    Invoke-Python -m serving.verify_history_loader --manifest $manifest
    Invoke-Python -m dashboard.create_batch_chart --snapshot $snapshot --run-id $aggregate
} finally {
    foreach ($name in $envNames) { [Environment]::SetEnvironmentVariable($name, $priorEnv[$name]) }
    Pop-Location
}
