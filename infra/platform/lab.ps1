[CmdletBinding()]
param(
    [Parameter(Mandatory)]
    [ValidateSet("up", "status", "spark-smoke", "kafka-up", "kafka-smoke", "kafka-spark-smoke", "stop")]
    [string]$Action,
    [string]$Scope = "scope-001",
    [string]$Probe = "001",
    [switch]$ResetTopic
)

$ErrorActionPreference = "Stop"
foreach ($value in @($Scope, $Probe)) {
    if ($value -cnotmatch '^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$') { throw "Invalid scope or probe name" }
}
if ($ResetTopic -and $Action -ne "kafka-smoke") { throw "ResetTopic only applies to kafka-smoke" }
$root = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
$labRoot = Join-Path $root "data/platform-lab"
$scopePath = Join-Path $labRoot $Scope
$projectEnv = Join-Path $labRoot ".env"
if (!(Test-Path -LiteralPath $projectEnv)) { throw "Run infra/platform/setup.py first" }
$scopeConfig = Get-Content -Raw -LiteralPath (Join-Path $scopePath "scope.json") | ConvertFrom-Json
$env:WAO_SPARK_ENV_FILE = Join-Path $scopePath ".env.spark"
$compose = @("compose", "--env-file", $projectEnv, "-f", (Join-Path $PSScriptRoot "compose.yaml"))

function Invoke-Lab {
    & docker @compose @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed (exit $LASTEXITCODE)" }
}

switch ($Action) {
    "up" {
        Invoke-Lab config --quiet
        Invoke-Lab --profile tools build minio minio-admin spark-master superset
        Invoke-Lab up -d --no-build minio clickhouse spark-master spark-worker-a spark-worker-b superset
    }
    "status" { Invoke-Lab --profile kafka ps }
    "spark-smoke" {
        $snapshot = $scopeConfig.snapshot_id
        $runId = $scopeConfig.run_id
        $flags = @(
            "--master", "spark://spark-master:7077",
            "--conf", "spark.driver.host=spark-client",
            "--conf", "spark.driver.bindAddress=0.0.0.0",
            "--conf", "spark.cores.max=2",
            "--conf", "spark.executor.cores=1",
            "--conf", "spark.executor.memory=768m",
            "--conf", "spark.hadoop.fs.s3a.endpoint=http://minio:9000",
            "--conf", "spark.hadoop.fs.s3a.path.style.access=true",
            "--conf", "spark.hadoop.fs.s3a.connection.ssl.enabled=false",
            "--conf", "spark.hadoop.fs.s3a.bucket.probe=0",
            "--conf", "spark.hadoop.fs.s3a.aws.credentials.provider=com.amazonaws.auth.EnvironmentVariableCredentialsProvider",
            "/platform/smoke.py",
            "--input", "s3a://wao/raw/snapshots/$snapshot/probe.txt",
            "--output", "s3a://wao/checkpoints/history/$snapshot/$runId/platform-smoke-parquet-$Probe"
        )
        Invoke-Lab run --no-deps --rm -T --use-aliases spark-client @flags
    }
    "kafka-up" { Invoke-Lab --profile kafka up -d kafka }
    "kafka-smoke" {
        $options = @()
        if ($ResetTopic) { $options += "--reset" }
        Invoke-Lab exec -T kafka /bin/sh /platform/kafka_smoke.sh "wao-platform-smoke-$Probe" @options
    }
    "kafka-spark-smoke" {
        $flags = @(
            "--master", "spark://spark-master:7077",
            "--conf", "spark.driver.host=spark-client",
            "--conf", "spark.driver.bindAddress=0.0.0.0",
            "--conf", "spark.cores.max=2",
            "--conf", "spark.executor.cores=1",
            "--conf", "spark.executor.memory=768m",
            "--conf", "spark.sql.shuffle.partitions=2",
            "--conf", "spark.jars.ivy=/tmp/wao-ivy",
            "--repositories", "https://repo.maven.apache.org/maven2",
            "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
            "/platform/kafka_probe.py", "wao-platform-smoke-$Probe"
        )
        Invoke-Lab run --no-deps --rm -T --use-aliases spark-client @flags
    }
    "stop" { Invoke-Lab --profile kafka stop }
}
