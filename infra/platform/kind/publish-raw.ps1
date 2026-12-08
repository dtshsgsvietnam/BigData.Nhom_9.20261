param(
    [Parameter(Mandatory = $true)][string]$Namespace,
    [Parameter(Mandatory = $true)][string]$Tag,
    [Parameter(Mandatory = $true)][string]$Scope,
    [Parameter(Mandatory = $true)][string]$Manifest,
    [Parameter(Mandatory = $true)][string]$Report,
    [ValidateSet("publish", "verify-revocation")][string]$Action = "publish"
)

$ErrorActionPreference = "Stop"
$manifestPath = (Resolve-Path -LiteralPath $Manifest).Path
$scopePath = (Resolve-Path -LiteralPath $Scope).Path

$podJson = kubectl -n $Namespace get pods -l app.kubernetes.io/name=minio -o json
if ($LASTEXITCODE -ne 0) { throw "Could not inspect the MinIO pod in $Namespace" }
$minioPods = @((($podJson -join [Environment]::NewLine) | ConvertFrom-Json).items | Where-Object {
    @($_.status.conditions | Where-Object { $_.type -eq "Ready" -and $_.status -eq "True" }).Count -gt 0
})
if ($minioPods.Count -ne 1) { throw "Expected one Ready MinIO pod in $Namespace" }
$node = $minioPods[0].spec.nodeName

$endpoint = kubectl -n $Namespace get service minio -o 'jsonpath={.spec.clusterIP}'
if ($LASTEXITCODE -ne 0 -or $endpoint -notmatch '^\d+\.\d+\.\d+\.\d+$') {
    throw "Could not resolve the MinIO IPv4 Service in $Namespace"
}

# Share the kind node network and mount the snapshot and its scoped credentials read-only.
$code = @'
import json
from pathlib import Path
import sys

from infra.platform.minio import raw_handoff

endpoint, filename, action = sys.argv[1:]
raw_handoff.ENDPOINT = f"http://{endpoint}:9000"
scope = Path("/scope")
if action == "publish":
    result = raw_handoff.publish(scope, Path("/snapshot") / filename)
else:
    result = raw_handoff.verify_revocation(scope)
print(json.dumps(result, indent=2))
'@

$snapshotPath = [IO.Path]::GetDirectoryName($manifestPath)
$fileName = [IO.Path]::GetFileName($manifestPath)
$dockerArgs = @(
    "run", "--rm", "-i", "--network", "container:$node",
    "--mount", "type=bind,source=$snapshotPath,target=/snapshot,readonly",
    "--mount", "type=bind,source=$scopePath,target=/scope,readonly",
    "wao-jobs:$Tag", "python3", "-", $endpoint, $fileName, $Action
)
$response = $code | docker @dockerArgs
if ($LASTEXITCODE -ne 0) { throw "MinIO $Action failed for $Namespace" }

$document = $response -join [Environment]::NewLine
$result = $document | ConvertFrom-Json
if ($result.status -ne "PASS") { throw "MinIO $Action did not report PASS" }
[IO.File]::WriteAllText($ExecutionContext.SessionState.Path.GetUnresolvedProviderPathFromPSPath($Report),
    $document + [Environment]::NewLine, [Text.UTF8Encoding]::new($false))
if ($Action -eq "publish") {
    Write-Output "PASS $($result.manifest_uri) SHA-256 $($result.manifest_sha256)"
} else {
    Write-Output "PASS revoked_write=$($result.revoked_write)"
}
