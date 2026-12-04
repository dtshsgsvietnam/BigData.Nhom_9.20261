# PB-003: preview/sync existing issues. No issue creation from CSV.
param(
    [switch]$Apply,
    [string]$Out = ("data/pb003-" + (Get-Date -Format "yyyyMMdd-HHmmss-fff"))
)
$scriptPath = Join-Path $PSScriptRoot "scripts/sync_backlog.py"
$evidencePath = if ([IO.Path]::IsPathRooted($Out)) { $Out } else { Join-Path $PSScriptRoot $Out }
$syncArguments = @("-X", "utf8", $scriptPath, "--live", "--out", $evidencePath)
if ($Apply) { $syncArguments += "--apply" }
& python @syncArguments
exit $LASTEXITCODE
