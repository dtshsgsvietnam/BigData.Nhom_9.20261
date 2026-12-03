$ErrorActionPreference = "Stop"
$root = (Resolve-Path (Join-Path $PSScriptRoot "../../..")).Path
$runtime = Join-Path $root "data/platform-lab/kind"
$null = New-Item -ItemType Directory -Force -Path $runtime
$kind = Join-Path $runtime "kind.exe"
$kube = Join-Path $runtime "kubeconfig"
$checksum = "a75fed2b6964d877461cc145b37e997ac0f59a63bd02a750134ac25378f78ce7"
if (!(Test-Path -LiteralPath $kind)) {
    & curl.exe --fail --silent --show-error --location --max-time 120 --output "$kind.part" https://github.com/kubernetes-sigs/kind/releases/download/v0.30.0/kind-windows-amd64
    if ($LASTEXITCODE -ne 0) { throw "kind download failed" }
    if ((Get-FileHash -LiteralPath "$kind.part").Hash.ToLowerInvariant() -ne $checksum) { throw "kind checksum mismatch" }
    Move-Item -LiteralPath "$kind.part" -Destination $kind
}
if ((Get-FileHash -LiteralPath $kind).Hash.ToLowerInvariant() -ne $checksum) { throw "kind checksum mismatch" }
$existing = & $kind get clusters
if ($LASTEXITCODE -ne 0) { throw "Unable to query kind clusters" }
if ("wao-platform" -notin $existing) {
    & $kind create cluster --name wao-platform --config (Join-Path $PSScriptRoot "cluster.yaml") --kubeconfig $kube --wait 180s
    if ($LASTEXITCODE -ne 0) { throw "kind cluster creation failed" }
}
if (!(Test-Path -LiteralPath $kube)) { throw "Workspace kubeconfig is absent. Inspect the existing wao-platform cluster." }
function Invoke-LabKube {
    & kubectl --kubeconfig $kube --context kind-wao-platform @args
    if ($LASTEXITCODE -ne 0) { throw "kubectl operation failed" }
}
Invoke-LabKube apply -f (Join-Path $PSScriptRoot "probe.yaml")
Invoke-LabKube -n wao-platform-check wait --for=condition=complete job/storage-probe --timeout=150s
Invoke-LabKube -n wao-platform-check logs job/storage-probe
Invoke-LabKube -n wao-platform-check get 'pods,pvc' -o wide
Invoke-LabKube get nodes '-o=custom-columns=NAME:.metadata.name,CPU:.status.allocatable.cpu,MEMORY:.status.allocatable.memory,DISK:.status.allocatable.ephemeral-storage'
