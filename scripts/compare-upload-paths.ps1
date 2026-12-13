param(
    [string]$Profile = 'minikube',
    [ValidateSet('windows', 'direct', 'via-ue')][string[]]$Paths = @('windows', 'direct'),
    [ValidateSet('smoke', 'A', 'B', 'C', 'D', 'S')][string[]]$Workloads,
    [ValidateSet('one', 'two')][string[]]$Configurations,
    [ValidateRange(1, 65535)][int]$Port = 8081,
    [ValidateRange(1, 65535)][int]$ControlPort = 8082,
    [ValidateRange(1, 100)][int]$Repeats = 3,
    [string]$Image,
    [ValidateSet('app', 'upf')][string]$Stage,
    [string]$HeadroomIndex,
    [string]$RetryIndex,
    [ValidateSet('25', '50', '100', '200')][int]$MaxConcurrency = 200,
    [Parameter(Mandatory)][string]$Output
)

. "$PSScriptRoot/common.ps1"
if ($RetryIndex -and !$Stage) { throw 'Use -RetryIndex with -Stage app or -Stage upf.' }
if ($RetryIndex -and !$Image) {
    $Image = (Get-Content -LiteralPath $RetryIndex -Raw | ConvertFrom-Json).image
}
if ($Stage -eq 'upf') {
    if (!$HeadroomIndex) { throw 'Supply -HeadroomIndex from the completed App-A stage.' }
    if (!$Image) {
        $Image = (Get-Content -LiteralPath $HeadroomIndex -Raw | ConvertFrom-Json).image
    }
}
Invoke-Kube get nodes
foreach ($namespace in $Namespaces) {
    if (!(Assert-LabNamespace $namespace)) { throw "The existing lab namespace $namespace is missing." }
    & kubectl --context $Profile -n $namespace top pods --containers
    if ($LASTEXITCODE -ne 0) { Write-Warning "Usage metrics are unavailable for $namespace. Pod status will still be collected." }
}

if ($Stage -or $Paths -contains 'direct' -or $Paths -contains 'via-ue') {
    Invoke-Kube -n core get resourcequota
    if (!$Image) {
        $Image = '5g-core-emulator:generator-' + [guid]::NewGuid().ToString('N').Substring(0, 12)
        Invoke-Native docker @('build', '-t', $Image, $LabRoot)
        Invoke-Native minikube @('-p', $Profile, 'image', 'load', $Image)
    }
}

$arguments = @("$PSScriptRoot/upf-capacity.py", '--context', $Profile, '--port', "$Port",
    '--control-port', "$ControlPort", '--output', $Output, '--repeats', "$Repeats")
foreach ($path in $Paths) { $arguments += @('--path', $path) }
foreach ($workload in $Workloads) { $arguments += @('--workload', $workload) }
foreach ($configuration in $Configurations) { $arguments += @('--configuration', $configuration) }
if ($Image) { $arguments += @('--image', $Image) }
if ($Stage) { $arguments += @('--study', $Stage.ToLowerInvariant()) }
if ($HeadroomIndex) { $arguments += @('--headroom-index', $HeadroomIndex) }
if ($RetryIndex) { $arguments += @('--retry-index', $RetryIndex) }
if ($Stage -eq 'upf') { $arguments += @('--max-concurrency', "$MaxConcurrency") }
Invoke-Native python $arguments
