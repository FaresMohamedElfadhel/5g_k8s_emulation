param(
    [string]$Profile = 'minikube',
    [ValidateRange(100, 1000)][int]$Millicores = 500,
    [int]$Port = 8080
)
. "$PSScriptRoot/common.ps1"
Invoke-Native python @("$PSScriptRoot/experiment.py", 'resources', '--context', $Profile, '--port', "$Port", '--millicores', "$Millicores")
