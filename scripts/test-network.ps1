param([string]$Profile = 'minikube', [int]$Port = 8080)
. "$PSScriptRoot/common.ps1"
Invoke-Native python @("$PSScriptRoot/experiment.py", 'network', '--context', $Profile, '--port', "$Port")
