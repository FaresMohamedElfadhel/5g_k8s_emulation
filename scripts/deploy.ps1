param([string]$Profile = 'minikube')
. "$PSScriptRoot/common.ps1"

Invoke-Kube get nodes
foreach ($ns in $Namespaces) { $null = Assert-LabNamespace $ns }

$image = '5g-core-emulator:' + [guid]::NewGuid().ToString('N').Substring(0, 12)
Invoke-Native docker @('build', '-t', $image, $LabRoot)
Invoke-Native minikube @('-p', $Profile, 'image', 'load', $image)
Invoke-Kube apply -f "$LabRoot/k8s/namespaces.yaml"

foreach ($ns in $Namespaces) {
    foreach ($file in Get-ChildItem "$LabRoot/k8s/$ns" -Filter '*.yaml') {
        (Get-Content -LiteralPath $file.FullName -Raw).Replace('image: 5g-core-emulator:local', "image: $image") |
            kubectl --context $Profile apply -f -
        if ($LASTEXITCODE -ne 0) { throw "Failed to apply $file." }
    }
}
foreach ($ns in $Namespaces) {
    $deployments = Invoke-Kube -n $ns get deployment -l $LabLabel -o name
    foreach ($deployment in $deployments) {
        Invoke-Kube -n $ns rollout status $deployment --timeout=180s
    }
}
Invoke-Kube get pods -A -o wide
Invoke-Kube get svc -A
