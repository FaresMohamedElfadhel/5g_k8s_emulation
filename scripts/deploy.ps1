param([string]$Profile = 'minikube')
. "$PSScriptRoot/common.ps1"
$path = Join-Path $LabRoot 'k8s'
Invoke-Kube get nodes
foreach ($ns in $Namespaces) { $null = Assert-LabNamespace $ns }

$image = '5g-core-emulator:' + [guid]::NewGuid().ToString('N').Substring(0, 12)
Invoke-Native docker @('build', '-t', $image, $LabRoot)
Invoke-Native minikube @('-p', $Profile, 'image', 'load', $image)
Invoke-Kube apply -f "$path/namespaces.yaml"
Invoke-Kube apply -f "$path/slice-a/quota.yaml"

function Initialize-LabSecret([string]$Namespace, [string]$Name) {
    $existing = Invoke-Kube -n $Namespace get secret $Name --ignore-not-found -o name
    if ($existing) { return }
    $value = Invoke-Native python @('-c', 'import secrets; print(secrets.token_hex(32))')
    $secret = @{
        apiVersion = 'v1'
        kind = 'Secret'
        metadata = @{ name = $Name; labels = @{ 'app.kubernetes.io/part-of' = '5g-core-emulator' } }
        stringData = @{ key = $value }
    }
    $secret | ConvertTo-Json -Depth 4 -Compress | kubectl --context $Profile -n $Namespace create -f -
    if ($LASTEXITCODE -ne 0) { throw "Could not create $Namespace/$Name." }
}
Initialize-LabSecret slice-a upf-session-key
Initialize-LabSecret core upf-control-key

foreach ($name in @('core/amf', 'core/smf', 'core/ue', 'apps/app-a', 'slice-a/upf-a', 'core/control')) {
    (Get-Content -LiteralPath "$path/$name.yaml" -Raw).Replace('image: 5g-core-emulator:local', "image: $image") |
        kubectl --context $Profile apply -f -
    if ($LASTEXITCODE -ne 0) { throw "Failed to apply $name.yaml." }
}
foreach ($ns in $Namespaces) {
    foreach ($deployment in (Invoke-Kube -n $ns get deployment -l $LabLabel -o name)) {
        if ($ns -eq 'slice-a' -and $deployment -eq 'deployment.apps/app-a') { continue }
        Invoke-Kube -n $ns rollout status $deployment --timeout=180s
    }
}

# Remove only the previous lab App-A after the new workloads are Ready.
$appLabel = "$LabLabel,app.kubernetes.io/name=app-a"
Invoke-Kube -n slice-a delete 'deployment,service' -l $appLabel --field-selector 'metadata.name=app-a' --cascade=foreground
Invoke-Kube -n slice-a delete configmap -l $appLabel --field-selector 'metadata.name=app-a-config'
Invoke-Kube get pods -A -l $LabLabel -o wide
