# 5G core lab - demo notes

## Optional clean start

Only needed for a fresh deployment. Preview first. Cleanup removes labeled lab Deployments, Services and ConfigMaps. Keep the namespaces. If the ownership check fails, inspect the namespace before continuing.

```powershell
.\scripts\cleanup.ps1 -WhatIf
.\scripts\cleanup.ps1
kubectl --context minikube get deployments,services,configmaps -A -l app.kubernetes.io/part-of=5g-core-emulator
kubectl --context minikube delete namespace core slice-a slice-b
kubectl --context minikube get ns core slice-a slice-b
```

## Build and deploy by hand

Build the local image, then load the same tag into Minikube. The YAML uses `imagePullPolicy: Never`. The manual path uses `:local`. The scripted deploy generates a fresh tag.

```powershell
docker build -t 5g-core-emulator:local .
docker image ls 5g-core-emulator
minikube -p minikube image load 5g-core-emulator:local
minikube -p minikube image ls | Select-String '5g-core-emulator'
```

Apply namespaces first, then the component YAML. Each component file has a ConfigMap, Deployment and Service.

```powershell
kubectl --context minikube apply -f .\k8s\namespaces.yaml
kubectl --context minikube get ns core slice-a slice-b --show-labels
```

```powershell
# Shared mock control plane
kubectl --context minikube apply -f .\k8s\core\ue.yaml
kubectl --context minikube apply -f .\k8s\core\amf.yaml
kubectl --context minikube apply -f .\k8s\core\smf.yaml

# Two independent logical user-plane groups
kubectl --context minikube apply -f .\k8s\slice-a\upf-a.yaml
kubectl --context minikube apply -f .\k8s\slice-a\app-a.yaml
kubectl --context minikube apply -f .\k8s\slice-b\upf-b.yaml
kubectl --context minikube apply -f .\k8s\slice-b\app-b.yaml
```

```powershell
kubectl --context minikube -n core rollout status deploy/ue --timeout=120s
kubectl --context minikube -n core rollout status deploy/amf --timeout=120s
kubectl --context minikube -n core rollout status deploy/smf --timeout=120s
kubectl --context minikube -n slice-a rollout status deploy/upf-a --timeout=120s
kubectl --context minikube -n slice-a rollout status deploy/app-a --timeout=120s
kubectl --context minikube -n slice-b rollout status deploy/upf-b --timeout=120s
kubectl --context minikube -n slice-b rollout status deploy/app-b --timeout=120s

kubectl --context minikube get pods -A -o wide
kubectl --context minikube get svc -A
```

Look for seven lab Pods at `1/1` and `Running`. If asked how the pieces find each other, show UPF-A's config, Service and backing endpoint. The Service DNS name stays `upf-a.slice-a.svc.cluster.local` when the Pod changes.

```powershell
# Role-specific configuration
kubectl --context minikube -n slice-a get configmap upf-a-config -o yaml
# Deployment: replicas, Recreate strategy, container image and CPU limits
kubectl --context minikube -n slice-a describe deployment upf-a
# Environment variables inside the UPF container
kubectl --context minikube -n slice-a exec deploy/upf-a -- printenv ROLE
kubectl --context minikube -n slice-a exec deploy/upf-a -- printenv APP_URL
# Stable Service and its backing endpoints
kubectl --context minikube -n slice-a get service upf-a
kubectl --context minikube -n slice-a get endpointslice -l kubernetes.io/service-name=upf-a
```

## Connect to the UE

Terminal B. Leave this running. Local port is **8081** and the Service port is **8080**.

```powershell
kubectl --context minikube -n core port-forward --address 127.0.0.1 svc/ue 8081:8080
```

In terminal A, set the local port once for the rest of the demo. If I use a different local port, change it in both terminals.

```powershell
$labPort = 8081
$labUrl = "http://127.0.0.1:$labPort"
```

## Slice A - register, then send traffic

Watch for `registered: True`, a session ID and `upf-a`. SMF chooses the UPF, which stores the session in memory. AMF adds the registration flag. The UE endpoint returns HTTP 200. The UPF session endpoint returns HTTP 201 internally.

```powershell
$ueA = @{ ue_id = 'ue-001'; slice_id = 'slice-a' }
$regA = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
  -ContentType 'application/json' `
  -Headers @{ 'X-Request-ID' = 'demo-register-a' } `
  -Body ($ueA | ConvertTo-Json)
$regA | Format-List
```

Pass that same session ID to `/traffic`. Show `application: app-a`, `upf: upf-a` and the echoed payload.

```powershell
$trafficA = @{
  ue_id = 'ue-001'
  slice_id = 'slice-a'
  session_id = $regA.session_id
  payload = 'Hello Slice A from PowerShell'
  work_iterations = 0
}
$responseA = Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
  -ContentType 'application/json' `
  -Headers @{ 'X-Request-ID' = 'demo-traffic-a' } `
  -Body ($trafficA | ConvertTo-Json)
$responseA | Format-List
```

## Slice B - repeat on the second route

Show `upf-b` and `app-b`. This demonstrates separate routes through Kubernetes Services. Bandwidth isolation is outside the scope of this demo.

```powershell
$ueB = @{ ue_id = 'ue-002'; slice_id = 'slice-b' }
$regB = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
  -ContentType 'application/json' -Body ($ueB | ConvertTo-Json)
$regB | Format-List

$trafficB = @{
  ue_id = 'ue-002'; slice_id = 'slice-b'; session_id = $regB.session_id
  payload = 'Hello Slice B from PowerShell'; work_iterations = 0
}
$responseB = Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
  -ContentType 'application/json' -Body ($trafficB | ConvertTo-Json)
$responseB | Format-List
```

## Follow one request in the logs

Use the request ID to find the same HTTP operation at each hop. Point out the component, status and duration in the JSON logs. The session ID is reused across traffic requests.

```powershell
$rid = 'demo-register-a'
kubectl --context minikube -n core logs deploy/ue --tail=80 | Select-String -SimpleMatch $rid
kubectl --context minikube -n core logs deploy/amf --tail=80 | Select-String -SimpleMatch $rid
kubectl --context minikube -n core logs deploy/smf --tail=80 | Select-String -SimpleMatch $rid
kubectl --context minikube -n slice-a logs deploy/upf-a --tail=80 | Select-String -SimpleMatch $rid

$rid = 'demo-traffic-a'
kubectl --context minikube -n core logs deploy/ue --tail=80 | Select-String -SimpleMatch $rid
kubectl --context minikube -n slice-a logs deploy/upf-a --tail=80 | Select-String -SimpleMatch $rid
kubectl --context minikube -n slice-a logs deploy/app-a --tail=80 | Select-String -SimpleMatch $rid
```

## Check two rejected requests

Send `slice-c` for HTTP 400. The SMF accepts `slice-a` and `slice-b`. A UE ID like `ue-` is valid because the mock accepts IDs of 1 to 80 characters.

```powershell
try {
  $null = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
    -ContentType 'application/json' `
    -Body (@{ ue_id = 'ue-003'; slice_id = 'slice-c' } | ConvertTo-Json)
  throw 'Expected HTTP 400, but registration succeeded.'
} catch {
  if ([int]$_.Exception.Response.StatusCode -ne 400) { throw }
  Write-Host 'HTTP 400: unsupported slice rejected.'
}
```

Reuse the Slice A session with a different UE ID. Expect HTTP 404. This checks the emulator's session lookup.

```powershell
try {
  Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
    -ContentType 'application/json' `
    -Body (@{ ue_id = 'wrong-ue'; slice_id = 'slice-a'; session_id = $regA.session_id; payload = 'Not my session' } | ConvertTo-Json)
  throw 'Expected HTTP 404, but traffic succeeded.'
} catch {
  if ([int]$_.Exception.Response.StatusCode -ne 404) { throw }
  Write-Host 'HTTP 404: session rejected.'
}
```

## CPU limit change

Check the starting limit first. The intended demo starts at `250m`. If the previous demo left it at `500m`, restore the baseline before saving a session. In terminal C I can watch with `kubectl --context minikube -n slice-a get pods -w`.

```powershell
$preChange = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
  -ContentType 'application/json' `
  -Body (@{ ue_id = 'before-update'; slice_id = 'slice-a' } | ConvertTo-Json)
$oldUid = kubectl --context minikube -n slice-a get pod -l app.kubernetes.io/name=upf-a -o jsonpath='{.items[0].metadata.uid}'
Write-Host "Old UPF UID: $oldUid"
kubectl --context minikube -n slice-a get deploy upf-a -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}'
```

Change to `500m`. Point out the new Pod UID. The UPF uses the Recreate strategy, so its in-memory sessions disappear during replacement.

```powershell
kubectl --context minikube -n slice-a set resources deployment/upf-a -c emulator --limits=cpu=500m
kubectl --context minikube -n slice-a rollout status deployment/upf-a --timeout=120s
$newUid = kubectl --context minikube -n slice-a get pod -l app.kubernetes.io/name=upf-a -o jsonpath='{.items[0].metadata.uid}'
Write-Host "New UPF UID: $newUid"
kubectl --context minikube -n slice-a get deploy upf-a -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}'
```

Old session should return HTTP 404. A fresh session should carry traffic.

```powershell
try {
  Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
    -ContentType 'application/json' `
    -Body (@{ ue_id = 'before-update'; slice_id = 'slice-a'; session_id = $preChange.session_id; payload = 'Old session' } | ConvertTo-Json)
} catch {
  Write-Host "Expected old-session failure after Pod replacement: $($_.Exception.Message)"
}

$afterChange = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
  -ContentType 'application/json' `
  -Body (@{ ue_id = 'after-update'; slice_id = 'slice-a' } | ConvertTo-Json)
Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
  -ContentType 'application/json' `
  -Body (@{ ue_id = 'after-update'; slice_id = 'slice-a'; session_id = $afterChange.session_id; payload = 'Fresh session works' } | ConvertTo-Json)
```

Earlier automated run - 4 failed probes, 3.17 s from first failed probe to first successful probe on the replacement. The manual commands show replacement. The automated probes provide the timing estimate. CPU usage was unmeasured because Metrics Server was unavailable.

## Delete UPF-A and watch Kubernetes replace it

Save a session and note the Pod name. Delete that Pod. Wait for the new name and `1/1 Ready` before testing traffic.

```powershell
$beforeFailure = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
  -ContentType 'application/json' `
  -Body (@{ ue_id = 'before-failure'; slice_id = 'slice-a' } | ConvertTo-Json)
$oldPod = kubectl --context minikube -n slice-a get pod -l app.kubernetes.io/name=upf-a -o jsonpath='{.items[0].metadata.name}'
Write-Host "Deleting UPF Pod: $oldPod"
```

```powershell
kubectl --context minikube -n slice-a delete pod $oldPod --wait=false
kubectl --context minikube -n slice-a get pods -o wide
```

```powershell
kubectl --context minikube -n slice-a get pods -l app.kubernetes.io/name=upf-a -o wide
try {
  Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
    -ContentType 'application/json' `
    -Body (@{ ue_id = 'before-failure'; slice_id = 'slice-a'; session_id = $beforeFailure.session_id; payload = 'Old session' } | ConvertTo-Json)
} catch {
  Write-Host "Expected lost-session failure: $($_.Exception.Message)"
}
$newReg = Invoke-RestMethod -Method Post -Uri "$labUrl/register" `
  -ContentType 'application/json' `
  -Body (@{ ue_id = 'after-failure'; slice_id = 'slice-a' } | ConvertTo-Json)
Invoke-RestMethod -Method Post -Uri "$labUrl/traffic" `
  -ContentType 'application/json' `
  -Body (@{ ue_id = 'after-failure'; slice_id = 'slice-a'; session_id = $newReg.session_id; payload = 'Restored connectivity' } | ConvertTo-Json)
```

Point to the HTTP 404 for the old session and the successful response for the new one. Kubernetes restores the workload. The UE still has to register again. Earlier automated run - 3 failed probes, 2.90 s from first failed probe to first successful probe on the replacement.

## Load test, if time allows

Keep the port-forward up. Same 120 requests per scenario. Compare 2 and 12 concurrent workers. Registration is outside the timed portion.

```powershell
New-Item -ItemType Directory -Force .\results\manual | Out-Null
python .\scripts\traffic_generator.py --port $labPort --slice slice-a --requests 120 --concurrency 2 --work 0 --output results/manual/slice-a-c2.csv
python .\scripts\traffic_generator.py --port $labPort --slice slice-a --requests 120 --concurrency 12 --work 0 --output results/manual/slice-a-c12.csv
python .\scripts\traffic_generator.py --port $labPort --slice slice-b --requests 120 --concurrency 2 --work 0 --output results/manual/slice-b-c2.csv
python .\scripts\traffic_generator.py --port $labPort --slice slice-b --requests 120 --concurrency 12 --work 0 --output results/manual/slice-b-c12.csv
```

Earlier run - 480 successful requests. These numbers are a reference for discussion.

| Slice | Workers | Successful requests/s | p95 |
|---|---:|---:|---:|
| A | 2 | 71.17 | 41.17 ms |
| A | 12 | 80.88 | 216.36 ms |
| B | 2 | 75.64 | 36.00 ms |
| B | 12 | 55.55 | 336.65 ms |

