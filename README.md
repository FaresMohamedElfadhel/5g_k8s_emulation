# Kubernetes 5G Core Emulator

A local PhD lab for experimenting with deployment, routing, resource limits, and recovery. Seven FastAPI instances share one locally built image. They emulate roles and interactions over HTTP/JSON. NAS, PFCP, GTP-U, other 3GPP signaling, and Open5GS are outside this phase.

## A. Deploy in Minikube

Use PowerShell from this directory. The existing Minikube profile must be running and Docker Desktop must use Linux containers. The initial build needs access to the Python base image and PyPI. The lab image stays local.

```powershell
python --version
docker version
minikube status
kubectl --context minikube cluster-info
kubectl --context minikube get nodes
Get-Command helm -ErrorAction SilentlyContinue
kubectl --context minikube get apiservice v1beta1.metrics.k8s.io
.\scripts\deploy.ps1
kubectl --context minikube get pods -A -o wide
kubectl --context minikube get svc -A
```

Deployment builds a fresh image tag, loads it into the selected profile, and waits for all seven Deployments. Use `-Profile <name>` for another Minikube profile. Deployment refuses to take over pre-existing namespaces without the lab label. Helm and Metrics Server are optional.

## B and C. Register a UE and send traffic

The automated network check manages a temporary localhost port-forward. It checks both routes and verifies the correlated component logs in `results/network.json`.

```powershell
.\scripts\test-network.ps1
```

For a manual demonstration, keep this command running in a separate PowerShell window.

```powershell
kubectl --context minikube -n core port-forward --address 127.0.0.1 svc/ue 8080:8080
```

In your demo shell, register and send one payload per slice.

```powershell
foreach ($slice in 'slice-a', 'slice-b') {
    $ue = @{ ue_id = 'ue-001'; slice_id = $slice }
    $session = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8080/register `
        -ContentType application/json -Body ($ue | ConvertTo-Json)
    $session
    $body = $ue + @{ session_id = $session.session_id; payload = "Hello $slice" }
    Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8080/traffic `
        -ContentType application/json -Body ($body | ConvertTo-Json)
}
kubectl --context minikube -n core logs deploy/smf --tail=10
kubectl --context minikube -n slice-a logs deploy/upf-a --tail=10
kubectl --context minikube -n slice-a logs deploy/app-a --tail=10
```

Registration and traffic each receive their own request ID. Each hop of a request logs that same ID. The response identifies the UPF, application, and serving Pods.

## D. Change the UPF-A CPU limit

Stop the manual port-forward first, or pass an unused port to the script. The default manifest configures a 100m CPU request, 250m CPU limit, 48Mi memory request, and 128Mi memory limit for each UPF.

```powershell
.\scripts\change-resources.ps1 -Millicores 500
kubectl --context minikube -n slice-a get deployment upf-a -o yaml
kubectl --context minikube -n slice-a top pod -l app.kubernetes.io/name=upf-a
```

The operation changes the Pod template and the UPF Deployment replaces its Pod. The script records pre/post resources and Pod UIDs, samples registration plus traffic during the change, then verifies a fresh session and tests the old session. The CSV records successful and failed probes. The interval from the first failed probe to the first successful probe on the replacement is a sampled interruption estimate. Probe cadence, timeouts, and control-plane timing affect that estimate. If no probe fails, an outage shorter than the sampling interval may still occur. Use a different CPU limit for a repeat experiment, or reapply the deployment to restore the manifest value. [Kubernetes Deployments](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)

With Metrics Server available, run a controlled CPU workload while sampling `kubectl top pod` in another shell. Start the manual port-forward first.

```powershell
python scripts/traffic_generator.py --slice slice-a --requests 180 --concurrency 4 --work 250000 --output results/upf-a-cpu-work.csv
```

The work count is bounded per request. CPU cap changes alone establish no performance result. To compare caps, repeat a fixed workload at each cap with the same settings and record the conditions and variation across runs.

## E. Delete and observe a UPF-A Pod

```powershell
python scripts/experiment.py recovery
```

The experiment deletes the labeled UPF-A Pod and verifies a distinct Ready replacement UID, fresh application traffic, and HTTP 404 for a session created before deletion. Sessions are held in the serving UPF process and are lost at replacement. Clients must register again. The recovery demonstrated here is Kubernetes workload recovery.

## F. Compare request loads

```powershell
python scripts/experiment.py load
```

This runs 120 requests per scenario at concurrency 2 and 12 for each slice. It writes one CSV per scenario and `results/load-comparison.json` with successes, failures, successful throughput, and nearest-rank p50 and p95 latencies. Reported latency includes the local port-forward, UE gateway, UPF, and app. It excludes registration. The generator uses a bounded closed-loop workload and accepts only a loopback port.

For a standalone run, start the manual port-forward and run:

```powershell
python scripts/traffic_generator.py --slice slice-b --requests 120 --concurrency 6 --output results/custom.csv
```

Automated demos accept `--context`, `--port`, and `--output` when called through `scripts/experiment.py`. Keep a separate output directory per run to preserve evidence.

## Changelog

Run one of these commands from the repository root to append a version and message to `CHANGELOG.md`.

```powershell
python scripts/update-changelog.py -M 'Introduce a breaking change'
python scripts/update-changelog.py -m 'Add a feature'
python scripts/update-changelog.py -p 'Fix a bug'
```

Use `-M` for a major bump, `-m` for a minor bump, or `-p` for a patch bump. A major bump resets minor and patch to zero. A minor bump resets patch to zero.

## Cleanup

```powershell
.\scripts\cleanup.ps1 -WhatIf
.\scripts\cleanup.ps1
```

Cleanup targets labeled emulator Deployments, Services, and ConfigMaps in the lab namespaces. It preserves namespaces, the cluster, and unrelated resources. Built images remain available locally. [Minikube image commands](https://minikube.sigs.k8s.io/docs/commands/image/)

See [Architecture](ARCHITECTURE.md) for the topology and model assumptions.
