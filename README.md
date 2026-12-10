# Kubernetes 5G Core Emulator

This is the version 2 single-slice uplink lab. The simulated UE, AMF, SMF, and manual UPF control API run in `core`. The UPF Service, UPF replicas, and App-A share a **1 CPU and 1 GiB** declared resource budget in `slice-a`. There is one UPF by default. The lab streams binary uploads over HTTP and keeps the JSON route for smoke tests.

| Slice workload | Replicas at deploy | CPU request and limit per Pod | Memory request and limit per Pod |
|---|---:|---:|---:|
| UPF-A | 1 | 800m | 512Mi |
| App-A | 1 | 200m | 256Mi |

ResourceQuota checks the sum of declared limits. Equal requests and limits also keep the requested CPU and memory constant when comparing one large UPF with two smaller UPFs. The quota is admission accounting. Actual CPU and memory measurements come from Metrics Server when available. [Kubernetes ResourceQuota](https://kubernetes.io/docs/concepts/policy/resource-quotas/)

## Deploy and verify

Open PowerShell in the repository root with Docker Desktop running. Use Python 3.11 or newer for the client. The scripts use the existing `minikube` profile.

```powershell
minikube -p minikube start
python -m pip install -r requirements.txt
.\scripts\deploy.ps1
.\scripts\test-network.ps1
kubectl --context minikube -n slice-a describe quota upf-budget
```

The deploy script builds one local image and creates the two required Secrets on first deployment. Apply it again to restore the manifest allocation. Older lab workloads in other namespaces are outside this configuration. If a previous `upfs` deployment issued a ticket, register again after moving to `slice-a` because the current deployment uses a Secret in the slice namespace.

## Run binary upload experiments

`upf-burst.py` opens and closes the UE port-forward and samples slice Pods with `kubectl top`. Give each run its own output directory.

```powershell
python scripts/upf-burst.py --ues 10 --concurrency 10 --size-mib 1 --burst --output results/one-upf-10
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/one-upf-100
python scripts/upf-burst.py --ues 1000 --concurrency 1000 --size-mib 1 --burst --output results/one-upf-1000
python scripts/upf-burst.py --ues 10000 --concurrency 100 --size-mib 1 --output results/one-upf-10000-ues
```

For a persistent tunnel, leave this command running in a separate PowerShell window.

```powershell
kubectl --context minikube -n core port-forward --address 127.0.0.1 svc/ue 8081:8080
```

Then use the generator directly.

```powershell
python scripts/traffic_generator.py --ues 100 --concurrency 100 --size-mib 5 --burst --output results/five-mib
python scripts/traffic_generator.py --ues 3 --burst --size-mib 1 --size-mib 5 --size-mib 10 --output results/mixed-sizes
python scripts/traffic_generator.py --ues 10000 --concurrency 200 --size-mib 1 --rate 50 --duration 60 --chunk-size 65536 --context minikube --output results/rate-limited
python scripts/traffic_generator.py --ues 1000000 --concurrency 10000 --size-mib 1 --output results/million-ues
```

- `--ues` sets the total distinct IDs. Registration uses a separate worker count, `--registration-concurrency` (default 32). Successful tickets are spooled to a temporary disk file.
- `--concurrency` sets the maximum number of active upload coroutines. By default the generator keeps up to 100 active. `--burst` releases the first wave together and defaults to the full UE population if you omit `--concurrency`. A client-side release is subject to OS scheduling, socket availability, and the tunnel.
- `--size-mib` or `--size-bytes` sets bytes per UE. Repeat `--size-mib` to cycle through several sizes. `--chunk-size` sets the chunk size in bytes. App-A counts each request's actual bytes and discards the body.
- `--rate` paces starts per second. `--duration` limits the launch window after setup, then allows in-flight uploads to finish or time out. The summary counts requests that were never started. `--timeout` sets the total client deadline per upload. Registration has its own `--registration-timeout`.
- The generator uses one coroutine per active slot. It streams result rows to disk and keeps a bounded latency histogram. A million 1 MiB uploads represent about **977 GiB of application data** if all run to completion. The connection limit, elapsed time, and achievable throughput depend on the Windows client, tunnel, node, and Pods.

The optional server environment variables are `UPLOAD_MAX_BYTES` (default 1 GiB per request), `UPLOAD_TIMEOUT_SECONDS` (default 120 per hop), and `UPLOAD_MAX_ACTIVE` (default 0, which disables the admission cap). Configure them on the UE, UPF, or App-A Deployment to test how a guard affects the result. A nonzero admission cap responds with HTTP 503 when full. The binary path uses asynchronous HTTP streaming independently of the synthetic CPU workers. [HTTPX async streaming](https://www.python-httpx.org/async/#streaming-requests)

To test with an App-A admission cap, set it before the run and repeat both configurations with the same setting.

```powershell
kubectl --context minikube -n slice-a set env deployment/app-a UPLOAD_MAX_ACTIVE=300
kubectl --context minikube -n slice-a rollout status deployment/app-a
# Remove the cap after the guarded run
kubectl --context minikube -n slice-a set env deployment/app-a UPLOAD_MAX_ACTIVE-
```

### Read the results

- `summary.json` separates registration and upload timing. It includes attempted uploads, confirmed UPF admissions, HTTP completions, successful uploads and bytes, failure counts, throughput, and average/p50/p95/p99 successful-upload latency. Percentiles are upper estimates from 1 ms or roughly 1% buckets.
- `uploads.csv` records each upload attempt, response status, elapsed time, observed UPF Pod, confirmed bytes, and failure details. `registration-errors.csv` records setup or ticket refresh failures. A client timeout or connection loss can hide an UPF admission, so the summary reports unknown admissions separately.
- Peak client in-flight counts include connection setup. Per-Pod peaks are lower bounds from UPF admission snapshots on returned responses. Neither measures CPU parallelism. Successful throughput measures app-confirmed bytes over the upload phase, including pacing, tunnel overhead, and drain time. Expiring tickets are refreshed as needed. Refresh time is outside individual upload latency and can extend the phase.
- `pod-metrics.txt` contains CPU and memory samples, or the Metrics API error. A short run can finish between samples. File-descriptor, socket, tunnel, or client event-loop bottlenecks can limit a run before the UPF reaches capacity.

## Compare equal-budget UPF configurations

Open a second tunnel for the control API.

```powershell
kubectl --context minikube -n core port-forward --address 127.0.0.1 svc/upf-control 8082:8080
```

In your experiment shell:

```powershell
$api = 'http://127.0.0.1:8082'
$encoded = kubectl --context minikube -n core get secret upf-control-key -o jsonpath='{.data.key}'
$key = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($encoded))
$headers = @{ Authorization = "Bearer $key" }

Invoke-RestMethod "$api/upfs" -Headers $headers
Invoke-RestMethod "$api/upfs" -Method Patch -Headers $headers -ContentType application/json -Body '{"replicas":1,"cpu_m":800,"memory_mib":512}'
kubectl --context minikube -n slice-a rollout status deployment/upf-a --timeout=180s
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/one-800m

Invoke-RestMethod "$api/upfs" -Method Patch -Headers $headers -ContentType application/json -Body '{"replicas":2,"cpu_m":400,"memory_mib":256}'
kubectl --context minikube -n slice-a rollout status deployment/upf-a --timeout=180s
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/two-400m
```

Stop a persistent UE tunnel on port 8081 before using the wrapper, or supply a different `--port`. Both configurations allocate 800m CPU and 512Mi to the UPF tier and leave 200m CPU and 256Mi for App-A. Repeat with identical sizes, arrival rates, and UE counts. Recreate replaces Pods when resource settings change, so wait for readiness before starting a run.

`PATCH /upfs` accepts replica count, per-Pod CPU (`cpu_m`), and per-Pod memory (`memory_mib`). Omitted fields are preserved. At `400m` per UPF, a patch with `{"replicas":3}` returns **HTTP 409** because 3 * 400m + 200m exceeds the fixed slice CPU budget. Kubernetes also enforces quota on Pod creation. The control API executes explicit decisions, and it has read-only access to the quota.

## Cleanup

```powershell
.\scripts\cleanup.ps1 -WhatIf
.\scripts\cleanup.ps1
```

Cleanup removes labeled emulator resources in the active namespaces and preserves the namespaces, Secrets, and local result files. See [architecture](ARCHITECTURE.md) and the [manual walkthrough](Manual_5G_Kubernetes_Lab_Guide.md).
