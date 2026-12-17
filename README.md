# Kubernetes 5G Core Emulator

This is the version 2 single-slice uplink lab. The simulated UE, AMF, SMF, and manual UPF control API run in `core`. The UPF Service and replicas run in `slice-a` under a **1 CPU and 1 GiB** quota. App-A runs in `apps` with its own resource settings and still serves logical `slice-a`. The lab streams binary uploads over HTTP and keeps the JSON route for smoke tests.

| Workload | Namespace | CPU request / limit | Memory request / limit |
|---|---|---:|---:|
| UPF-A (one Pod by default) | `slice-a` | 800m / 800m | 512Mi / 512Mi |
| App-A | `apps` | 250m / 500m | 256Mi / 768Mi |

ResourceQuota checks declared limits for admission. App-A's limits are outside the UPF budget. The namespace is an experimental approximation of a resource-constrained UPF slice. The Pods share the Minikube node and can still contend for CPU and other resources. Actual CPU and memory measurements come from Metrics Server when available. [Kubernetes ResourceQuota](https://kubernetes.io/docs/concepts/policy/resource-quotas/)

## Deploy and verify

Open PowerShell in the repository root with Docker Desktop running. Use Python 3.11 or newer for the client. The scripts use the existing `minikube` profile.

```powershell
minikube -p minikube start
python -m pip install -r requirements.txt
.\scripts\deploy.ps1
.\scripts\test-network.ps1
kubectl --context minikube get namespaces core slice-a apps
kubectl --context minikube -n slice-a get pods,services
kubectl --context minikube -n apps get pods,services
kubectl --context minikube -n slice-a get deployment/app-a service/app-a configmap/app-a-config --ignore-not-found -o name
kubectl --context minikube -n slice-a describe quota upf-budget
```

The deploy script builds one local image and initializes missing Secrets. When upgrading an existing lab, it waits for the updated workloads, then removes the old labeled `deployment/app-a`, `service/app-a`, and `configmap/app-a-config` from `slice-a`. The old App-A lookup above should print nothing. The UPF rollout can interrupt in-flight requests. Existing unexpired tickets retain the same signing key. Apply the manifests again through the deploy script to restore the default allocation.

## Run binary upload experiments

`upf-burst.py` opens and closes the UE port-forward. It polls container metrics and Pod status for the UE in `core`, each UPF in `slice-a`, and App-A in `apps`. Give each run its own output directory.

```powershell
python scripts/upf-burst.py --ues 10 --concurrency 10 --size-mib 1 --burst --output results/one-upf-10
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/one-upf-100
python scripts/upf-burst.py --ues 1000 --concurrency 100 --size-mib 1 --burst --output results/one-upf-1000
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
kubectl --context minikube -n apps set env deployment/app-a UPLOAD_MAX_ACTIVE=300
kubectl --context minikube -n apps rollout status deployment/app-a
# Remove the cap after the guarded run
kubectl --context minikube -n apps set env deployment/app-a UPLOAD_MAX_ACTIVE-
```

### Read the results

- `summary.json` separates registration and upload timing. It includes attempted uploads, confirmed UPF admissions, HTTP completions, successful uploads and bytes, failure counts, throughput, and average/p50/p95/p99 successful-upload latency. Percentiles are upper estimates from 1 ms or roughly 1% buckets.
- `uploads.csv` records each upload attempt, response status, elapsed time, observed UPF Pod, confirmed bytes, and failure details. `registration-errors.csv` records setup or ticket refresh failures. A client timeout or connection loss can hide an UPF admission, so the summary reports unknown admissions separately.
- Peak client in-flight counts include connection setup. Per-Pod peaks are lower bounds from UPF admission snapshots on returned responses. Neither measures CPU parallelism. Successful throughput measures app-confirmed bytes over the upload phase, including pacing, tunnel overhead, and drain time. Expiring tickets are refreshed as needed. Refresh time is outside individual upload latency and can extend the phase.
- `pod-metrics.txt` reports CPU and memory samples or the Metrics API error. `pod-metrics.csv` records per-container usage in millicores and MiB, requests and limits, Pod UID, readiness, restart count, last termination, and the Metrics API timestamp and window. The `before`, `upload`, and `after` rows use elapsed seconds from experiment start.
- `summary.json` retains its traffic fields and `metrics_samples` counters. The `resource_monitoring` section reports upload-poll peaks, counts of available and unavailable namespace polls, per-Pod peaks and distinct sample timestamps, and observed restarts and OOM terminations. Component peaks sum the containers in a complete poll. A polled value may be cached from an earlier window. The upload bounds in the summary are Unix UTC seconds and let you compare the actual source timestamp with the upload phase. Metrics Server CPU values average a window and memory is a working-set sample. [Kubernetes resource metrics pipeline](https://kubernetes.io/docs/tasks/debug/debug-cluster/resource-metrics-pipeline/)
- `pod-status.json` and `pod-events.json` preserve Kubernetes status and retained events for observed Pods even when usage metrics are unavailable. Events can predate the run. Check timestamps and Pod UIDs when attributing a failure. The generator, port-forward, UE, UPFs, App-A, and the shared node all contribute to end-to-end results.

```powershell
kubectl --context minikube -n apps describe pods -l app.kubernetes.io/name=app-a
kubectl --context minikube -n core describe pods -l app.kubernetes.io/name=ue
```

## Compare equal-budget UPF configurations

### Run the repeatable matrix

Check that Metrics Server returns real measurements in each namespace before running the benchmark. The runner continues collecting Pod status and events if usage metrics are unavailable.

```powershell
minikube -p minikube addons enable metrics-server
kubectl --context minikube -n kube-system rollout status deployment/metrics-server --timeout=180s
```

To match the benchmark's 15-second collection interval, update the Minikube addon's metric resolution before checking for samples.

```powershell
$metrics = kubectl --context minikube -n kube-system get deployment metrics-server -o json | ConvertFrom-Json
$metricsArgs = [string[]]$metrics.spec.template.spec.containers[0].args
$index = [Array]::FindIndex($metricsArgs, [Predicate[string]]{ param($arg) $arg -like '--metric-resolution=*' })
if ($index -ge 0 -and $metricsArgs[$index] -ne '--metric-resolution=15s') {
    $patch = '[{"op":"replace","path":"/spec/template/spec/containers/0/args/' + $index + '","value":"--metric-resolution=15s"}]'
    New-Item -ItemType Directory -Path results -Force | Out-Null
    $patchFile = Join-Path (Get-Location) 'results/metrics-resolution-patch.json'
    [IO.File]::WriteAllText($patchFile, $patch)
    kubectl --context minikube -n kube-system patch deployment metrics-server --type=json --patch-file $patchFile
    kubectl --context minikube -n kube-system rollout status deployment/metrics-server --timeout=120s
}
kubectl --context minikube -n core top pods --containers
kubectl --context minikube -n slice-a top pods --containers
kubectl --context minikube -n apps top pods --containers
python scripts/upf-capacity.py --context minikube --repeats 3 --output results/capacity-run
```

The matrix runs 10 UEs at concurrency 10 with 64 KiB each, then 100 at 25 and 100, followed by 1,000 at 100 and 200, each with 1 MiB. The runner explicitly configures each UPF allocation through the authenticated API, checks the real Pod limits and readiness, alternates configuration order by workload, and waits between runs. It polls once a second. The Metrics Server scrape interval controls how often values update. The benchmark used `--metric-resolution=15s`.

`capacity-index.json` records each run, including failures and any stop reason. `configuration.json` records the live Pod allocations and captures `cpu.stat` before and after each run when available. Compare throttling counters only when the container identity is unchanged. The counters span setup, upload, and evidence collection. Pod instability stops escalation. A failed trial without a restart can be repeated at the same settings, with all attempts kept. The runner restores the original UPF allocation on exit.

### Compare Windows and in-cluster uploads

```powershell
. .\.venv\Scripts\Activate.ps1
.\scripts\compare-upload-paths.ps1 -Paths windows,direct -Repeats 3 -Output results/upload-path-comparison
```

The PowerShell script checks the existing lab, builds and loads a local generator image, and runs the same five workloads at both equal-budget UPF allocations. The Windows path keeps the UE port-forward. The direct path creates a Job in `core`. The Job registers through the UE Service and streams binary uploads to `http://upf-a.slice-a.svc.cluster.local:8080/forward-upload`. Registration is outside the timed upload phase in both paths. The runner alternates the order of client paths and creates a fresh artifact directory for each attempt.

The Job requests **500m CPU / 256Mi memory** and has limits of **3 CPU / 1Gi memory**. It uses the project image and the same Python generator as Windows. Its files stay in the container until the runner copies them and deletes that specific Job. `job.log`, `job-manifest.json`, and `job-evidence.json` record the exit marker, configuration, status, and cleanup. The Job uses the shared Minikube node and sits outside the UPF quota.

```powershell
# One direct smoke run at the single-UPF allocation
.\scripts\compare-upload-paths.ps1 -Paths direct -Workloads smoke -Configurations one -Repeats 1 -Output results/direct-smoke

# Optional diagnostic, using the same in-cluster client through the UE upload endpoint
.\scripts\compare-upload-paths.ps1 -Paths via-ue -Workloads D -Repeats 3 -Output results/cluster-via-ue

# Longer direct saturation check after the regular matrix is stable
.\scripts\compare-upload-paths.ps1 -Paths direct -Workloads S -Repeats 1 -Output results/direct-sustained
```

Use `-Image <tag>` to reuse a generator image already loaded into Minikube. Workload S uses 3,000 UEs, at most 100 concurrent uploads, and 2 MiB per upload. It is opt-in so the regular matrix stays bounded. The equivalent Python runner accepts repeated `--path`, `--workload`, and `--configuration` options.

To run a custom in-cluster workload at the current UPF allocation, pass the shared generator flags after `--`. Use an image already loaded into the profile. Use `--burst` in place of `--rate` to release the first wave together.

```powershell
python .\scripts\cluster_generator.py --context minikube --image '5g-core-emulator:generator-local' `
  --path direct --output results/direct-custom -- --ues 50 --concurrency 10 --size-mib 1 --rate 5
```

Both paths keep the same request/result fields and add the registration and upload URLs plus the UTC upload boundaries. The in-cluster run also captures the generator Pod in `pod-metrics.csv`. For that path, collector phase `job` includes registration and result collection. The separate `upload_window_usage` summary uses Metrics API source timestamps that end inside the upload window. Averages can include earlier work within the sample window. For short Jobs, the Metrics API may still be waiting for its first sample.

`client-usage.csv` and `summary.json` also record generator-side CPU samples approximately every 250 ms. Peak CPU uses intervals of at least 150 ms. A shorter run reports its whole-upload CPU average, since a brief trailing sample can magnify counter and timing granularity. The Windows samples are process CPU and exclude the port-forward. The Job samples use container cgroup CPU, sampled memory, and throttling counters. The CPU counters support the comparison even when Metrics Server misses a short run. Compare the mean successful throughput for the direct and Windows paths at each matching workload and UPF allocation. The two paths have different client environments.

### Isolate App-A and measure UPF CPU sensitivity

Use an existing Minikube lab. Run the stages in order. Each run streams a 2 MiB upload from each of 3,000 UEs directly to the UPF Service after registration through the UE.

```powershell
. .\.venv\Scripts\Activate.ps1
.\scripts\compare-upload-paths.ps1 -Stage app -Repeats 3 -Output results/app-cpu-study
.\scripts\compare-upload-paths.ps1 -Stage upf -Repeats 3 -Output results/upf-cpu-study `
  -HeadroomIndex results/app-cpu-study/study-index.json
```

Stage 1 alternates App-A limits of 250m, 500m, and 1000m at 100 active uploads. It keeps App-A's CPU request and memory settings and uses one 1000m / 512Mi UPF. The runner records App-A's old and new Pod identities and waits for readiness and settling before starting traffic. Stage 2 uses the same generator image and fixes App-A at a measured headroom allocation. It tests one UPF at 250m, 500m, 750m, and 1000m across active concurrency levels 25, 50, 100, and 200, reversing both orders on even repetitions. The starting App-A and UPF allocations are restored after either stage.

Stage 2 requires an App-A allocation whose successful repeats all had at least 90% cgroup coverage of the upload window, at most 80% mean CPU and sampled memory relative to their limits, and at most 2% of periods throttled. The generator must also show CPU and memory reserve and at most 2% throttled periods. The runner selects the highest tested App-A allocation that met those checks. Each Stage 2 trial records headroom again because its traffic may exercise a different operating point.

The per-run `cgroup-*.jsonl` files preserve the half-second App-A and UPF snapshots. `upload-window.json` reports deltas between samples inside the upload phase and records the measured coverage. It also records successful bytes, failures, UPF admissions, and nearest-rank latency from `uploads.csv`. `pod-metrics.csv` and `node-metrics.jsonl` preserve Metrics API source times and windows. The study index includes individual attempts, successful-run means and sample standard deviations, App-A rollouts, and restoration status. The UPF, App-A, and generator still share the Minikube node.

Use `-RetryIndex` with a restored study's `study-index.json` and a fresh output directory to fill missing successful repeats. After UPF instability, use `-MaxConcurrency` below the recorded unstable level. The runner keeps the original attempts in their original directory and carries forward successful trials at the selected concurrency levels.

### Measure UE arrival and SLA latency

The arrival study runs the generator in a temporary `core` Job. The primary upload route goes through the UE Service. The direct route bypasses UE forwarding for diagnosis. Both register through UE, AMF, SMF, and UPF before the timed phase. This lab emulates parts of a 5G core with HTTP. Generator placement changes the client path and shared resources. The radio access network and full 3GPP protocol stack are outside the model.

```powershell
. .\.venv\Scripts\Activate.ps1
.\scripts\compare-upload-paths.ps1 -Stage arrival -Paths via-ue,direct `
  -ArrivalCpu 500,1000 -ArrivalRates 50,75,95 -ArrivalDuration 60 `
  -ArrivalSizeMiB 2 -ArrivalConcurrency 25 -ArrivalPending 2048 -ArrivalTimeout 30 `
  -SlaMs 2000 -Repeats 3 -Output results/arrival-sla-comparison
```

The script offers the rates in ascending order, alternates the path and CPU order across repeats, and restores App-A and the UPF on exit. During the study it holds App-A at 1000m / 768Mi and UPF memory at 512Mi. It saves an `arrival-index.json` with individual results and group statistics. A Pod restart, OOM kill, client resource error or pending-queue overflow stops escalation and preserves the evidence. Active-slot and pending-limit flags show when the client dispatch cap can affect demand latency. App-A throttling is flagged independently.

For a custom in-cluster run, pass `--mode arrival --rate 40 --duration 60 --concurrency 25 --max-pending 256 --sla-ms 2000` after the generator's `--` separator. The shared generator also accepts these flags over the Windows port-forward. It registers one distinct UE per planned demand. If `--ues` is supplied, it must cover that demand count. Existing closed-loop runs keep their launch behavior and CSV headers. In closed-loop mode, `--rate` is a dispatch cap and historical `latency_ms` is the upload operation from dispatch.

Arrival-mode demands have fixed offsets `i / rate` in `[0, duration)`, independent of earlier responses. The monotonic clock records when the producer handles each demand, when a worker starts the HTTP upload, and when a successful response is validated.

| Field | Boundary |
|---|---|
| `scheduling_delay_ms` | Planned arrival to actual scheduling by the client. |
| `queue_wait_ms` | Planned arrival to HTTP dispatch. This includes scheduling delay and any pending client wait. |
| `latency_ms` and `upload_latency_ms` | Dispatch to validated upload success in arrival mode. |
| `demand_to_completion_ms` | Planned arrival to validated success. |
| `outcome_offset_ms` | When the client recorded the outcome, including rejection, timeout, or a local drop. |

The example SLA is satisfied by a validated success at or before its planned arrival plus 2,000 ms. A late success, upload error, missing ticket or queue drop counts against the denominator of all planned demands. Unsuccessful rows keep their observed outcome and leave completion latency blank. A bounded FIFO stores pending demand metadata, and the active workers stream chunks with backpressure. The queue depth and active count at each arrival are in the CSV. The summary gives actual arrival, dispatch and completion rates inside the offered window and goodput across the entire window plus drain. Timing distributions use bounded histograms in the generator. The study index calculates exact nearest-rank percentiles from the CSV. UPF admission peaks come from UPF response headers. The client queue is measured before dispatch.

### Compare active upload limits

```powershell
.\scripts\compare-upload-paths.ps1 -Stage concurrency -Paths via-ue,direct `
  -ArrivalCpu 500,1000 -ArrivalRates 75,95 -ArrivalConcurrency 25,50,100 `
  -PilotDuration 12 -ArrivalDuration 60 -ArrivalSizeMiB 2 -ArrivalPending 2048 `
  -ArrivalTimeout 30 -SlaMs 2000 -Repeats 3 -Output results/concurrency-sensitivity
```

The runner first tries short pilots at 1000m, beginning with the lowest cap and offered rate. It then checks the 500m allocation in the same order. When monitoring detects a restart or OOM kill, the runner interrupts the generator, collects its results, and stops escalation. A client resource error also stops escalation. A pilot must complete without overflowing its queue before the repeated matrix begins. In a full trial, the bounded queue records overflow as a service outcome and includes each drop in the SLA denominator. The runner alternates CPU, client-cap and path order across repetitions, records incomplete attempts, and retries collection failures once at their original settings. App-A stays at 1000m / 768Mi and each trial uses one UPF with 512Mi. The runner restores both deployments after the study.

`concurrency-index.json` distinguishes pilots from the full matrix. `comparison.csv` contains matched means and sample standard deviations. `comparison.json` also contains per-run outcomes, service and generator resource measurements, and deltas from the preceding active-upload cap for the same path, CPU limit and arrival rate. Successful bytes inside the offered interval are counted separately from bytes confirmed after the queue drains. Throttled-period ratios describe how often a quota period throttled. Use `-RetryIndex` with a restored concurrency index and a fresh result directory to fill missing measurements. After an unstable configuration, the selected comparison must use lower caps for the affected path and CPU allocation.

### Run a manual comparison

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
Invoke-RestMethod "$api/upfs" -Method Patch -Headers $headers -ContentType application/json -Body '{"replicas":1,"cpu_m":1000,"memory_mib":512}'
kubectl --context minikube -n slice-a rollout status deployment/upf-a --timeout=180s
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/one-1000m

Invoke-RestMethod "$api/upfs" -Method Patch -Headers $headers -ContentType application/json -Body '{"replicas":2,"cpu_m":500,"memory_mib":256}'
kubectl --context minikube -n slice-a rollout status deployment/upf-a --timeout=180s
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/two-500m

# Expect HTTP 409 with two 500m UPFs already using the quota
Invoke-RestMethod "$api/upfs" -Method Patch -Headers $headers -ContentType application/json -Body '{"replicas":3}'
```

Stop a persistent UE tunnel on port 8081 before using the wrapper, or supply a different `--port`. Both configurations allocate 1000m CPU and 512Mi to the UPF tier. App-A keeps its own allocation in both runs. Repeat with identical sizes, arrival rates, and UE counts. Recreate replaces Pods when resource settings change, so wait for readiness before starting a run.

`PATCH /upfs` accepts replica count, per-Pod CPU (`cpu_m`), and per-Pod memory (`memory_mib`). Omitted fields keep their current values. The controller compares replicas times each per-Pod limit with the UPF quota. Kubernetes also enforces quota on Pod creation. The control API patches the UPF Deployment and reads the quota.

## Cleanup

```powershell
.\scripts\cleanup.ps1 -WhatIf
.\scripts\cleanup.ps1
```

Cleanup removes labeled emulator resources in the active namespaces and preserves the namespaces, Secrets, and local result files. See [architecture](ARCHITECTURE.md) and the [manual walkthrough](Manual_5G_Kubernetes_Lab_Guide.md).
