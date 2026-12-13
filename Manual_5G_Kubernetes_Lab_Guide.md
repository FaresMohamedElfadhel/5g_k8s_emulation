# 5G core lab - demo notes

`D:\5g_core_k8s` | PowerShell | single-node Minikube

## Sketch for the board

```text
Registration: UE -> AMF -> SMF -> UPF returns signed ticket
Upload:       UE -> UPF Service -> UPF checks ticket -> App-A counts bytes
Control:      Operator -> control API -> UPF Deployment
```

- `core` runs the simulated control functions and UE. `slice-a` holds the UPFs under a 1 CPU / 1 GiB quota. `apps` holds App-A, which still serves logical Slice A.
- Start with one UPF at 800m CPU and 512Mi. App-A has separate limits of 500m CPU and 768Mi. All of the Pods still share one Minikube node.
- Separate the UE population from the number of active uploads. Each UE registers once for one upload. The binary path uses async I/O so the UPF can keep many transfers in flight.
- Session tickets work across replicas. Each replica checks the same signing key.

## Bring up the lab

```powershell
minikube -p minikube start
python -m pip install -r requirements.txt
.\scripts\deploy.ps1
.\scripts\test-network.ps1
kubectl --context minikube get namespaces core slice-a apps
kubectl --context minikube -n apps get pods
kubectl --context minikube -n slice-a get deployment/app-a --ignore-not-found -o name
kubectl --context minikube -n slice-a describe quota upf-budget
```

Point to the JSON smoke trace first. App-A's log comes from `apps`. The old deployment lookup should be empty. The next command sends real binary data.

## Test the path with one UPF

```powershell
python scripts/upf-burst.py --ues 10 --concurrency 10 --size-mib 1 --burst --output results/demo-10
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/demo-100
python scripts/upf-burst.py --ues 1000 --concurrency 1000 --size-mib 1 --burst --output results/demo-1000
```

In `summary.json`, check registered UEs, upload attempts, confirmed admissions, successful uploads, and peak in-flight. App-A counts the received bytes. Use `uploads.csv` for per-request failures and the serving UPF. Keep the workload the same as concurrency rises. If errors start at the client or port-forward, mention that when interpreting the result.

## Split the same budget across two UPFs

Follow the PowerShell commands in [the README](README.md#compare-equal-budget-upf-configurations). Compare one replica at 1000m/512Mi with two replicas at 500m/256Mi each. Wait for Ready Pods and repeat the same arrival pattern and size. App-A keeps its independent allocation in both configurations.

With two replicas still at 500m, ask the control API for three. Expect HTTP 409. For a recovery demo, return to one replica and run:

```powershell
python scripts/experiment.py recovery --port 8081
```

Look for the replacement Pod and confirm that the original signed ticket still works.

## Before drawing conclusions

- Look at p95 and failures together. Successful-upload latency excludes failed uploads.
- Check the success throughput against the configured concurrency and start rate.
- Check metrics for the UPFs in `slice-a` and App-A in `apps`. Say utilization is unmeasured if the Metrics API returned an error.
- Check App-A's restart count and last termination reason on larger runs. App-A, the traffic generator, the UE tunnel, and the shared node can all limit throughput.
- Repeat each configuration before deciding which one handles the workload better.
