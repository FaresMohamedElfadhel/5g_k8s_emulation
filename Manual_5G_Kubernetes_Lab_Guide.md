# 5G core lab - demo notes

`D:\5g_core_k8s` | PowerShell | single-node Minikube

## Sketch for the board

```text
Registration: UE -> AMF -> SMF -> UPF returns signed ticket
Upload:       UE -> UPF Service -> UPF checks ticket -> App-A counts bytes
Control:      Operator -> control API -> UPF Deployment
```

- `core` runs the simulated control functions and UE. `slice-a` holds the UPF pool and App-A under one quota.
- Start with one UPF at 800m CPU and 512Mi. App-A gets 200m and 256Mi. The quota is 1 CPU and 1 GiB.
- Separate the UE population from the number of active uploads. Each UE registers once for one upload. The binary path uses async I/O so the UPF can keep many transfers in flight.
- Session tickets work across replicas. Each replica checks the same signing key.

## Bring up the lab

```powershell
minikube -p minikube start
python -m pip install -r requirements.txt
.\scripts\deploy.ps1
.\scripts\test-network.ps1
kubectl --context minikube -n slice-a describe quota upf-budget
```

Point to the JSON smoke trace first. The next command sends real binary data.

## Find the single-UPF limit

```powershell
python scripts/upf-burst.py --ues 10 --concurrency 10 --size-mib 1 --burst --output results/demo-10
python scripts/upf-burst.py --ues 100 --concurrency 100 --size-mib 1 --burst --output results/demo-100
python scripts/upf-burst.py --ues 1000 --concurrency 1000 --size-mib 1 --burst --output results/demo-1000
```

In `summary.json`, check registered UEs, upload attempts, confirmed admissions, successful uploads, and peak in-flight. App-A counts the received bytes. Use `uploads.csv` for per-request failures and the serving UPF. Keep the workload the same as concurrency rises. If errors start at the client or port-forward, mention that when interpreting the result.

## Split the same budget across two UPFs

Follow the PowerShell commands in [the README](README.md#compare-equal-budget-upf-configurations). Change the UPF from one replica at 800m/512Mi to two at 400m/256Mi and wait for Ready Pods. Repeat a previous run at the same arrival pattern and size. App-A keeps its CPU and memory allocation in both configurations.

With two replicas still at 400m, ask the control API for three. Expect HTTP 409. For a recovery demo, return to one replica and run:

```powershell
python scripts/experiment.py recovery --port 8081
```

Look for the replacement Pod and confirm that the original signed ticket still works.

## Before drawing conclusions

- Look at p95 and failures together. Successful-upload latency excludes failed uploads.
- Check the success throughput against the configured concurrency and start rate.
- Check slice metrics for both UPF and App-A if the Metrics API returned samples. App-A and the UE tunnel can limit throughput too.
- Repeat each configuration before deciding which one handles the workload better.
