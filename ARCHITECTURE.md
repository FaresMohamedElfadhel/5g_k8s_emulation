# Architecture

```mermaid
flowchart LR
    Host[Local upload generator] -->|Port-forward| UE
    subgraph core
        UE[UE simulator] -->|Register| AMF
        AMF -->|Create session| SMF
        Control[Manual UPF control API]
    end
    subgraph slice-a
        Service[UPF Service] --> UPF[UPF replicas]
        Quota[1 CPU and 1 GiB ResourceQuota]
    end
    subgraph apps
        App[App-A]
    end
    SMF -->|Signed session| Service
    UE -->|Binary body stream| Service
    UPF -->|Binary body stream over Service DNS| App
    Control -->|Update replica count or Pod resources| UPF
```

- **Registration.** UE, AMF, and SMF exchange JSON. The UPF issues a signed one-hour ticket bound to the UE ID and slice. All UPF replicas share the signer's Secret. Existing tickets survive Pod replacement while the key stays the same.
- **Uplink.** The generator posts binary chunks with the UE, slice, and ticket headers. The UE simulator forwards the stream to the UPF Service. The selected UPF validates the ticket and streams the body to `http://app-a.apps.svc.cluster.local:8080`. App-A still serves logical `slice-a`. Backpressure from a downstream connection limits how quickly each proxy reads inbound chunks. App-A counts the bytes it receives, confirms the count, and discards the body.
- **Concurrency.** Normal uploads use asynchronous I/O throughout. The generator and each service reuse an HTTPX client. Each live proxy upload can hold incoming and outgoing connection state and transport buffers. The pool keeps up to 32 idle connections and lets active connections grow with load. The synthetic CPU process pool is specific to the optional JSON smoke route. Client concurrency is configured independently of total UEs. On each server, an optional in-flight guard, a byte cap, and a wall-clock deadline bound workload behavior.
- **Budget.** `slice-a` holds the UPF replicas and their 1 CPU / 1 GiB quota. UPF starts at 800m and 512Mi. App-A has separate limits of 500m and 768Mi. Changing UPF resource settings updates both requests and limits, and Recreate replaces Pods without needing surge capacity. The logical UPF namespace models a constrained allocation on a shared node. Pods can still contend for the same CPUs.
- **Control.** The bearer-protected control API in `core` reads the quota and checks the proposed replica count times each per-Pod limit. It patches the UPF Deployment. Kubernetes enforces the quota during Pod creation. Scaling is manual.
- **Measurement.** The client spools tickets to temporary disk storage, streams CSV results, and tracks latency with bounded buckets. Admission headers identify the serving UPF and report its in-flight count at admission. Missing responses leave admission unknown. Optional polling joins container usage with Pod status for `core/ue`, each `slice-a/upf-a` replica, and `apps/app-a`. The records keep source timestamps, sampling windows and restart evidence. The capacity runner takes cgroup counter snapshots around each end-to-end run to help identify throttling.
- **Comparison paths.** The Windows generator reaches the UE through a localhost port-forward. The in-cluster generator is a temporary Job in `core`. It registers through the UE Service and uses the resulting ticket to stream directly to the UPF Service. An optional in-cluster path uses the same Job and uploads through the UE Service for diagnosis. The run records client scheduling and HTTP time from its own process until App-A confirms the byte count. The Job has explicit resource limits and is outside the UPF quota. It can still contend for resources on the shared Minikube node.
- **Capacity study.** The first stage changes App-A's CPU limit with a fixed UPF and records each App-A rollout. The second stage holds the App-A limit fixed once the first stage demonstrates headroom, then changes UPF CPU through the control API. Both stages stream the same total payload and use timestamped service cgroup snapshots to measure throttling inside the upload phase.
- **Arrival and SLA study.** The primary path goes from a Job in `core` through the UE Service, UPF Service and App-A. A fixed-rate producer releases scheduled demands into a bounded client queue. Upload workers record dispatch and confirmed completion separately. SLA starts at the planned arrival and counts every planned demand. The direct path isolates the effect of UE forwarding, and the original closed-loop latency remains available for capacity experiments.
- **Concurrency study.** The arrival runner varies the client worker limit on both paths while keeping the offered schedule, payload and pending limit fixed for each comparison. Short pilots gate the repeated matrix. The evidence records completions and payload goodput inside the offered window as well as completions through drain.

This is an uplink-only HTTP emulator for a local lab. Actual 3GPP signaling, Open5GS, and optimization agents are outside its scope.
