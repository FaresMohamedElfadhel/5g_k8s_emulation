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
- **Concurrency.** Normal uploads use asynchronous I/O throughout. The synthetic CPU process pool is specific to the optional JSON smoke route. Client concurrency is configured independently of total UEs. On each server, an optional in-flight guard, a byte cap, and a wall-clock deadline bound workload behavior.
- **Budget.** `slice-a` holds the UPF replicas and their 1 CPU / 1 GiB quota. UPF starts at 800m and 512Mi. App-A has separate limits of 500m and 768Mi. Changing UPF resource settings updates both requests and limits, and Recreate replaces Pods without needing surge capacity. The logical UPF namespace models a constrained allocation on a shared node. Pods can still contend for the same CPUs.
- **Control.** The bearer-protected control API in `core` reads the quota and checks the proposed replica count times each per-Pod limit. It patches the UPF Deployment. Kubernetes enforces the quota during Pod creation. Scaling is manual.
- **Measurement.** The client spools tickets to temporary disk storage, streams CSV results, and tracks latency with bounded buckets. Admission headers identify the serving UPF and report its in-flight count at admission. Missing responses leave admission unknown. Optional metrics sample `slice-a/upf-a` and `apps/app-a` independently.

This is an uplink-only HTTP emulator for a local lab. Actual 3GPP signaling, Open5GS, and optimization agents are outside its scope.
