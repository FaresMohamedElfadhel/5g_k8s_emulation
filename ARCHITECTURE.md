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
        UPF -->|Binary body stream| App[App-A]
        Quota[1 CPU and 1 GiB ResourceQuota]
    end
    SMF -->|Signed session| Service
    UE -->|Binary body stream| Service
    Control -->|Update replica count or Pod resources| UPF
```

- **Registration.** UE, AMF, and SMF exchange JSON. The UPF issues a signed one-hour ticket bound to the UE ID and slice. All UPF replicas share the signer's Secret. Existing tickets survive Pod replacement while the key stays the same.
- **Uplink.** The generator posts binary chunks with the UE, slice, and ticket headers. The UE simulator forwards the stream to the UPF Service. The selected UPF validates the ticket, then incrementally forwards the body to App-A. Backpressure from a downstream connection limits how quickly each proxy reads inbound chunks. App-A counts the bytes it receives and returns a confirmation. Upload bodies are discarded.
- **Concurrency.** Normal uploads use asynchronous I/O throughout. The synthetic CPU process pool is specific to the optional JSON smoke route. Client concurrency is configured independently of total UEs. On each server, an optional in-flight guard, a byte cap, and a wall-clock deadline bound workload behavior.
- **Budget.** A single quota accounts for App-A and all UPF replicas. App-A declares 200m CPU and 256Mi. UPF starts at 800m and 512Mi. Changing resource settings updates both requests and limits, and Recreate replaces the UPF Pods without needing surge capacity.
- **Control.** The bearer-protected control API in `core` reads the quota and App-A allocation and patches only the UPF Deployment. Kubernetes applies and enforces the desired state. Scaling is manual.
- **Measurement.** The client spools tickets to temporary disk storage, streams CSV results, and tracks latency with bounded buckets. Admission headers identify the serving UPF and report its in-flight count at admission. Missing responses leave admission unknown. Optional metrics samples cover both the UPF and App-A.

This is an uplink-only HTTP emulator for a local lab. Actual 3GPP signaling, Open5GS, and optimization agents are outside its scope.
