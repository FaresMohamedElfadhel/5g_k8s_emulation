# Architecture

```mermaid
flowchart LR
    Host[PowerShell and traffic generator] -->|Local port-forward| UE
    subgraph core
        UE[UE simulator]
        AMF[AMF]
        SMF[SMF]
        UE -->|Register| AMF
        AMF -->|Create session| SMF
    end
    subgraph a[slice-a]
        UA[UPF-A] --> AA[App-A]
    end
    subgraph b[slice-b]
        UB[UPF-B] --> AB[App-B]
    end
    SMF -->|Slice A session| UA
    SMF -->|Slice B session| UB
    UE -->|Slice A payload| UA
    UE -->|Slice B payload| UB
```

Each component has a Deployment, ClusterIP Service on port 8080, and a ConfigMap declaring its role and downstream addresses. Links inside the cluster use HTTP/JSON over Service DNS. For example, SMF resolves at `smf.core.svc.cluster.local`, and Slice A's UPF resolves at `upf-a.slice-a.svc.cluster.local`. Service selectors identify the component and the lab. Every container has resource requests and limits, HTTP process probes, and its service account token mount disabled.

| Step | Request | Result |
| --- | --- | --- |
| Registration | UE and AMF receive `POST /register` | AMF returns registration details and SMF's selected slice, UPF, and session |
| Session establishment | SMF and the chosen UPF receive `POST /sessions` | UPF binds a generated session ID to the UE on its slice |
| Data forwarding | UE receives `POST /traffic`, UPF receives `POST /forward` | UPF checks the session and forwards to its configured app |
| Application | App receives `POST /receive` | App echoes the payload and identifies itself |

The UE selects a fixed Service address based on the requested slice. The UPF checks that the traffic matches both its slice and its local session record. Client data never supplies a forwarding URL. Each UPF keeps up to 4,096 sessions in memory, evicting the oldest on insertion when full. UPFs are single-replica and use the Recreate strategy for Pod-template changes so requests use one session store at a time. Readiness checks process availability. End-to-end probes check downstream behavior.

Namespaces organize logical slices. The lab assumes trusted local users and a single Minikube node. Cross-namespace Service traffic uses the cluster's default networking. The model uses mock identities and in-memory state. It has no radio transport, production slice isolation, authentication, or persistent session recovery.
