"""Explicit, scoped actuator for the single-slice Minikube experiment."""
import hmac
import json
import os
import ssl
from pathlib import Path
from threading import Lock
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, ConfigDict, Field

app = FastAPI(title="UPF control API")
SA = Path("/var/run/secrets/kubernetes.io/serviceaccount")
ROOT = "https://kubernetes.default.svc"
DEPLOYMENT = "/apis/apps/v1/namespaces/slice-a/deployments/upf-a"
APP_DEPLOYMENT = "/apis/apps/v1/namespaces/slice-a/deployments/app-a"
QUOTA = "/api/v1/namespaces/slice-a/resourcequotas/upf-budget"
mutation_lock = Lock()


def authorize(authorization: str = Header(default="")):
    expected = "Bearer " + os.environ["CONTROL_KEY"]
    if not hmac.compare_digest(authorization.encode(), expected.encode()):
        raise HTTPException(401, "UPF control token required")


class Change(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    replicas: int | None = Field(None, ge=1)
    cpu_m: int | None = Field(None, ge=100, le=1000)
    memory_mib: int | None = Field(None, ge=128, le=1024)


def kube(path, patch=None):
    token = (SA / "token").read_text().strip()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/merge-patch+json"}
    req = Request(ROOT + path, None if patch is None else json.dumps(patch).encode(), headers,
                  method="GET" if patch is None else "PATCH")
    try:
        with urlopen(req, context=ssl.create_default_context(cafile=str(SA / "ca.crt")), timeout=6) as response:
            return json.load(response)
    except HTTPError as error:
        with error:
            detail = json.load(error).get("message", "Kubernetes rejected the operation")
        raise HTTPException(error.code, detail) from error
    except (URLError, OSError) as error:
        raise HTTPException(503, "Kubernetes API unavailable") from error


def cpu_m(value):
    return int(value[:-1]) if value.endswith("m") else int(value) * 1000


def memory_mib(value):
    if value.endswith("Gi"):
        return int(value[:-2]) * 1024
    return int(value.removesuffix("Mi"))


def limits(value):
    return cpu_m(value["cpu"]), memory_mib(value["memory"])


def app_allocation():
    spec = kube(APP_DEPLOYMENT)["spec"]
    cpu, memory = limits(spec["template"]["spec"]["containers"][0]["resources"]["limits"])
    return spec["replicas"] * cpu, spec["replicas"] * memory


def ensure_fits(replicas, cpu, memory, quota):
    app_cpu, app_memory = app_allocation()
    if (replicas * cpu + app_cpu > cpu_m(quota["limits.cpu"])
            or replicas * memory + app_memory > memory_mib(quota["limits.memory"])):
        raise HTTPException(409, "Desired UPF limits plus App-A exceed the slice-a namespace budget")


@app.get("/healthz")
def health():
    return {"status": "ok"}


@app.get("/upfs", dependencies=[Depends(authorize)])
def status():
    deployment = kube(DEPLOYMENT)
    quota = kube(QUOTA)
    spec = deployment["spec"]
    app_cpu, app_memory = app_allocation()
    usage = quota.get("status", {}).get("used", {})
    return {
        "namespace": "slice-a", "slice_id": "slice-a", "replicas": spec["replicas"],
        "ready_replicas": deployment.get("status", {}).get("readyReplicas", 0),
        "resources": spec["template"]["spec"]["containers"][0]["resources"],
        "quota_hard": quota["spec"]["hard"], "quota_allocated": usage,
        "app_a_allocated": {"cpu_m": app_cpu, "memory_mib": app_memory},
    }


@app.patch("/upfs", dependencies=[Depends(authorize)])
def update(change: Change):
    if not change.model_fields_set or all(value is None for value in change.model_dump().values()):
        raise HTTPException(422, "Set replicas, cpu_m, or memory_mib")
    with mutation_lock:
        deployment = kube(DEPLOYMENT)
        quota = kube(QUOTA)["spec"]["hard"]
        spec = deployment["spec"]
        containers = spec["template"]["spec"]["containers"]
        container = next(item for item in containers if item["name"] == "emulator")
        current_cpu, current_memory = limits(container["resources"]["limits"])
        replicas = change.replicas or spec["replicas"]
        cpu = change.cpu_m or current_cpu
        memory = change.memory_mib or current_memory
        ensure_fits(replicas, cpu, memory, quota)
        patch = {"metadata": {"resourceVersion": deployment["metadata"]["resourceVersion"]},
                 "spec": {"replicas": replicas}}
        if (cpu, memory) != (current_cpu, current_memory):
            allocation = {"cpu": f"{cpu}m", "memory": f"{memory}Mi"}
            container["resources"].update(requests=allocation, limits=allocation)
            patch["spec"]["template"] = {"spec": {"containers": containers}}
        applied = kube(DEPLOYMENT, patch)
        return {"replicas": replicas, "cpu_m": cpu, "memory_mib": memory,
                "generation": applied["metadata"]["generation"]}
