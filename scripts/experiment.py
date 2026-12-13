"""Run and record the Kubernetes demonstrations against one Minikube context."""
import argparse
import asyncio
import csv
import json
import os
import subprocess
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path

from traffic_generator import arguments, bounded_integer, call, failed, forward, register, run_uploads

LABEL = "app.kubernetes.io/part-of=5g-core-emulator"
UPF_SELECTOR = LABEL + ",app.kubernetes.io/name=upf-a"


def kube(context, *args, check=True, input=None):
    return subprocess.run(
        ["kubectl", "--context", context, "--request-timeout=15s", *args],
        capture_output=True, text=True, check=check, timeout=200, input=input,
    )


@contextmanager
def port_forward(context, port, output, *, namespace="core", service="ue",
                 health_path="/readyz", expected=None):
    expected = expected or {"component": "ue"}
    with (output / "port-forward.log").open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            ["kubectl", "--context", context, "-n", namespace, "port-forward",
             "--address", "127.0.0.1", f"svc/{service}", f"{port}:8080"],
            stdout=log, stderr=subprocess.STDOUT,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        try:
            deadline = time.monotonic() + 20
            while time.monotonic() < deadline:
                if process.poll() is not None:
                    break
                if "Forwarding from 127.0.0.1:" in (output / "port-forward.log").read_text():
                    _, health, _ = call(port, health_path, timeout=1)
                    if all(health.get(key) == value for key, value in expected.items()):
                        yield
                        return
                time.sleep(0.2)
            raise RuntimeError(f"{namespace}/{service} port-forward failed. See {output / 'port-forward.log'}.")
        finally:
            if process.poll() is None:
                process.terminate()
            process.wait(timeout=10)


def write_json(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(data), flush=True)


def check_route(port):
    slice_id = "slice-a"
    session, registration = register(port, slice_id, f"demo-{uuid.uuid4().hex[:10]}", startup_retry_seconds=15)
    trace = uuid.uuid4().hex
    status, traffic, error = forward(port, session, request_id=trace)
    if (status != 200 or registration.get("upf") != "upf-a"
            or traffic.get("application") != "app-a" or traffic.get("request_id") != trace
            or traffic.get("upf") != "upf-a" or traffic.get("slice_id") != slice_id):
        raise RuntimeError(f"Unexpected route for {slice_id}: {status} {traffic} {error}")
    return {"registration": registration, "traffic": traffic}


def network(args):
    route = check_route(args.port)
    registration, traffic = route["registration"], route["traffic"]
    traces = {registration["request_id"], traffic["request_id"]}
    targets = [("core", f"deploy/{name}") for name in ("ue", "amf", "smf")]
    targets.extend(("slice-a", f"pod/{name}") for name in sorted({registration["upf_pod"], traffic["upf_pod"]}))
    targets.append(("apps", f"pod/{traffic['application_pod']}"))
    events = []
    for namespace, target in targets:
        logs = kube(args.context, "-n", namespace, "logs", target, "--tail=200").stdout
        for line in logs.splitlines():
            try:
                event = json.loads(line)
            except json.JSONDecodeError:
                continue
            if event.get("request_id") in traces:
                events.append(event)
    for request_id, expected in (
        (registration["request_id"], {"ue", "amf", "smf", registration["upf"]}),
        (traffic["request_id"], {"ue", traffic["upf"], traffic["application"]}),
    ):
        if {event["component"] for event in events if event["request_id"] == request_id} != expected:
            raise RuntimeError(f"Incomplete log trace for {request_id}")
    write_json(args.output / "network.json", {"routes": [route], "events": events})


def upf_state(context):
    deployment = json.loads(kube(context, "-n", "slice-a", "get", "deploy", "upf-a", "-o", "json").stdout)
    if deployment["metadata"].get("labels", {}).get("app.kubernetes.io/part-of") != "5g-core-emulator":
        raise RuntimeError("UPF-A deployment needs the emulator project label")
    pods = json.loads(kube(context, "-n", "slice-a", "get", "pods", "-l", UPF_SELECTOR, "-o", "json").stdout)
    ready = [
        pod for pod in pods["items"]
        if not pod["metadata"].get("deletionTimestamp")
        and any(condition["type"] == "Ready" and condition["status"] == "True"
                for condition in pod["status"].get("conditions", []))
    ]
    if len(ready) != 1:
        raise RuntimeError(f"Expected one Ready UPF-A pod, found {len(ready)}")
    container = deployment["spec"]["template"]["spec"]["containers"][0]
    return {"pod": ready[0]["metadata"]["name"], "uid": ready[0]["metadata"]["uid"],
            "resources": container["resources"]}


def disruption(args):
    before = upf_state(args.context)
    old_session, _ = register(args.port, "slice-a", "pre-change")
    check_route(args.port)
    if args.demo == "resources":
        cpu = f"{args.millicores}m"
        expected_cpu = "1" if args.millicores == 1000 else cpu
        if expected_cpu == before["resources"]["limits"]["cpu"]:
            raise RuntimeError(f"UPF-A already has a {cpu} CPU limit")
        action = ("set", "resources", "deployment/upf-a", "-c", "emulator",
                  f"--limits=cpu={cpu}", f"--requests=cpu={cpu}")
    else:
        action = ("delete", "pod", before["pod"], "--wait=false")

    def mutate():
        kube(args.context, "-n", "slice-a", *action)
        # Pod deletion does not change the deployment revision. Wait for the new Ready UID explicitly.
        if args.demo == "resources":
            kube(args.context, "-n", "slice-a", "rollout", "status", "deployment/upf-a",
                 "--timeout=120s", "--request-timeout=125s")
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                current = upf_state(args.context)
                if current["uid"] != before["uid"]:
                    return current
            except RuntimeError:
                pass
            time.sleep(0.5)
        raise RuntimeError("Timed out waiting for the replacement UPF-A pod")

    started = time.monotonic()
    samples = []
    with ThreadPoolExecutor(max_workers=1) as workers:
        operation = workers.submit(mutate)
        while True:
            sent = time.monotonic()
            register_status, result, error = call(args.port, "/register", {
                "ue_id": "recovery-probe", "slice_id": "slice-a",
            }, timeout=2)
            traffic_status = None
            ok = False
            if register_status == 200:
                session = {key: result[key] for key in ("ue_id", "slice_id", "session_id")}
                traffic_status, traffic, error = call(
                    args.port, "/traffic", {**session, "payload": "recovery probe"}, timeout=2,
                )
                ok = traffic_status == 200 and traffic.get("application") == "app-a"
            samples.append({
                "start_s": round(sent - started, 3), "end_s": round(time.monotonic() - started, 3),
                "registration_status": register_status, "traffic_status": traffic_status,
                "upf_pod": result.get("upf_pod"), "ok": ok, "error": error,
            })
            new_pod_served = ok and result.get("upf_pod") != before["pod"]
            if operation.done() and (new_pod_served or operation.exception() or time.monotonic() - started > 135):
                break
            time.sleep(0.25)
        after = operation.result()

    with (args.output / f"{args.demo}-probes.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, samples[0].keys())
        writer.writeheader()
        writer.writerows(samples)
    fresh = check_route(args.port)
    old_status, old_traffic, old_error = forward(args.port, old_session)
    if old_status != 200 or old_traffic.get("upf_pod") != after["pod"] or fresh["traffic"]["upf_pod"] != after["pod"]:
        raise RuntimeError("Replacement did not exhibit the expected session behavior")
    if args.demo == "resources" and after["resources"]["limits"]["cpu"] != expected_cpu:
        raise RuntimeError("UPF-A CPU limit did not match the requested value")
    failed = [row for row in samples if not row["ok"]]
    first_new = next((row for row in samples if row["ok"] and row["upf_pod"] == after["pod"]), None)
    write_json(args.output / f"{args.demo}.json", {
        "before": before, "after": after, "total_probes": len(samples), "failed_probes": len(failed),
        "first_failed_probe_s": failed[0]["start_s"] if failed else None,
        "last_failed_probe_s": failed[-1]["end_s"] if failed else None,
        "first_replacement_success_s": first_new["end_s"] if first_new else None, "old_session_status": old_status,
        "old_session_error": old_error, "fresh_route": fresh,
    })
    if args.demo == "resources":
        for namespace, workload in (("slice-a", "upf-a"), ("apps", "app-a")):
            selector = f"{LABEL},app.kubernetes.io/name={workload}"
            metrics = kube(args.context, "-n", namespace, "top", "pod", "-l", selector, check=False)
            if metrics.returncode:
                print(f"Metrics unavailable for {namespace}/{workload}: {metrics.stderr.strip()}", flush=True)
            else:
                print(metrics.stdout, end="", flush=True)
                (args.output / f"{workload}-metrics.txt").write_text(metrics.stdout, encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("demo", choices=("network", "resources", "recovery", "load"))
    parser.add_argument("--context", default="minikube")
    parser.add_argument("--port", type=bounded_integer(1, 65535), default=8080)
    parser.add_argument("--millicores", type=bounded_integer(100, 1000), default=600)
    parser.add_argument("--output", type=Path, default=Path("results"))
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    try:
        with port_forward(args.context, args.port, args.output):
            if args.demo == "network":
                network(args)
            elif args.demo in ("resources", "recovery"):
                disruption(args)
            else:
                config = arguments([
                    "--port", str(args.port), "--context", args.context,
                    "--output", str(args.output / "uploads"),
                ])
                raise SystemExit(failed(asyncio.run(run_uploads(config))))
    except subprocess.CalledProcessError as error:
        parser.exit(1, f"{error}\n{error.stderr}\n")


if __name__ == "__main__":
    main()
