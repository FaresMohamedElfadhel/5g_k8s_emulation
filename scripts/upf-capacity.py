"""Run the V2 equal-budget matrix against a local Minikube lab."""
import argparse
import asyncio
import base64
import json
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from cluster_generator import run_job
from experiment import check_route, kube, port_forward
from pod_metrics import CPU, MEMORY, TARGETS, quantity, upload_window_usage
from traffic_generator import arguments, bounded_integer, call, failed, positive_float, positive_int, run_uploads

CONFIGS = {
    "one": {"replicas": 1, "cpu_m": 1000, "memory_mib": 512},
    "two": {"replicas": 2, "cpu_m": 500, "memory_mib": 256},
}
WORKLOADS = (
    ("smoke", 10, 10, 65536), ("A", 100, 25, 1048576), ("B", 100, 100, 1048576),
    ("C", 1000, 100, 1048576), ("D", 1000, 200, 1048576),
)
SUSTAINED = ("S", 3000, 100, 2097152)


def write(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def control(port, headers, change=None):
    status, data, error = call(port, "/upfs", change, headers=headers,
                               method="GET" if change is None else "PATCH")
    if status != 200:
        raise RuntimeError(f"Control API HTTP {status}: {error}")
    return data


def pods_for(context, namespace, component):
    selector = f"app.kubernetes.io/name={component}"
    raw = kube(context, "-n", namespace, "get", "pods", "-l", selector, "-o", "json")
    return json.loads(raw.stdout)["items"]


def verify(context, desired):
    inventory = []
    for namespace, component in TARGETS:
        expected = desired["replicas"] if component == "upf-a" else 1
        pods = pods_for(context, namespace, component)
        ready = sum(not pod["metadata"].get("deletionTimestamp") and any(
            condition["type"] == "Ready" and condition["status"] == "True"
            for condition in pod["status"].get("conditions", [])
        ) for pod in pods)
        if len(pods) != expected or ready != expected:
            raise RuntimeError(f"{namespace}/{component}: expected {expected} Pods, found {len(pods)} with {ready} Ready")
        for pod in pods:
            container = next(item for item in pod["spec"]["containers"] if item["name"] == "emulator")
            resources = container["resources"]
            limits = resources["limits"]
            if component == "upf-a" and (
                quantity(limits["cpu"], CPU), quantity(limits["memory"], MEMORY)
            ) != (desired["cpu_m"], desired["memory_mib"]):
                raise RuntimeError(f"Unexpected UPF limits in {pod['metadata']['name']}: {limits}")
            status = next(item for item in pod["status"]["containerStatuses"] if item["name"] == "emulator")
            inventory.append({
                "namespace": namespace, "component": component, "pod": pod["metadata"]["name"],
                "uid": pod["metadata"]["uid"], "container_id": status["containerID"],
                "restart_count": status["restartCount"], "last_state": status.get("lastState", {}),
                "resources": resources, "image": container["image"],
            })
    return inventory


def cgroups(context, inventory):
    def sample(pod):
        try:
            result = kube(context, "-n", pod["namespace"], "exec", f"pod/{pod['pod']}", "--",
                          "cat", "/sys/fs/cgroup/cpu.stat", check=False)
            if result.returncode:
                return {"error": result.stderr.strip()}
            return {key: int(value) for key, value in (line.split() for line in result.stdout.splitlines())}
        except (OSError, subprocess.SubprocessError, ValueError) as error:
            return {"error": str(error)}

    with ThreadPoolExecutor(max_workers=len(inventory)) as workers:
        return {pod["uid"]: counters for pod, counters in zip(inventory, workers.map(sample, inventory))}


def wait_for_upf_metrics(context, inventory):
    expected = {pod["pod"] for pod in inventory if pod["component"] == "upf-a"}
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        result = kube(context, "get", "--raw", "/apis/metrics.k8s.io/v1beta1/namespaces/slice-a/pods",
                      check=False)
        if result.returncode:
            break
        observed = {sample["metadata"]["name"] for sample in json.loads(result.stdout)["items"]}
        if expected <= observed:
            return
        time.sleep(2)
    print("Starting with UPF metrics pending or unavailable. Pod status will still be collected.", flush=True)


def workload(args, directory, path, desired, ues, concurrency, size, fixed):
    directory.mkdir()
    before = verify(args.context, desired)
    for pod in before:
        if pod["component"] in fixed and (pod["resources"], pod["image"]) != fixed[pod["component"]]:
            raise RuntimeError(f"{pod['component']} resources or image changed during the comparison")
    evidence = {"configuration": desired, "before": before, "cpu_stat_before": cgroups(args.context, before)}
    write(directory / "configuration.json", evidence)
    traffic_options = [
        "--ues", str(ues), "--concurrency", str(concurrency), "--size-bytes", str(size), "--burst",
    ]
    job = {}
    try:
        if path == "windows":
            options = arguments([
                "--context", args.context, "--port", str(args.port), "--output", str(directory),
                "--metrics-interval", "1", *traffic_options,
            ])
            with port_forward(args.context, args.port, directory):
                summary = asyncio.run(run_uploads(options))
        else:
            summary, job = asyncio.run(run_job(
                args.context, args.image, path, directory, traffic_options, args.job_timeout,
            ))
    except (RuntimeError, OSError, subprocess.SubprocessError, ValueError) as error:
        evidence["client_error"] = str(error)
        summary = None
    if summary:
        summary["path"] = path
        summary["upload_window_usage"] = upload_window_usage(
            directory / "pod-metrics.csv", summary.get("upload_started_utc"), summary.get("upload_finished_utc"),
        )
        write(directory / "summary.json", summary)
    if job.get("error"):
        evidence["client_error"] = job["error"]
    elif job.get("exit_code") not in (None, 0):
        evidence["client_error"] = f"Generator exited with status {job['exit_code']}"
    try:
        after = verify(args.context, desired)
    except (RuntimeError, subprocess.SubprocessError) as error:
        evidence["health_error"] = str(error)
        after = []
    evidence.update(after=after, cpu_stat_after=cgroups(args.context, after) if after else {})
    after_by_uid = {pod["uid"]: pod for pod in after}
    evidence["changed_containers"] = [
        pod["pod"] for pod in before
        if after_by_uid.get(pod["uid"], {}).get("container_id") != pod["container_id"]
    ]
    write(directory / "configuration.json", evidence)
    monitoring = (summary.get("resource_monitoring") or {}) if summary else job.get("resource_monitoring", {})
    job_failed = bool(job and (job.get("exit_code") != 0 or job.get("error")
                               or job.get("transfer_errors") or job.get("cleanup", {}).get("exit_code")))
    job_killed = any(item.get("state", {}).get("terminated", {}).get("reason") == "OOMKilled"
                     for pod in job.get("pods", []) for item in pod.get("containerStatuses", []))
    unstable = bool(job_killed or evidence["changed_containers"] or evidence.get("health_error")
                    or monitoring.get("restarts_during_run") or monitoring.get("oom_killed_observed"))
    success = bool(summary and not failed(summary) and summary["uploads_successful"] == ues and not unstable and not job_failed)
    return {
        "directory": directory.name, "status": "passed" if success else "failed", "unstable": unstable,
        "successful_uploads": summary["uploads_successful"] if summary else 0,
        "detail": evidence.get("health_error") or evidence.get("client_error") or
        (str(job.get("transfer_errors") or job.get("cleanup")) if job_failed else "") or
        (summary.get("interrupted") if summary else ""),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", default="minikube")
    parser.add_argument("--port", type=bounded_integer(1, 65535), default=8081)
    parser.add_argument("--control-port", type=bounded_integer(1, 65535), default=8082)
    parser.add_argument("--repeats", type=positive_int, default=3)
    parser.add_argument("--settle", type=positive_float, default=5)
    parser.add_argument("--output", type=Path, required=True, help="New directory under results/")
    parser.add_argument("--path", dest="paths", action="append", choices=("windows", "direct", "via-ue"))
    parser.add_argument("--workload", dest="selected_workloads", action="append",
                        choices=tuple(work[0] for work in (*WORKLOADS, SUSTAINED)))
    parser.add_argument("--configuration", dest="selected_configurations", action="append", choices=tuple(CONFIGS))
    parser.add_argument("--image", help="Locally loaded image containing the generator scripts")
    parser.add_argument("--job-timeout", type=positive_int, default=900)
    args = parser.parse_args()
    args.paths = list(dict.fromkeys(args.paths or ["windows"]))
    if any(path != "windows" for path in args.paths) and not args.image:
        parser.error("--image is required for an in-cluster path")
    workloads = ([work for work in (*WORKLOADS, SUSTAINED) if work[0] in args.selected_workloads]
                 if args.selected_workloads else WORKLOADS)
    configurations = [name for name in CONFIGS if not args.selected_configurations or name in args.selected_configurations]
    args.output.mkdir(parents=True)
    control_directory = args.output / "control"
    control_directory.mkdir()
    actual = {"runs": [], "workloads": workloads, "configurations": CONFIGS,
              "repeats": args.repeats, "paths": args.paths}
    index_path = args.output / "capacity-index.json"
    raw = kube(args.context, "-n", "core", "get", "secret", "upf-control-key",
               "-o", "jsonpath={.data.key}").stdout
    headers = {"Authorization": "Bearer " + base64.b64decode(raw).decode()}
    with port_forward(args.context, args.control_port, control_directory, service="upf-control",
                      health_path="/healthz", expected={"status": "ok"}):
        state = control(args.control_port, headers)
        original = {"replicas": state["replicas"],
                    "cpu_m": int(quantity(state["resources"]["limits"]["cpu"], CPU)),
                    "memory_mib": int(quantity(state["resources"]["limits"]["memory"], MEMORY))}
        fixed = {pod["component"]: (pod["resources"], pod["image"])
                 for pod in verify(args.context, original) if pod["component"] != "upf-a"}

        def apply(desired):
            control(args.control_port, headers, desired)
            kube(args.context, "-n", "slice-a", "rollout", "status", "deployment/upf-a",
                 "--timeout=120s", "--request-timeout=125s")
            verify(args.context, desired)

        current = original
        try:
            for index, (test, ues, concurrency, size) in enumerate(workloads):
                order = configurations if index % 2 == 0 else configurations[::-1]
                for configuration in order:
                    desired = CONFIGS[configuration]
                    if desired != current:
                        apply(desired)
                        time.sleep(args.settle)
                        with port_forward(args.context, args.port, control_directory):
                            check_route(args.port)
                        wait_for_upf_metrics(args.context, verify(args.context, desired))
                        current = desired
                    passed = {path: 0 for path in args.paths}
                    for attempt in range(1, args.repeats + 3):
                        path_order = args.paths if (index + attempt) % 2 else args.paths[::-1]
                        for path in path_order:
                            if passed[path] == args.repeats:
                                continue
                            time.sleep(args.settle)
                            suffix = "" if args.paths == ["windows"] else f"-{path}"
                            directory = args.output / f"{test}-{configuration}{suffix}-{attempt:02}"
                            print(f"Starting {directory.name}: {ues} UEs, {concurrency} active, {size} bytes", flush=True)
                            result = workload(args, directory, path, desired, ues, concurrency, size, fixed)
                            actual["runs"].append({"test": test, "configuration": configuration, "attempt": attempt,
                                                   "path": path, "ues": ues, "concurrency": concurrency,
                                                   "size_bytes": size, **result})
                            write(index_path, actual)
                            print(f"{directory.name}: {result['status']} ({result['successful_uploads']}/{ues})", flush=True)
                            if result["unstable"]:
                                raise RuntimeError(f"Stopped escalation after Pod instability in {directory.name}")
                            passed[path] += result["status"] == "passed"
                        if min(passed.values()) == args.repeats:
                            break
                    else:
                        raise RuntimeError(f"Stopped escalation after repeat failures in {test}/{configuration}")
        except (RuntimeError, OSError, subprocess.SubprocessError, KeyboardInterrupt) as error:
            actual["stop_reason"] = str(error) or type(error).__name__
            raise
        finally:
            try:
                apply(original)
                actual["restored"] = original
            finally:
                write(index_path, actual)


if __name__ == "__main__":
    main()
