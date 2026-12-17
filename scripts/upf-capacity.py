"""Run the V2 equal-budget matrix against a local Minikube lab."""
import argparse
import asyncio
import base64
import json
import subprocess
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
from pathlib import Path

from arrival_workload import demand_count
from capacity_evidence import aggregate, generator_headroom, nearest_rank_latency, pod_headroom, sample_cgroups, summarize_cgroup
from cluster_generator import run_job
from concurrency_study import concurrency_plan, resume_concurrency, trial_hazard, write_comparison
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
APP_CPU = (250, 500, 1000)
UPF_CPU = (250, 500, 750, 1000)
CONCURRENCY = (25, 50, 100, 200)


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


def workload(args, directory, path, desired, ues, concurrency, size, fixed, *,
             arrival_rate=None, arrival_duration=None):
    directory.mkdir()
    before = verify(args.context, desired)
    for pod in before:
        if pod["component"] in fixed and (pod["resources"], pod["image"]) != fixed[pod["component"]]:
            raise RuntimeError(f"{pod['component']} resources or image changed during the comparison")
    evidence = {"configuration": desired, "before": before, "cpu_stat_before": cgroups(args.context, before)}
    write(directory / "configuration.json", evidence)
    traffic_options = [
        "--ues", str(ues), "--concurrency", str(concurrency), "--size-bytes", str(size),
    ]
    if arrival_rate is None:
        traffic_options.append("--burst")
    else:
        traffic_options.extend((
            "--mode", "arrival", "--rate", str(arrival_rate), "--duration", str(arrival_duration or args.arrival_duration),
            "--max-pending", str(args.arrival_pending), "--sla-ms", str(args.sla_ms),
            "--timeout", str(args.arrival_timeout),
        ))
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
            study = bool(getattr(args, "study", None))
            capture = sample_cgroups(
                args.context, directory, before, args.job_timeout + 120, include_ue=arrival_rate is not None,
            ) if study else nullcontext()
            with capture:
                summary, job = asyncio.run(run_job(
                    args.context, args.image, path, directory, traffic_options, args.job_timeout, study=study,
                    stop_on_instability=getattr(args, "study", None) == "concurrency",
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
    unstable = bool(job_killed or job.get("early_stop") or evidence["changed_containers"] or evidence.get("health_error")
                    or monitoring.get("restarts_during_run") or monitoring.get("oom_killed_observed"))
    accounted = (
        summary.get("arrival", {}).get("scheduled_demands") == ues if arrival_rate is not None
        else summary.get("uploads_successful") == ues
    ) if summary else False
    success = bool(summary and not failed(summary) and accounted and not unstable and not job_failed)
    return {
        "directory": directory.name, "status": "passed" if success else "failed", "unstable": unstable,
        "restarts": monitoring.get("restarts_during_run", 0),
        "oom": max(bool(job_killed), monitoring.get("oom_killed_observed", 0)),
        "successful_uploads": summary["uploads_successful"] if summary else 0,
        "detail": evidence.get("health_error") or job.get("early_stop") or evidence.get("client_error") or
        (str(job.get("transfer_errors") or job.get("cleanup")) if job_failed else "") or
        (summary.get("interrupted") if summary else ""),
    }


def study_plan(stage, repeats):
    if stage == "app":
        return [(attempt, APP_CPU[(offset + attempt - 1) % len(APP_CPU)], 1000, 100)
                for attempt in range(1, repeats + 1) for offset in range(len(APP_CPU))]
    return [(attempt, None, cpu, active)
            for attempt in range(1, repeats + 1)
            for cpu in (UPF_CPU if attempt % 2 else UPF_CPU[::-1])
            for active in (CONCURRENCY if attempt % 2 else CONCURRENCY[::-1])]


def arrival_plan(rates, paths, cpus, repeats, concurrency):
    for rate in rates:
        for attempt in range(1, repeats + 1):
            for cpu in cpus if attempt % 2 else cpus[::-1]:
                for path in paths if attempt % 2 else paths[::-1]:
                    yield attempt, 1000, cpu, concurrency, path, rate


def study_history(file):
    sources = []
    seen = set()
    while file:
        file = Path(file).resolve()
        if file in seen:
            raise RuntimeError("A retry index references itself")
        seen.add(file)
        source = json.loads(file.read_text(encoding="utf-8"))
        if source["stage"] == "concurrency":
            for field in ("runs", "pilots"):
                for run in source.get(field, []):
                    run.setdefault("evidence_directory", str(file.parent / run["directory"]))
        sources.append(source)
        file = source.get("retry_of")
    history = {**sources[0], "runs": [run for source in reversed(sources) for run in source["runs"]]}
    if history["stage"] == "concurrency":
        history["pilots"] = [run for source in reversed(sources) for run in source.get("pilots", [])]
    return history


def missing_trials(plan, previous):
    unsafe = [run["concurrency"] for run in previous["runs"] if run.get("unstable")]
    if ((previous.get("stop_reason") and (previous["stage"] != "upf" or not unsafe))
            or (unsafe and max(allocation[3] for allocation in plan) >= min(unsafe))):
        raise RuntimeError("A stopped study can resume only below its observed unstable UPF concurrency")
    passed = Counter()
    attempts = defaultdict(int)
    for run in previous["runs"]:
        app_cpu = run["app_cpu_m"] if previous["stage"] == "app" else None
        key = app_cpu, run["upf_cpu_m"], run["concurrency"]
        attempts[key] = max(attempts[key], run["attempt"])
        passed[key] += run["status"] == "passed"
    missing = []
    for _, *allocation in plan:
        key = tuple(allocation)
        if passed[key]:
            passed[key] -= 1
        else:
            attempts[key] += 1
            missing.append((attempts[key], *allocation))
    return missing


def app_resources_at(resources, cpu_m):
    return {**resources, "limits": {**resources["limits"], "cpu": "1" if cpu_m == 1000 else f"{cpu_m}m"}}


def apply_app_cpu(context, cpu_m):
    kube(context, "-n", "apps", "set", "resources", "deployment/app-a", "-c", "emulator",
         f"--limits=cpu={cpu_m}m")
    kube(context, "-n", "apps", "rollout", "status", "deployment/app-a", "--timeout=120s", "--request-timeout=125s")


def eligible_app_cpu(index):
    if index.get("stop_reason") or index.get("restore_errors") or not index.get("restored"):
        return None
    eligible = [
        group["app_cpu_m"] for group in index["groups"]
        if group["passed"] >= index["repeats"] and group["runs_with_headroom"] == group["passed"]
    ]
    return max(eligible, default=None)


def study_result(directory, result, app_cpu):
    cfg = json.loads((directory / "configuration.json").read_text(encoding="utf-8"))
    summary_file = directory / "summary.json"
    summary = json.loads(summary_file.read_text(encoding="utf-8")) if summary_file.exists() and summary_file.stat().st_size else {}
    start, end = summary.get("upload_started_utc"), summary.get("upload_finished_utc")
    measured = {}
    for pod in cfg["before"]:
        name = pod["pod"]
        if pod["component"] in ("upf-a", "app-a") or (summary.get("arrival") and pod["component"] == "ue"):
            counters = summarize_cgroup(directory / f"cgroup-{name}.jsonl", start, end)
            measured[name] = {"component": pod["component"], "uid": pod["uid"], **counters}
    downstream = next(record for record in measured.values() if record["component"] == "app-a")
    exact = nearest_rank_latency(directory / "uploads.csv")
    client = summary.get("client_usage") or {}
    result.update(
        throughput_mib_s=summary.get("successful_payload_mib_per_s"), latency_s=exact,
        successful_bytes=summary.get("successful_bytes", 0), upload_seconds=summary.get("upload_phase_seconds"),
        admitted=summary.get("uploads_admitted_confirmed", 0),
        peak_concurrency=summary.get("peak_client_uploads_in_flight"),
        serving_pods=summary.get("successful_uploads_by_upf_pod", {}),
        admission_peaks=summary.get("peak_upf_admission_snapshot", {}),
        upload_failures=summary.get("upload_failures", {}), registration_failures=summary.get("registration_failures", {}),
        upload_cgroups=measured, generator=client,
        app_headroom=bool(pod_headroom(downstream, app_cpu, 768) and not result["unstable"]),
        generator_headroom=generator_headroom(client),
        restarts=(summary.get("resource_monitoring") or {}).get("restarts_during_run", result.get("restarts")),
        oom=max(result.get("oom") or 0, (summary.get("resource_monitoring") or {}).get("oom_killed_observed", 0)),
    )
    if summary.get("arrival"):
        csv_path = directory / "uploads.csv"
        arrival = summary["arrival"]
        counters = downstream.get("cpu_stat_delta")
        active_limit = arrival["peak_active"] == summary["upload_concurrency_configured"]
        pending_limit = arrival["peak_pending"] == arrival["max_pending_configured"]
        result.update(
            arrival=arrival, demand_latency_s=nearest_rank_latency(csv_path, "demand_to_completion_ms"),
            queue_wait_s=nearest_rank_latency(csv_path, "queue_wait_ms", successful_only=False),
            scheduling_delay_s=nearest_rank_latency(csv_path, "scheduling_delay_ms", successful_only=False),
            client_concurrency_reached=active_limit, client_pending_limit_reached=pending_limit,
            generator_constrained=active_limit or pending_limit,
            client_queue_overflow=arrival["queue_overflow_drops"] > 0,
            app_throttling_observed=counters["nr_throttled"] > 0 if counters else None,
        )
    write(directory / "upload-window.json", {"upload_started_utc": start, "upload_finished_utc": end, **result})
    return result


def resource_study(args, state, original, fixed, apply):
    _, ues, _, size = SUSTAINED
    app_start, app_image = fixed["app-a"]
    old_cpu = int(quantity(app_start["limits"]["cpu"], CPU))
    if quantity(app_start["limits"]["memory"], MEMORY) != 768 or quantity(app_start["requests"]["cpu"], CPU) > 250:
        raise RuntimeError("The study requires the 768Mi App-A memory limit and an App-A CPU request at most 250m")
    if (quantity(state["quota_hard"]["limits.cpu"], CPU), quantity(state["quota_hard"]["limits.memory"], MEMORY)) != (1000, 1024):
        raise RuntimeError("The study requires the existing 1 CPU / 1 GiB UPF quota")
    is_concurrency = args.study == "concurrency"
    is_arrival = args.study in ("arrival", "concurrency")
    workload_parameters = {"ues": ues, "size_bytes": size, "burst": True}
    selected = 1000 if is_arrival else None
    if is_arrival:
        workload_parameters = {
            "mode": "arrival", "rates": args.arrival_rates, "duration_s": args.arrival_duration,
            "size_bytes": args.arrival_size, "paths": args.paths, "upf_cpu_m": args.arrival_cpus,
            "max_active": args.arrival_concurrencies if is_concurrency else args.arrival_concurrency,
            "max_pending": args.arrival_pending,
            "sla_ms": args.sla_ms, "timeout_s": args.arrival_timeout,
        }
        if is_concurrency:
            workload_parameters["pilot_duration_s"] = args.pilot_duration
    if args.study == "upf":
        source = json.loads(args.headroom_index.read_text(encoding="utf-8"))
        if source["stage"] != "app" or source["workload"] != workload_parameters or source["image"] != args.image:
            raise RuntimeError("Stage 2 requires a completed Stage 1 with the same workload and generator image")
        selected = eligible_app_cpu(source)
        if selected is None:
            raise RuntimeError("Stage 1 did not establish App-A and generator headroom")
    maximum = getattr(args, "max_concurrency", 200)
    plan = [] if is_arrival else [
        trial for trial in study_plan(args.study, args.repeats) if args.study == "app" or trial[3] <= maximum
    ]
    retry_index = getattr(args, "retry_index", None)
    previous = {}
    if retry_index:
        previous = study_history(retry_index)
        source_workload = previous["workload"]
        comparable = source_workload == workload_parameters
        if is_concurrency and previous["stage"] == "concurrency":
            selection = ("rates", "paths", "upf_cpu_m", "max_active")
            comparable = all(
                set(value) <= set(source_workload.get(key, [])) if key in selection else value == source_workload.get(key)
                for key, value in workload_parameters.items()
            )
        if (previous["stage"] != args.study or not comparable
                or previous["image"] != args.image or not previous.get("restored")
                or (args.study == "upf" and previous.get("selected_app_cpu_m") != selected)):
            raise RuntimeError("Retry a restored study with the same stage, workload, image, and App-A selection")
        if not is_concurrency:
            plan = missing_trials(plan, previous)
            if not plan:
                raise RuntimeError("The source study already has the requested number of successful repeats")
    nodes = json.loads(kube(args.context, "get", "nodes", "-o", "json").stdout)["items"]
    index = {
        "stage": args.study, "workload": workload_parameters, "image": args.image, "repeats": args.repeats,
        "initial_app_resources": app_start, "initial_upf": original, "quota_hard": state["quota_hard"],
        "nodes": [{"name": n["metadata"]["name"], "allocatable": n["status"]["allocatable"]} for n in nodes],
        "gate": {"min_sample_coverage": 0.90, "max_mean_cpu_fraction": 0.80,
                 "max_memory_fraction": 0.80, "max_throttled_fraction": 0.02},
        "stage1_evidence": str(args.headroom_index.resolve()) if args.headroom_index else None,
        "retry_of": str(retry_index.resolve()) if retry_index else None, "max_concurrency": maximum if args.study == "upf" else 100,
        "selected_app_cpu_m": selected, "app_rollouts": [], "runs": [], "groups": [],
    }
    index_path = args.output / ("concurrency-index.json" if is_concurrency else
                               "arrival-index.json" if is_arrival else "study-index.json")

    def save():
        pending = index_path.with_suffix(".tmp")
        write(pending, index)
        pending.replace(index_path)

    group_fields = ("app_cpu_m",) if args.study == "app" else ("upf_cpu_m", "concurrency")
    if is_concurrency:
        group_fields = ("arrival_rate", "upf_cpu_m", "path", "concurrency")
        index["pilots"] = []
        index["node_pressure_before"] = node_pressure(nodes)
        runs = list(concurrency_plan(args.arrival_rates, args.paths, args.arrival_cpus,
                                     args.arrival_concurrencies, args.repeats))
        if previous:
            cells = {(cpu, cap, path, rate) for _, _, _, cpu, cap, path, rate in runs}
            runs = resume_concurrency(runs, previous)
            for phase in ("runs", "pilots"):
                previous[phase] = [run for run in previous[phase] if
                                   (run["upf_cpu_m"], run["concurrency"], run["path"], run["arrival_rate"]) in cells]
    elif is_arrival:
        group_fields = ("arrival_rate", "upf_cpu_m", "path")
        runs = (("matrix", *row) for row in arrival_plan(
            args.arrival_rates, args.paths, args.arrival_cpus, args.repeats, args.arrival_concurrency,
        ))
    else:
        runs = (("matrix", *trial, "direct", None) for trial in plan)
    current_upf, current_app = original, old_cpu
    upf_touched = app_touched = False
    save()
    try:
        for phase, attempt, stage_app_cpu, upf_cpu, concurrency, path, rate in runs:
            pilot = phase == "pilot"
            app_cpu = stage_app_cpu if stage_app_cpu is not None else selected
            desired = {"replicas": 1, "cpu_m": upf_cpu, "memory_mib": 512}
            if desired != current_upf:
                upf_touched = True
                apply(desired)
                current_upf = desired
                time.sleep(args.settle)
            if app_cpu != current_app:
                before = next(pod for pod in verify(args.context, desired) if pod["component"] == "app-a")
                started = time.time()
                app_touched = True
                apply_app_cpu(args.context, app_cpu)
                after = next(pod for pod in verify(args.context, desired) if pod["component"] == "app-a")
                index["app_rollouts"].append({"started_utc": started, "ready_utc": time.time(),
                                              "before": before, "after": after})
                current_app = app_cpu
                save()
                time.sleep(args.settle)
            expected_app = app_resources_at(app_start, app_cpu)
            trial_fixed = {**fixed, "app-a": (expected_app, app_image)}
            name = f"app-{app_cpu}-{attempt:02}" if args.study == "app" else f"upf-{upf_cpu}-c{concurrency}-{attempt:02}"
            duration = None
            if is_arrival:
                duration = args.pilot_duration if pilot else args.arrival_duration
                ues, size = demand_count(rate, duration), args.arrival_size
                name = f"{path}-cpu{upf_cpu}-rate{rate:.12g}-{attempt:02}"
                if is_concurrency:
                    name = f"{phase}-{path}-cpu{upf_cpu}-rate{rate:.12g}-c{concurrency}-{attempt:02}"
            directory = args.output / name
            print(f"Starting {name}: App-A {app_cpu}m, UPF {upf_cpu}m, {concurrency} active", flush=True)
            result = workload(args, directory, path, desired, ues, concurrency, size, trial_fixed,
                              arrival_rate=rate, arrival_duration=duration)
            trial = study_result(directory, result, app_cpu)
            outcomes = index["pilots"] if pilot else index["runs"]
            outcomes.append({"app_cpu_m": app_cpu, "upf_cpu_m": upf_cpu, "concurrency": concurrency,
                             "attempt": attempt, **({"arrival_rate": rate, "path": path} if is_arrival else {}), **trial})
            index["groups"] = aggregate([*previous.get("runs", []), *index["runs"]] if is_concurrency
                                         else index["runs"], group_fields)
            save()
            print(f"{name}: {trial['status']}, {trial['successful_uploads']}/{ues}, "
                  f"{trial['throughput_mib_s']} MiB/s, App-A headroom={trial['app_headroom']}", flush=True)
            hazard = trial_hazard(trial, pilot=pilot, allow_overflow=is_concurrency and not pilot) if is_arrival else (
                "Pod instability" if trial["unstable"] else None
            )
            if hazard:
                raise RuntimeError(f"Stopped after {hazard} in {name}")
            if is_concurrency and not pilot and trial["status"] != "passed" and attempt <= args.repeats:
                runs.append((phase, args.repeats + attempt, stage_app_cpu, upf_cpu, concurrency, path, rate))
    except BaseException as error:
        index["stop_reason"] = str(error) or type(error).__name__
        raise
    finally:
        restore_errors = {}
        if upf_touched:
            try:
                apply(original)
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                restore_errors["upf-a"] = str(error)
        if app_touched:
            try:
                apply_app_cpu(args.context, old_cpu)
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                restore_errors["app-a"] = str(error)
        if not restore_errors:
            try:
                restored = verify(args.context, original)
                app = next(pod for pod in restored if pod["component"] == "app-a")
                if (app["resources"], app["image"]) != (app_start, app_image):
                    raise RuntimeError("App-A restored resources or image differ from the starting state")
                index["restored"] = {"upf": original, "app_resources": app["resources"], "inventory": restored}
            except (RuntimeError, OSError, subprocess.SubprocessError) as error:
                restore_errors["verification"] = str(error)
        index["restore_errors"] = restore_errors
        if args.study == "app":
            index["selected_app_cpu_m"] = eligible_app_cpu(index)
        if is_concurrency:
            try:
                node_status = kube(args.context, "get", "nodes", "-o", "json")
                index["node_pressure_after"] = node_pressure(json.loads(node_status.stdout)["items"])
            except (OSError, subprocess.SubprocessError, ValueError, KeyError) as error:
                index["node_pressure_after"] = {"error": str(error)}
        save()
        if is_concurrency:
            write_comparison(args.output, {
                **index, "runs": [*previous.get("runs", []), *index["runs"]],
                "pilots": [*previous.get("pilots", []), *index["pilots"]],
            })
        if restore_errors:
            raise RuntimeError(f"Could not restore the study baseline: {restore_errors}")


def node_pressure(nodes):
    return {
        node["metadata"]["name"]: {
            condition["type"]: condition["status"] for condition in node["status"]["conditions"]
            if condition["type"] in ("MemoryPressure", "DiskPressure", "PIDPressure", "Ready")
        } for node in nodes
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
    parser.add_argument("--study", choices=("app", "upf", "arrival", "concurrency"),
                        help="Run a controlled capacity or SLA study")
    parser.add_argument("--headroom-index", type=Path, help="Completed App-A study-index.json for the UPF stage")
    parser.add_argument("--retry-index", type=Path, help="Restored study-index.json with unsuccessful trials")
    parser.add_argument("--max-concurrency", type=int, choices=CONCURRENCY, default=200,
                        help="Include UPF study concurrency levels up to this value")
    parser.add_argument("--arrival-rate", dest="arrival_rates", type=positive_float, action="append")
    parser.add_argument("--arrival-cpu", dest="arrival_cpus", type=int, choices=(500, 1000), action="append")
    parser.add_argument("--arrival-duration", type=positive_float, default=60)
    parser.add_argument("--arrival-size", type=positive_int, default=2 * 1024 ** 2)
    parser.add_argument("--arrival-concurrency", type=positive_int, action="append")
    parser.add_argument("--pilot-duration", type=positive_float, default=12)
    parser.add_argument("--arrival-pending", type=positive_int, default=2048)
    parser.add_argument("--arrival-timeout", type=positive_float, default=30)
    parser.add_argument("--sla-ms", type=positive_float, default=2000)
    args = parser.parse_args()
    if args.study and not args.image:
        parser.error("a study requires --image")
    if args.study in ("app", "upf") and (args.repeats < 3 or (args.study == "upf" and not args.headroom_index)):
        parser.error("the App-A and UPF studies require at least three repeats; --study upf also needs --headroom-index")
    if args.study in ("arrival", "concurrency"):
        is_concurrency = args.study == "concurrency"
        args.arrival_rates = sorted(set(args.arrival_rates or ([75, 95] if is_concurrency else [25, 50, 75])))
        args.arrival_cpus = sorted(set(args.arrival_cpus or [500, 1000]))
        args.arrival_concurrencies = sorted(set(args.arrival_concurrency or ([25, 50, 100] if is_concurrency else [25])))
        if is_concurrency and args.repeats < 3:
            parser.error("the concurrency matrix requires at least three repeats")
        if not is_concurrency and len(args.arrival_concurrencies) != 1:
            parser.error("the arrival study takes one active-upload limit")
        args.arrival_concurrency = args.arrival_concurrencies[0]
        args.paths = args.paths or ["via-ue", "direct"]
        if (args.retry_index and not is_concurrency) or any(path == "windows" for path in args.paths):
            parser.error("use in-cluster paths for the arrival study and a fresh output directory")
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

        if args.study:
            resource_study(args, state, original, fixed, apply)
            return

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
