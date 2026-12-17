"""Best-effort Pod resource and restart evidence for an upload experiment."""
import asyncio
import csv
import json
import os
import re
import subprocess
import time
from collections import Counter
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path
from urllib.parse import urlencode

TARGETS = (("core", "ue"), ("slice-a", "upf-a"), ("apps", "app-a"))
LABEL = "app.kubernetes.io/part-of=5g-core-emulator"
MIB = 1024 ** 2
CPU = {"n": 1e-6, "u": 1e-3, "m": 1, "": 1000}
MEMORY = {
    "": 1 / MIB, "m": 0.001 / MIB, "k": 1000 / MIB, "M": 1e6 / MIB, "G": 1e9 / MIB,
    "Ki": 1 / 1024, "Mi": 1, "Gi": 1024, "Ti": MIB,
}
FIELDS = (
    "elapsed_s", "phase", "namespace", "component", "pod", "pod_uid", "pod_created_utc", "container",
    "metrics_timestamp_utc", "metrics_window", "cpu_m", "memory_mib", "cpu_request_m",
    "memory_request_mib", "cpu_limit_m", "memory_limit_mib", "ready", "restart_count",
    "last_termination_reason", "last_termination_utc",
)


def quantity(value, units):
    """Convert the quantity units returned by the lab for CPU and memory."""
    match = re.fullmatch(r"(\d+(?:\.\d+)?)([a-zA-Z]*)", str(value))
    if not match or match[2] not in units:
        return None
    return float(match[1]) * units[match[2]]


def timestamp(value):
    try:
        return datetime.fromisoformat(value).timestamp()
    except (TypeError, ValueError):
        return None


def rows_for(namespace, component, pods, metrics):
    """Match metrics to observed containers. Keep status rows without usage."""
    measured = {}
    for pod in metrics:
        for container in pod.get("containers", []):
            usage = container.get("usage", {})
            measured[pod["metadata"]["name"], container["name"]] = {
                "metrics_timestamp_utc": pod.get("timestamp"),
                "metrics_window": pod.get("window"),
                "cpu_m": quantity(usage.get("cpu"), CPU),
                "memory_mib": quantity(usage.get("memory"), MEMORY),
            }

    rows = []
    for pod in pods:
        metadata, spec = pod["metadata"], pod["spec"]
        status = {item["name"]: item for item in pod["status"].get("containerStatuses", [])}
        for container in spec["containers"]:
            name = container["name"]
            current = status.get(name, {})
            terminated = (current.get("state", {}).get("terminated")
                          or current.get("lastState", {}).get("terminated", {}))
            resources = container.get("resources", {})
            requests, limits = resources.get("requests", {}), resources.get("limits", {})
            sample = measured.get((metadata["name"], name), {})
            sample_time = timestamp(sample.get("metrics_timestamp_utc"))
            pod_start = timestamp(metadata.get("creationTimestamp"))
            if sample_time is not None and pod_start is not None and sample_time < pod_start:
                sample = {}
            rows.append({
                "namespace": namespace, "component": component, "pod": metadata["name"],
                "pod_uid": metadata["uid"], "pod_created_utc": metadata.get("creationTimestamp"),
                "container": name, "ready": current.get("ready"),
                "restart_count": current.get("restartCount"),
                "last_termination_reason": terminated.get("reason"),
                "last_termination_utc": terminated.get("finishedAt"),
                "cpu_request_m": quantity(requests.get("cpu"), CPU),
                "memory_request_mib": quantity(requests.get("memory"), MEMORY),
                "cpu_limit_m": quantity(limits.get("cpu"), CPU),
                "memory_limit_mib": quantity(limits.get("memory"), MEMORY),
                **sample,
            })
    return rows


async def fetch(context, *args):
    try:
        result = await asyncio.to_thread(
            subprocess.run, ["kubectl", "--context", context, "--request-timeout=5s", *args],
            text=True, capture_output=True, timeout=8, check=False,
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        if result.returncode:
            return [], result.stderr.strip() or f"kubectl exited with {result.returncode}"
        return json.loads(result.stdout)["items"], ""
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError) as error:
        return [], str(error)


def peak(target, metric, value):
    if value is not None:
        target[metric] = round(max(target.get(metric, 0), value), 6)


class PodMonitor:
    def __init__(self, context, output, started_at, *, generator_job=None, node_metrics=False):
        self.context, self.output, self.started_at = context, output, started_at
        self.generator_job = generator_job
        self.node_metrics = node_metrics
        self.targets = TARGETS + ((("core", "load-generator"),) if generator_job else ())
        self.started_utc = time.time()
        self.usage = Counter()
        self.components = {
            component: {"namespace": namespace, "samples": Counter(), "pods": {}}
            for namespace, component in self.targets
        }
        self.restarts = {}
        self.terminations = {}
        self.errors = Counter()
        self.status = {}
        self.last_metrics = {}
        self.upload_started_utc = self.upload_finished_utc = None

    def observe(self, component, rows, phase):
        data = self.components[component]
        measured = [row for row in rows if row.get("cpu_m") is not None and row.get("memory_mib") is not None]
        counts = data["samples"]
        counts["available" if measured else "unavailable"] += 1
        if phase in ("upload", "job"):
            self.usage["available" if measured else "unavailable"] += 1
            if measured and len(measured) == len(rows):
                for metric in ("cpu_m", "memory_mib"):
                    peak(data, f"peak_{metric}", sum(row[metric] for row in measured))
        for row in rows:
            uid, container = row["pod_uid"], row["container"]
            pod = data["pods"].setdefault(uid, {
                "name": row["pod"], "containers": {},
            })
            tracking = pod["containers"].setdefault(container, {"samples": 0, "unique_upload_samples": 0})
            count = row["restart_count"]
            if count is not None:
                key = uid, container
                created = timestamp(row.get("pod_created_utc"))
                initial_count = 0 if created is not None and created >= self.started_utc else count
                initial, latest = self.restarts.get(key, (initial_count, 0))
                self.restarts[key] = (initial, max(latest, count))
                tracking.update(restart_count=count, restarts_during_run=max(0, count - initial))
            reason = row["last_termination_reason"]
            if reason:
                tracking["last_termination_reason"] = reason
                finished = timestamp(row["last_termination_utc"])
                if finished is not None and finished >= self.started_utc:
                    key = uid, container, row["last_termination_utc"]
                    self.terminations[key] = {name: row[name] for name in (
                        "namespace", "component", "pod", "pod_uid", "container",
                        "last_termination_reason", "last_termination_utc",
                    )}
            if row.get("cpu_m") is not None and row.get("memory_mib") is not None:
                tracking["samples"] += 1
                if phase in ("upload", "job"):
                    sample_key = uid, container
                    stamp = row.get("metrics_timestamp_utc")
                    if stamp and stamp != self.last_metrics.get(sample_key):
                        self.last_metrics[sample_key] = stamp
                        tracking["unique_upload_samples"] += 1
                    for metric in ("cpu_m", "memory_mib"):
                        peak(tracking, f"peak_{metric}", row[metric])

    async def sample(self, phase):
        elapsed = round(time.monotonic() - self.started_at, 3)
        jobs = []
        for namespace, component in self.targets:
            selector = f"{LABEL},app.kubernetes.io/name={component}"
            if component == "load-generator":
                selector += f",batch.kubernetes.io/job-name={self.generator_job}"
            metrics_url = f"/apis/metrics.k8s.io/v1beta1/namespaces/{namespace}/pods"
            jobs.extend((
                fetch(self.context, "-n", namespace, "get", "pods", "-l", selector, "-o", "json"),
                fetch(self.context, "get", "--raw", metrics_url + "?" + urlencode({"labelSelector": selector})),
            ))
        if self.node_metrics:
            jobs.append(fetch(self.context, "get", "--raw", "/apis/metrics.k8s.io/v1beta1/nodes"))
        snapshots = await asyncio.gather(*jobs)
        try:
            mode = "w" if phase == "before" else "a"
            if self.node_metrics:
                nodes, error = snapshots[-1]
                with (self.output / "node-metrics.jsonl").open(mode, encoding="utf-8") as handle:
                    handle.write(json.dumps({
                        "elapsed_s": elapsed, "phase": phase, "nodes": nodes, "error": error,
                    }) + "\n")
            with (
                (self.output / "pod-metrics.csv").open(mode, newline="", encoding="utf-8") as csv_file,
                (self.output / "pod-metrics.txt").open(mode, encoding="utf-8") as log,
            ):
                writer = csv.DictWriter(csv_file, FIELDS)
                if not csv_file.tell():
                    writer.writeheader()
                for index, (namespace, component) in enumerate(self.targets):
                    (pods, status_error), (metrics, metrics_error) = snapshots[index * 2:index * 2 + 2]
                    try:
                        rows = rows_for(namespace, component, pods, metrics)
                    except (KeyError, TypeError, AttributeError, ValueError) as error:
                        self.errors[f"{namespace}/{component} response: {error}"] += 1
                        rows = rows_for(namespace, component, pods, []) if metrics and pods else []
                    self.observe(component, rows, phase)
                    if phase in ("before", "after"):
                        self.status.setdefault(phase, []).extend(rows)
                    writer.writerows({"elapsed_s": elapsed, "phase": phase, **row} for row in rows)
                    log.write(f"\n{elapsed:.3f}s {namespace}/{component} rc={int(bool(metrics_error))} ({phase})\n")
                    for error in (status_error, metrics_error):
                        if error:
                            log.write(error + "\n")
                            self.errors[f"{namespace}/{component}: {error}"] += 1
                    for row in rows:
                        log.write(
                            f"{row['pod']} {row['container']} {row.get('cpu_m', 'unavailable')}m "
                            f"{row.get('memory_mib', 'unavailable')}Mi\n"
                        )
        except (OSError, KeyError, TypeError, ValueError, AttributeError) as error:
            self.errors[f"monitor {phase}: {error}"] += 1

    async def run(self, stop, interval, phase="upload", *, stop_on_instability=False):
        while not stop.is_set():
            started = time.monotonic()
            await self.sample(phase)
            if stop_on_instability and (
                any(latest > initial for initial, latest in self.restarts.values())
                or any(row["last_termination_reason"] == "OOMKilled" for row in self.terminations.values())
            ):
                return True
            try:
                await asyncio.wait_for(stop.wait(), timeout=max(0.01, interval - (time.monotonic() - started)))
            except TimeoutError:
                pass
        return False

    async def finish(self):
        await self.sample("after")
        events = []
        observed_uids = {uid for component in self.components.values() for uid in component["pods"]}
        glimpses = await asyncio.gather(*(
            fetch(self.context, "-n", namespace, "get", "events",
                  "--field-selector", "involvedObject.kind=Pod", "-o", "json")
            for namespace, _ in TARGETS
        ))
        for (namespace, _), (items, error) in zip(TARGETS, glimpses):
            if error:
                self.errors[f"{namespace} events: {error}"] += 1
            for event in items:
                pod = event.get("involvedObject", {})
                if pod.get("uid") in observed_uids:
                    events.append({
                        "namespace": namespace, "pod": pod.get("name"), "pod_uid": pod.get("uid"),
                        "reason": event.get("reason"), "message": event.get("message"),
                        "count": event.get("count"), "first_timestamp": event.get("firstTimestamp"),
                        "last_timestamp": event.get("lastTimestamp") or event.get("eventTime"),
                    })
        try:
            for name, data in (("pod-status.json", self.status), ("pod-events.json", events)):
                (self.output / name).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
        except OSError as error:
            self.errors[f"monitor evidence: {error}"] += 1

    def summary(self):
        terminations = list(self.terminations.values())
        return {
            "experiment_started_utc": datetime.fromtimestamp(self.started_utc, timezone.utc).isoformat(),
            "upload_started_utc": self.upload_started_utc,
            "upload_finished_utc": self.upload_finished_utc,
            "components": self.components,
            "restarts_during_run": sum(latest - initial for initial, latest in self.restarts.values()),
            "terminations_during_run": terminations,
            "oom_killed_observed": sum(item["last_termination_reason"] == "OOMKilled" for item in terminations),
            "errors": dict(self.errors),
        }


def upload_window_usage(path, start, finish):
    """Use the Metrics API source timestamp rather than the poll's phase."""
    if start is None or finish is None or not path.exists():
        return {}
    components = {}
    with path.open(encoding="utf-8", newline="") as handle:
        for _, rows in groupby(csv.DictReader(handle), key=lambda row: row["elapsed_s"]):
            by_component = {}
            for row in rows:
                by_component.setdefault(row["component"], []).append(row)
            for component, samples in by_component.items():
                if not all(row["cpu_m"] and row["memory_mib"]
                           and start <= (timestamp(row["metrics_timestamp_utc"]) or 0) <= finish
                           for row in samples):
                    continue
                peaks = components.setdefault(component, {"polls": 0})
                peaks["polls"] += 1
                for metric in ("cpu_m", "memory_mib"):
                    peak(peaks, f"peak_{metric}", sum(float(row[metric]) for row in samples))
    return components


class ClientUsage:
    """Sample generator CPU and, for a Job, its Linux memory cgroup."""

    MIN_CPU_WINDOW_SECONDS = 0.15

    def __init__(self, output):
        self.path = output / "client-usage.csv"
        self.pod = os.getenv("LOADGEN_POD")
        self.source = "container_cgroup" if self.pod else "generator_process"
        self.cgroup = Path("/sys/fs/cgroup")
        self.started = self.last = None
        self.peaks = {}
        self.error = ""

    def counters(self):
        cpu = {}
        memory = None
        if self.pod:
            cpu = dict((key, int(value)) for key, value in (
                line.split() for line in (self.cgroup / "cpu.stat").read_text().splitlines()
            ))
            memory = int((self.cgroup / "memory.current").read_text()) / MIB
        return cpu.get("usage_usec", time.process_time() * 1e6), memory, cpu

    def start(self, when):
        try:
            self.started = self.last = (when, *self.counters())
            self.path.write_text("upload_offset_s,cpu_m,memory_mib,nr_throttled\n", encoding="utf-8")
            peak(self.peaks, "peak_sampled_memory_mib", self.last[2])
        except (OSError, ValueError) as error:
            self.error = str(error)

    def sample(self, when):
        if self.last is None or self.error or when <= self.last[0]:
            return
        try:
            used, memory, cpu = self.counters()
            window = when - self.last[0]
            milli = (used - self.last[1]) / window / 1000
            if window >= self.MIN_CPU_WINDOW_SECONDS:
                peak(self.peaks, "peak_sampled_cpu_m", milli)
            peak(self.peaks, "peak_sampled_memory_mib", memory)
            with self.path.open("a", encoding="utf-8", newline="") as handle:
                csv.writer(handle).writerow((round(when - self.started[0], 6), round(milli, 6),
                                            memory, cpu.get("nr_throttled")))
            self.last = (when, used, memory, cpu)
        except (OSError, ValueError) as error:
            self.error = str(error)

    async def run(self, stop):
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), timeout=0.25)
            except TimeoutError:
                self.sample(time.monotonic())

    def summary(self):
        result = {"source": self.source, "pod": self.pod, "error": self.error, **self.peaks}
        if self.last and self.last != self.started:
            result["average_cpu_m"] = round((self.last[1] - self.started[1])
                                             / (self.last[0] - self.started[0]) / 1000, 6)
            result["cpu_peak_basis"] = "samples_at_least_150ms"
            if "peak_sampled_cpu_m" not in result:
                result["peak_sampled_cpu_m"] = result["average_cpu_m"]
                result["cpu_peak_basis"] = "whole_upload_average"
            result["cpu_stat_delta"] = {
                key: value - self.started[3][key] for key, value in self.last[3].items() if key in self.started[3]
            }
        return result
