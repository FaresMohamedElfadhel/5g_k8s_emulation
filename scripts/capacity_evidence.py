"""Collect and summarize resource evidence for the controlled capacity study."""
import csv
import json
import math
import os
import statistics
import subprocess
from contextlib import ExitStack, contextmanager

from pod_metrics import MIB

CPU_COUNTERS = ("usage_usec", "nr_periods", "nr_throttled", "throttled_usec")
SAMPLER = """
import json
import sys
import time
from pathlib import Path

root = Path('/sys/fs/cgroup')
deadline = time.monotonic() + int(sys.argv[1])
while time.monotonic() < deadline:
    cpu = dict((key, int(value)) for key, value in (
        line.split() for line in (root / 'cpu.stat').read_text().splitlines()
    ))
    memory = int((root / 'memory.current').read_text())
    print(json.dumps({'time_ns': time.time_ns(), 'cpu': cpu, 'memory_bytes': memory}), flush=True)
    time.sleep(0.5)
"""


@contextmanager
def sample_cgroups(context, directory, inventory, timeout, *, include_ue=False):
    """Stream timestamped samples using one exec session per measured service Pod."""
    with ExitStack() as stack:
        for pod in inventory:
            if pod["component"] not in ("upf-a", "app-a") and not (include_ue and pod["component"] == "ue"):
                continue
            name = pod["pod"]
            output = stack.enter_context((directory / f"cgroup-{name}.jsonl").open("wb"))
            errors = stack.enter_context((directory / f"cgroup-{name}.stderr").open("wb"))
            process = subprocess.Popen(
                ["kubectl", "--context", context, "-n", pod["namespace"], "exec",
                 f"pod/{name}", "-c", "emulator", "--", "python", "-u", "-c", SAMPLER, str(timeout)],
                stdout=output, stderr=errors,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )

            def finish(child):
                if child.poll() is None:
                    child.terminate()
                child.wait(timeout=10)

            stack.callback(finish, process)
        yield


def summarize_cgroup(file, start, finish):
    if not file.exists() or start is None or finish is None or finish <= start:
        return {"error": "Missing cgroup log or upload boundaries"}
    rows = []
    for line in file.read_text(encoding="utf-8").splitlines():
        try:
            record = json.loads(line)
            if start <= record["time_ns"] / 1e9 <= finish:
                rows.append(record)
        except (ValueError, KeyError, TypeError):
            continue
    if len(rows) < 2:
        return {"error": "Fewer than two cgroup samples during uploads", "samples": len(rows)}
    first, last = rows[0], rows[-1]
    seconds = (last["time_ns"] - first["time_ns"]) / 1e9
    if seconds <= 0 or any(key not in first["cpu"] or key not in last["cpu"] for key in CPU_COUNTERS):
        return {"error": "Missing cgroup counters or nonincreasing timestamps", "samples": len(rows)}
    counters = {key: last["cpu"][key] - first["cpu"][key] for key in CPU_COUNTERS}
    if min(counters.values()) < 0:
        return {"error": "Cgroup counters reset during uploads", "samples": len(rows)}
    return {
        "start_utc": first["time_ns"] / 1e9, "end_utc": last["time_ns"] / 1e9,
        "sample_seconds": seconds, "samples": len(rows),
        "coverage": seconds / (finish - start),
        "mean_cpu_m": counters["usage_usec"] / (seconds * 1000),
        "peak_memory_mib": max(row["memory_bytes"] for row in rows) / MIB,
        "cpu_stat_delta": counters,
        "throttled_fraction": counters["nr_throttled"] / counters["nr_periods"] if counters["nr_periods"] else None,
    }


def nearest_rank_latency(file, field="latency_ms", *, successful_only=True):
    if not file.exists():
        return {}
    with file.open(encoding="utf-8", newline="") as handle:
        times = sorted(float(row[field]) / 1000 for row in csv.DictReader(handle)
                       if row.get(field) and (not successful_only or
                                               (not row["failure"] and row["bytes"] and int(row["bytes"]) > 0)))
    return {f"p{p}": times[math.ceil(p * len(times) / 100) - 1] for p in (50, 95, 99)} if times else {}


def pod_headroom(measurements, cpu_m, memory_mib):
    """Require measured coverage, CPU reserve, low throttling, and memory reserve."""
    return (
        measurements.get("coverage", 0) >= 0.90
        and measurements["mean_cpu_m"] <= 0.80 * cpu_m
        and measurements["peak_memory_mib"] <= 0.80 * memory_mib
        and measurements["throttled_fraction"] is not None
        and measurements["throttled_fraction"] <= 0.02
    )


def generator_headroom(client):
    counters = client.get("cpu_stat_delta", {})
    return (
        client.get("average_cpu_m", math.inf) <= 2400
        and client.get("peak_sampled_memory_mib", math.inf) <= 819.2
        and counters.get("nr_periods", 0) > 0
        and counters.get("nr_throttled", math.inf) <= 0.02 * counters["nr_periods"]
        and not client.get("error")
    )


def aggregate(runs, fields):
    groups = {}
    for run in runs:
        key = tuple(run[field] for field in fields)
        groups.setdefault(key, []).append(run)
    output = []
    for key, rows in sorted(groups.items()):
        passed = [row for row in rows if row["status"] == "passed"]
        throughputs = [row["throughput_mib_s"] for row in passed]
        latencies = [row["latency_s"]["p95"] for row in passed if "p95" in row["latency_s"]]
        summary = {
            **dict(zip(fields, key)), "attempts": len(rows), "passed": len(passed),
            "mean_throughput_mib_s": statistics.mean(throughputs) if throughputs else None,
            "sd_throughput_mib_s": statistics.stdev(throughputs) if len(throughputs) > 1 else None,
            "mean_p95_s": statistics.mean(latencies) if latencies else None,
            "sd_p95_s": statistics.stdev(latencies) if len(latencies) > 1 else None,
            "runs_with_headroom": sum(row["app_headroom"] and row["generator_headroom"] for row in passed),
        }
        arrivals = [row for row in passed if row.get("arrival")]
        if arrivals:
            for label, values in (
                ("demand_p95_s", [row["demand_latency_s"]["p95"] for row in arrivals if row["demand_latency_s"]]),
                ("sla_success_pct", [row["arrival"]["sla_success_pct"] for row in arrivals]),
            ):
                summary["mean_" + label] = statistics.mean(values) if values else None
                summary["sd_" + label] = statistics.stdev(values) if len(values) > 1 else None
            for field in ("scheduled_demands", "dispatched_demands", "successful_demands", "unserved_demands", "sla_met_demands"):
                summary[field] = sum(row["arrival"][field] for row in arrivals)
        output.append(summary)
    return output
