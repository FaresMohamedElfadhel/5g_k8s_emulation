"""Plan and summarize the staged arrival concurrency comparison."""
import csv
import json
import statistics
from collections import Counter, defaultdict


def concurrency_plan(rates, paths, cpus, limits, repeats):
    for cpu in sorted(cpus, reverse=True):
        for limit in sorted(limits):
            for rate in sorted(rates):
                for path in paths:
                    yield "pilot", 1, 1000, cpu, limit, path, rate
    for rate in rates:
        for attempt in range(1, repeats + 1):
            for cpu in cpus if attempt % 2 else cpus[::-1]:
                for limit in limits if attempt % 2 else limits[::-1]:
                    for path in paths if attempt % 2 else paths[::-1]:
                        yield "matrix", attempt, 1000, cpu, limit, path, rate


def trial_hazard(trial, *, pilot=False, allow_overflow=False):
    if trial["unstable"] or trial.get("oom") or trial.get("restarts"):
        return "Pod instability"
    if ((trial.get("client_queue_overflow") and not allow_overflow)
            or trial.get("upload_failures", {}).get("client_resource_exhaustion")):
        return "client queue or resource exhaustion"
    if pilot and (trial["status"] != "passed" or not trial["successful_uploads"]):
        return "incomplete safety pilot"
    return None


def resume_concurrency(plan, previous):
    """Carry forward healthy pilots and measured trials under the same controls."""
    completed = Counter()
    attempts = defaultdict(int)
    unsafe = []
    for phase, key in (("pilot", "pilots"), ("matrix", "runs")):
        for trial in previous.get(key, []):
            cell = trial["upf_cpu_m"], trial["concurrency"], trial["path"], trial["arrival_rate"]
            identifier = phase, *cell
            attempts[identifier] = max(attempts[identifier], trial["attempt"])
            hazard = trial_hazard(trial, pilot=phase == "pilot", allow_overflow=phase == "matrix")
            if hazard and hazard != "incomplete safety pilot":
                unsafe.append(cell)
            if trial["status"] == "passed" and not hazard:
                completed[identifier] += 1
    remaining = []
    for phase, _, app_cpu, cpu, cap, path, rate in plan:
        if any(cpu == tested_cpu and path == tested_path and cap >= tested_cap
               for tested_cpu, tested_cap, tested_path, _ in unsafe):
            raise RuntimeError(f"Choose a lower cap for {path} at {cpu}m after the recorded safety stop")
        identifier = phase, cpu, cap, path, rate
        if completed[identifier]:
            completed[identifier] -= 1
        else:
            attempts[identifier] += 1
            remaining.append((phase, attempts[identifier], app_cpu, cpu, cap, path, rate))
    return remaining


def mean_sd(values):
    values = [value for value in values if value is not None]
    return {"mean": statistics.mean(values) if values else None,
            "sd": statistics.stdev(values) if len(values) > 1 else None}


def resource_measurements(runs, role):
    if role == "generator":
        samples = [run["generator"] for run in runs if run.get("generator")]
        cpu_key, mem_key = "average_cpu_m", "peak_sampled_memory_mib"
    else:
        samples = [sample for run in runs for sample in run["upload_cgroups"].values() if sample["component"] == role]
        cpu_key, mem_key = "mean_cpu_m", "peak_memory_mib"
    counters = Counter()
    for sample in samples:
        counters.update(sample.get("cpu_stat_delta", {}))
    return {
        "cpu_m": mean_sd([sample.get(cpu_key) for sample in samples]),
        "memory_mib": mean_sd([sample.get(mem_key) for sample in samples]),
        "peak_memory_mib": max((sample[mem_key] for sample in samples if mem_key in sample), default=None),
        "cpu_stat_delta": dict(counters),
        "throttled_period_pct": 100 * counters["nr_throttled"] / counters["nr_periods"] if counters["nr_periods"] else None,
    }


def comparison_rows(index):
    by_cell = defaultdict(list)
    for run in index["runs"]:
        by_cell[run["path"], run["upf_cpu_m"], run["arrival_rate"], run["concurrency"]].append(run)
    workload = index["workload"]
    output = []
    for path in workload["paths"]:
        for cpu in workload["upf_cpu_m"]:
            for rate in workload["rates"]:
                previous = None
                for active in workload["max_active"]:
                    attempts = by_cell[path, cpu, rate, active]
                    passed = [run for run in attempts if run["status"] == "passed"]
                    sample = {"path": path, "upf_cpu_m": cpu, "arrival_rate": rate, "concurrency": active,
                              "attempts": len(attempts), "completed": len(passed)}
                    for label, field in (("queue_p95_s", "queue_wait_s"), ("upload_p95_s", "latency_s"),
                                         ("demand_p95_s", "demand_latency_s")):
                        sample[label] = mean_sd([run.get(field, {}).get("p95") for run in passed])
                    for label, field in (
                        ("completion_rate_in_window", "successful_completions_per_s_in_window"),
                        ("mib_s_in_window", "successful_payload_mib_per_s_in_window"),
                        ("sla_pct", "sla_success_pct"), ("peak_pending", "peak_pending"),
                        ("pending_at_last_arrival", "pending_at_last_arrival"), ("peak_active", "peak_active"),
                        ("drops", "queue_overflow_drops"), ("unserved", "unserved_demands"),
                        ("failed_uploads", "failed_dispatched_demands"),
                    ):
                        sample[label] = mean_sd([run["arrival"].get(field) for run in passed])
                    sample["mib_s_through_drain"] = mean_sd([run["throughput_mib_s"] for run in passed])
                    sample["resources"] = {role: resource_measurements(passed, role)
                                           for role in ("ue", "upf-a", "app-a", "generator")}
                    sample["ooms"] = sum(run.get("oom") or 0 for run in attempts)
                    sample["restarts"] = sum(run.get("restarts") or 0 for run in attempts)
                    sample["failures"] = len(attempts) - len(passed)
                    measures = {key: value["mean"] for key, value in sample.items()
                                if isinstance(value, dict) and "mean" in value}
                    for role, resources in sample["resources"].items():
                        measures[f"{role}_cpu_m"] = resources["cpu_m"]["mean"]
                        measures[f"{role}_memory_mib"] = resources["memory_mib"]["mean"]
                        measures[f"{role}_throttled_period_pct"] = resources["throttled_period_pct"]
                    measures.update(ooms=sample["ooms"], restarts=sample["restarts"],
                                    failed_trials=sample["failures"])
                    sample["delta_from_previous_cap"] = {
                        key: value - previous[key] for key, value in measures.items()
                        if previous and value is not None and previous[key] is not None
                    }
                    previous = measures
                    output.append(sample)
    return output


def write_comparison(output, index):
    groups = comparison_rows(index)
    (output / "comparison.json").write_text(
        json.dumps({"runs": index["runs"], "pilots": index["pilots"], "groups": groups,
                    "stop_reason": index.get("stop_reason"), "restored": bool(index.get("restored"))},
                   indent=2) + "\n", encoding="utf-8",
    )
    fields = ("path", "upf_cpu_m", "arrival_rate", "concurrency", "attempts", "completed")
    measures = ("completion_rate_in_window", "queue_p95_s", "upload_p95_s", "demand_p95_s",
                "sla_pct", "mib_s_in_window", "mib_s_through_drain")
    columns = (*fields, *(f"{field}_{stat}" for field in measures for stat in ("mean", "sd")))
    with (output / "comparison.csv").open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        for group in groups:
            writer.writerow({**{key: group[key] for key in fields},
                             **{f"{key}_{stat}": group[key][stat] for key in measures for stat in ("mean", "sd")}})
