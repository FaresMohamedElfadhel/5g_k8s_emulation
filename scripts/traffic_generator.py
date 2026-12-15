"""Register UEs and stream binary uploads with closed-loop or scheduled arrivals."""
import argparse
import asyncio
import csv
import errno
import json
import math
import os
import sqlite3
import sys
import tempfile
import time
import uuid
from collections import Counter
from contextlib import closing, nullcontext
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

import httpx

from arrival_workload import ARRIVAL_FIELDS, ArrivalRun, demand_count
from pod_metrics import ClientUsage, PodMonitor


MIB = 1024 ** 2


def call(port, path, body=None, request_id=None, timeout=10, *, method=None, headers=None):
    request_id = request_id or uuid.uuid4().hex
    data = None if body is None else json.dumps(body).encode()
    request = Request(f"http://127.0.0.1:{port}{path}", data, {
        "Content-Type": "application/json", "X-Request-ID": request_id,
        **(headers or {}),
    }, method=method)
    try:
        with build_opener(ProxyHandler({})).open(request, timeout=timeout) as response:
            return response.status, json.load(response), ""
    except HTTPError as error:
        with error:
            return error.code, {}, error.read(512).decode(errors="replace")
    except (OSError, ValueError) as error:
        return 0, {}, str(error)


def register(port, slice_id, ue_id, *, startup_retry_seconds=0):
    deadline = time.monotonic() + startup_retry_seconds
    while True:
        status, result, error = call(port, "/register", {"ue_id": ue_id, "slice_id": slice_id})
        if status not in (0, 503) or time.monotonic() >= deadline:
            break
        time.sleep(0.5)
    if status != 200 or not result.get("registered"):
        raise RuntimeError(f"Registration failed ({status}): {error}")
    return {key: result[key] for key in ("ue_id", "slice_id", "session_id")}, result


def forward(port, session, work=0, request_id=None):
    return call(port, "/traffic", {**session, "work_iterations": work}, request_id)


def bounded_integer(minimum, maximum):
    def parse(value):
        number = int(value)
        if not minimum <= number <= maximum:
            raise argparse.ArgumentTypeError(f"expected {minimum} to {maximum}")
        return number
    return parse


def positive_int(value):
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return number


def positive_float(value):
    number = float(value)
    if not math.isfinite(number) or number <= 0:
        raise argparse.ArgumentTypeError("must be finite and positive")
    return number


def arguments(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=bounded_integer(1, 65535), default=8081)
    parser.add_argument("--registration-base-url", help="UE service base URL used for readiness and registration")
    parser.add_argument("--upload-url", default="/upload", help="Upload URL or path relative to the UE service")
    parser.add_argument("--mode", choices=("closed-loop", "arrival"), default="closed-loop")
    parser.add_argument("--ues", type=positive_int,
                        help="Distinct UE population (default 100, or the planned demand count in arrival mode)")
    parser.add_argument("--concurrency", type=positive_int, help="Active uploads (default 100, or all with --burst)")
    parser.add_argument("--registration-concurrency", type=positive_int, default=32)
    sizes = parser.add_mutually_exclusive_group()
    sizes.add_argument("--size-mib", action="append", type=positive_float,
                       help="MiB per UE (default 1). Repeat to cycle through sizes.")
    sizes.add_argument("--size-bytes", type=positive_int)
    pacing = parser.add_mutually_exclusive_group()
    pacing.add_argument("--rate", type=positive_float,
                        help="Closed-loop launch cap or arrival-mode offered demands per second")
    pacing.add_argument("--burst", action="store_true", help="Release the first wave together")
    parser.add_argument("--duration", type=positive_float, help="Launch or offered arrival window in seconds, then drain")
    parser.add_argument("--max-pending", type=positive_int, default=256, help="Arrival-mode client queue limit")
    parser.add_argument("--sla-ms", type=positive_float, default=2000, help="Arrival-mode SLA from planned demand time")
    parser.add_argument("--chunk-size", type=positive_int, default=64 * 1024, help="Chunk size in bytes")
    parser.add_argument("--timeout", type=positive_float, default=130, help="Per-upload total timeout in seconds")
    parser.add_argument("--registration-timeout", type=positive_float, default=15)
    parser.add_argument("--output", type=Path, default=Path("results/uploads"))
    parser.add_argument("--context", help="Sample UE, UPF and App-A resources and restarts via kubectl in this context")
    parser.add_argument("--metrics-interval", type=positive_float, default=5)
    args = parser.parse_args(argv)
    if args.mode == "arrival":
        if args.rate is None or args.duration is None:
            parser.error("arrival mode requires --rate and --duration")
        args.planned_demands = demand_count(args.rate, args.duration)
        args.ues = args.ues or args.planned_demands
        if args.ues < args.planned_demands:
            parser.error("--ues must cover all planned arrivals, with one upload demand per selected UE")
        selected = args.planned_demands
    else:
        args.ues = args.ues or 100
        selected = args.ues
    args.concurrency = min(selected, args.concurrency or (selected if args.burst else 100))
    args.registration_concurrency = min(selected, args.registration_concurrency)
    try:
        args.sizes_bytes = ([args.size_bytes] if args.size_bytes
                            else [int(size * MIB) for size in (args.size_mib or [1])])
    except OverflowError:
        parser.error("--size-mib is too large")
    if min(args.sizes_bytes) < 1:
        parser.error("choose an upload size of at least one byte")
    if args.rate and not math.isfinite(1 / args.rate):
        parser.error("--rate is too small")
    return args


def failure_kind(error):
    codes = {errno.EMFILE, errno.ENFILE, errno.ENOMEM, errno.ENOBUFS, errno.EADDRNOTAVAIL,
             10024, 10049, 10055, 10067}
    current = error
    while current is not None:
        if isinstance(current, MemoryError) or {getattr(current, "errno", None),
                                                getattr(current, "winerror", None)} & codes:
            return "client_resource_exhaustion"
        current = current.__cause__
    if isinstance(error, (TimeoutError, httpx.TimeoutException)):
        return "client_timeout"
    if isinstance(error, httpx.RequestError):
        return "connection_or_protocol"
    return "invalid_response"


def detail(error):
    if isinstance(error, BaseExceptionGroup):
        return f"{type(error).__name__} ({len(error.exceptions)}): {detail(error.exceptions[0])}"[:512]
    return f"{type(error).__name__}: {error}"[:512]


class Latencies:
    """Fixed-width 1 ms buckets for the first second, then roughly 1% logarithmic buckets."""

    def __init__(self):
        # Only 10,000 buckets are needed even for multi-year timeouts.
        self.buckets = [0] * 10_000
        self.count = 0
        self.total = 0.0

    def add(self, seconds):
        self.count += 1
        self.total += seconds
        index = int(seconds * 1000) if seconds < 1 else 1000 + int(math.log(seconds, 1.01))
        self.buckets[min(index, len(self.buckets) - 1)] += 1

    def summary(self):
        result = {"average": round(1000 * self.total / self.count, 3) if self.count else None}
        for percentile in (50, 95, 99):
            rank = math.ceil(self.count * percentile / 100)
            seen = 0
            estimate = None
            for index, amount in enumerate(self.buckets):
                seen += amount
                if rank and seen >= rank:
                    estimate = index + 1 if index < 1000 else 1000 * 1.01 ** (index - 999)
                    break
            result[f"p{percentile}"] = round(estimate, 3) if estimate is not None else None
        return result


async def ticket(client, args, ue_id):
    try:
        async with asyncio.timeout(args.registration_timeout):
            response = await client.post("/register", json={"ue_id": ue_id, "slice_id": "slice-a"})
        if response.status_code != 200:
            return None, f"registration_http_{response.status_code}", response.text[:512]
        result = response.json()
        if not result.get("registered") or result["ue_id"] != ue_id or result["slice_id"] != "slice-a":
            raise ValueError("Registration did not confirm the requested UE and slice")
        session = result["session_id"]
        expires = int(session.split(".", 1)[0])
        return (ue_id, session, expires), "", ""
    except (OSError, httpx.RequestError, ValueError, KeyError, AttributeError, TypeError, MemoryError) as error:
        return None, failure_kind(error), detail(error)


async def upload(client, args, session, chunk, size, request_id):
    ue_id, session_id, _ = session

    async def payload():
        remaining = size
        while remaining:
            count = min(len(chunk), remaining)
            yield chunk if count == len(chunk) else chunk[:count]
            remaining -= count

    row = {"status": 0, "admission": "unknown", "upf_pod": "", "upf_active": 0,
           "bytes": 0, "failure": "", "detail": ""}
    try:
        async with asyncio.timeout(args.timeout):
            response = await client.post(args.upload_url, content=payload(), headers={
                "Content-Type": "application/octet-stream", "X-UE-ID": ue_id,
                "X-Slice-ID": "slice-a", "X-Session-ID": session_id, "X-Request-ID": request_id,
            })
        admitted = response.headers.get("X-UPF-Admitted")
        row.update(status=response.status_code, upf_pod=response.headers.get("X-UPF-Pod", ""),
                   upf_active=int(response.headers.get("X-UPF-Active", "0")),
                   admission={"1": "admitted", "0": "rejected"}.get(admitted, "unknown"))
        if response.status_code != 200:
            stage = response.headers.get("X-Lab-Stage", "gateway")
            row.update(failure=f"{stage}_http_{response.status_code}", detail=response.text[:512])
        else:
            result = response.json()
            if (result.get("application") != "app-a" or result.get("ue_id") != ue_id
                    or result.get("request_id") != request_id or result.get("bytes_received") != size
                    or not row["upf_pod"] or row["admission"] != "admitted"):
                raise ValueError("App-A did not confirm this UE, request, and exact byte count via a UPF")
            row["bytes"] = size
    except (OSError, httpx.RequestError, ValueError, KeyError, AttributeError, TypeError, MemoryError) as error:
        row.update(failure=failure_kind(error), detail=detail(error))
    return row


async def workers(count, work, begin=lambda: None):
    gate = asyncio.Event()

    async def worker():
        await gate.wait()
        await work()

    async with asyncio.TaskGroup() as group:
        for _ in range(count):
            group.create_task(worker())
        begin()
        gate.set()


async def run_uploads(args):
    args.output.mkdir(parents=True, exist_ok=True)
    run_id = uuid.uuid4().hex[:12]
    stats, failures, registration_failures = Counter(), Counter(), Counter()
    by_pod, pod_peaks = Counter(), Counter()
    latencies = Latencies()
    chunk_size = min(args.chunk_size, max(args.sizes_bytes))
    upload_start = next_launch = active = 0
    started_at = time.monotonic()
    registration_base = args.registration_base_url or f"http://127.0.0.1:{args.port}"
    client_usage = ClientUsage(args.output)
    upload_started_utc = upload_finished_utc = None
    arrival = None
    arrival_mode = args.mode == "arrival"
    selected_ues = args.planned_demands if arrival_mode else args.ues
    monitor = PodMonitor(args.context, args.output, started_at) if args.context else None
    if monitor:
        await monitor.sample("before")
    setup_start = time.monotonic()
    setup_elapsed = elapsed = 0.0
    interrupted = ""

    try:
        with (
            tempfile.TemporaryFile(mode="w+t", newline="", encoding="utf-8", dir=args.output) as spool,
            (closing(sqlite3.connect("")) if arrival_mode else nullcontext()) as tickets,
            (args.output / "registration-errors.csv").open("w", newline="", encoding="utf-8") as errors,
            (args.output / "uploads.csv").open("w", newline="", encoding="utf-8") as rows,
        ):
            sessions = csv.writer(spool)
            if tickets:
                tickets.execute("CREATE TABLE sessions (position INTEGER PRIMARY KEY, ticket TEXT, expiry INTEGER)")
            rejected = csv.writer(errors)
            rejected.writerow(("ue_id", "phase", "failure", "detail"))
            fields = (
                "ue_id", "request_id", "started_offset_ms", "latency_ms", "status", "admission",
                "upf_pod", "upf_active", "requested_bytes", "bytes", "failure", "detail",
            )
            results = csv.DictWriter(rows, fieldnames=fields + (ARRIVAL_FIELDS if arrival_mode else ()))
            results.writeheader()
            ids = iter(range(selected_ues))
            async with httpx.AsyncClient(
                base_url=registration_base, trust_env=False,
                limits=httpx.Limits(max_connections=None, max_keepalive_connections=32),
                timeout=None,
            ) as client:
                async with asyncio.timeout(args.registration_timeout):
                    ready = await client.get("/readyz")
                if ready.status_code != 200 or ready.json().get("component") != "ue":
                    raise RuntimeError("The localhost port is not serving a Ready UE simulator")

                async def setup():
                    for index in ids:
                        ue_id = f"ue-{run_id}-{index + 1}"
                        stats["registration_attempts"] += 1
                        session, error, message = await ticket(client, args, ue_id)
                        if session:
                            if tickets:
                                tickets.execute("INSERT INTO sessions VALUES (?, ?, ?)", (index, session[1], session[2]))
                            else:
                                sessions.writerow((index, *session))
                            stats["registered"] += 1
                        else:
                            rejected.writerow((ue_id, "setup", error, message))
                            registration_failures[error] += 1
                        if index and index % 10_000 == 0:
                            print(f"Registration started for {index + 1:,} UEs", file=sys.stderr, flush=True)

                await workers(args.registration_concurrency, setup)
                if tickets:
                    tickets.commit()
                setup_elapsed = time.monotonic() - setup_start
                spool.seek(0)
                registered = csv.reader(spool)
                chunk = os.urandom(chunk_size)
                pace_lock = asyncio.Lock()

                def start():
                    nonlocal upload_start, next_launch
                    upload_start = next_launch = time.monotonic()

                def window_closed(when):
                    return args.duration is not None and when - upload_start >= args.duration

                async def refresh(session):
                    if session[2] > time.time() + 5:
                        return session
                    refreshed_at = time.monotonic()
                    stats["refresh_attempts"] += 1
                    renewed, error, message = await ticket(client, args, session[0])
                    stats["refresh_wall_ns_sum"] += int((time.monotonic() - refreshed_at) * 1e9)
                    if not renewed:
                        stats["refresh_failed"] += 1
                        registration_failures[error] += 1
                        rejected.writerow((session[0], "refresh", error, message))
                    return renewed

                def record_response(row, latency):
                    stats["finished"] += 1
                    stats["http_responses"] += row["status"] != 0
                    stats[row["admission"]] += 1
                    if row["failure"]:
                        failures[row["failure"]] += 1
                    else:
                        stats["successes"] += 1
                        stats["bytes"] += row["bytes"]
                        latencies.add(latency)
                        by_pod[row["upf_pod"]] += 1
                    if row["upf_pod"]:
                        pod = row["upf_pod"]
                        pod_peaks[pod] = max(pod_peaks[pod], row["upf_active"])

                def lookup(index):
                    session = tickets.execute("SELECT ticket, expiry FROM sessions WHERE position = ?", (index,)).fetchone()
                    return (f"ue-{run_id}-{index + 1}", *session) if session else None

                def record_arrival(row, latency):
                    if row["dispatch_started_offset_ms"] is not None:
                        stats["attempted"] += 1
                        if row["outcome"] != "upload_interrupted":
                            record_response(row, latency)
                    results.writerow(row)

                async def send_arrival(session, size, request_id):
                    return await upload(client, args, session, chunk, size, request_id)

                async def send():
                    nonlocal active, next_launch
                    for index, ue_id, session_id, expiry in registered:
                        async with (pace_lock if args.rate else nullcontext()):
                            now = time.monotonic()
                            scheduled = max(now, next_launch)
                            if window_closed(scheduled):
                                return
                            if scheduled > now:
                                await asyncio.sleep(scheduled - now)
                            session = await refresh((ue_id, session_id, int(expiry)))
                            if not session:
                                continue
                            sent = time.monotonic()
                            if window_closed(sent):
                                return
                            if args.rate:
                                next_launch = sent + 1 / args.rate
                        size = args.sizes_bytes[int(index) % len(args.sizes_bytes)]
                        request_id = uuid.uuid4().hex
                        stats["attempted"] += 1
                        active += 1
                        stats["peak_in_flight"] = max(active, stats["peak_in_flight"])
                        try:
                            row = await upload(client, args, session, chunk, size, request_id)
                        except asyncio.CancelledError:
                            results.writerow({
                                "ue_id": ue_id, "request_id": request_id, "status": 0, "admission": "unknown",
                                "started_offset_ms": round(1000 * (sent - upload_start), 3),
                                "latency_ms": round(1000 * (time.monotonic() - sent), 3),
                                "requested_bytes": size, "failure": "interrupted",
                            })
                            raise
                        finally:
                            active -= 1
                        latency = time.monotonic() - sent
                        record_response(row, latency)
                        results.writerow({
                            "ue_id": ue_id, "request_id": request_id,
                            "started_offset_ms": round(1000 * (sent - upload_start), 3),
                            "latency_ms": round(1000 * latency, 3), "requested_bytes": size, **row,
                        })
                        if stats["finished"] % 10_000 == 0:
                            print(f"Upload outcomes recorded: {stats['finished']:,}", file=sys.stderr, flush=True)

                stop = asyncio.Event()
                sampler = None
                client_sampler = None
                def begin():
                    nonlocal sampler, client_sampler, upload_started_utc
                    start()
                    upload_started_utc = time.time()
                    client_usage.start(upload_start)
                    client_sampler = asyncio.create_task(client_usage.run(stop))
                    if monitor:
                        monitor.upload_started_utc = upload_started_utc
                        sampler = asyncio.create_task(monitor.run(stop, args.metrics_interval))

                try:
                    if arrival_mode:
                        begin()
                        arrival = ArrivalRun(args, upload_start, run_id, lookup, send_arrival, record_arrival, Latencies)
                        await arrival.run()
                    elif stats["registered"]:
                        await workers(min(args.concurrency, stats["registered"]), send, begin)
                finally:
                    if upload_start:
                        finished_at = time.monotonic()
                        elapsed = finished_at - upload_start
                        upload_finished_utc = time.time()
                        client_usage.sample(finished_at)
                        if monitor:
                            monitor.upload_finished_utc = upload_finished_utc
                    stop.set()
                    if client_sampler is not None:
                        await client_sampler
                    if sampler is not None:
                        await sampler
    except (Exception, asyncio.CancelledError) as error:
        interrupted = detail(error)
        print(f"Upload test interrupted: {interrupted}", file=sys.stderr)
    finally:
        if not setup_elapsed and not upload_start:
            setup_elapsed = time.monotonic() - setup_start
        if monitor:
            await monitor.finish()
        summary = {
            "run_id": run_id, "ues_configured": args.ues, "upload_concurrency_configured": args.concurrency,
            "workload_mode": args.mode,
            "registration_url": registration_base.rstrip("/") + "/register",
            "upload_url": str(httpx.URL(registration_base).join(args.upload_url)),
            "upload_started_utc": upload_started_utc, "upload_finished_utc": upload_finished_utc,
            "client_usage": client_usage.summary(),
            "upload_size_bytes": args.sizes_bytes[0] if len(args.sizes_bytes) == 1 else None,
            "upload_sizes_bytes": args.sizes_bytes, "chunk_size_bytes": chunk_size,
            "upload_start_rate_limit_per_second": None if arrival_mode else args.rate, "burst_requested": args.burst,
            "launch_window_seconds": args.duration, "per_upload_timeout_seconds": args.timeout,
            "registration_concurrency": args.registration_concurrency,
            "registration_attempted": stats["registration_attempts"], "registered": stats["registered"],
            "registration_seconds": round(setup_elapsed, 3), "registration_failures": dict(registration_failures),
            "ticket_refresh_attempts": stats["refresh_attempts"], "ticket_refresh_failed": stats["refresh_failed"],
            "ticket_refresh_wall_seconds_sum": round(stats["refresh_wall_ns_sum"] / 1e9, 3),
            "uploads_attempted": stats["attempted"], "uploads_not_attempted": selected_ues - stats["attempted"],
            "registered_without_upload_attempt": stats["registered"] - stats["attempted"],
            "uploads_admitted_confirmed": stats["admitted"], "uploads_rejected_confirmed": stats["rejected"],
            "uploads_admission_unknown": stats["attempted"] - stats["admitted"] - stats["rejected"],
            "uploads_completed": stats["http_responses"], "uploads_with_recorded_outcome": stats["finished"],
            "uploads_successful": stats["successes"], "uploads_failed": stats["attempted"] - stats["successes"],
            "upload_failures": dict(failures), "uploads_interrupted": stats["attempted"] - stats["finished"],
            "peak_client_uploads_in_flight": arrival.counts["peak_active"] if arrival else stats["peak_in_flight"],
            "peak_upf_admission_snapshot": dict(pod_peaks),
            "successful_uploads_by_upf_pod": dict(by_pod), "successful_bytes": stats["bytes"],
            "upload_phase_seconds": round(elapsed, 3),
            "successful_payload_mbps": round(stats["bytes"] * 8 / 1e6 / elapsed, 3) if elapsed else 0,
            "successful_payload_mib_per_s": round(stats["bytes"] / MIB / elapsed, 3) if elapsed else 0,
            "successful_uploads_per_s": round(stats["successes"] / elapsed, 3) if elapsed else 0,
            "successful_latency_ms": latencies.summary(), "metrics_samples": dict(monitor.usage) if monitor else {},
            "metrics_requested": bool(args.context), "interrupted": interrupted,
            "resource_monitoring": monitor.summary() if monitor else None,
            "measurement_limits": [
                "Admission is a lower bound confirmed by UPF response headers; lost responses may hide admissions.",
                "Client in-flight includes connection establishment and is not simultaneous CPU use.",
                "Upload phase covers the selected HTTP upload path and any ticket refresh stalls.",
                "Latency percentiles are histogram upper estimates, roughly 1 ms or 1% bucket granularity.",
                "Metrics samples are snapshots; a short burst can finish between samples.",
            ],
        }
        if arrival:
            summary["arrival"] = arrival.summary()
            summary["arrival"]["successful_completions_per_s_through_drain"] = summary["successful_uploads_per_s"]
            summary["arrival"]["successful_payload_mib_per_s_through_drain"] = summary["successful_payload_mib_per_s"]
        (args.output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        print(json.dumps(summary), flush=True)
    return summary


def failed(summary):
    if summary.get("workload_mode") == "arrival":
        arrival = summary.get("arrival")
        return bool(summary["interrupted"] or not arrival or arrival["recorded_outcomes"] != arrival["scheduled_demands"])
    return bool(summary["uploads_failed"] or summary["registration_failures"] or summary["interrupted"])


if __name__ == "__main__":
    result = asyncio.run(run_uploads(arguments()))
    raise SystemExit(failed(result))
