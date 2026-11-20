"""Bounded, closed-loop load against the local UE port-forward."""
import argparse
import csv
import json
import math
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

FIELDS = ("started_offset_ms", "request_id", "slice_id", "status", "latency_ms", "ok", "error")


def call(port, path, body=None, request_id=None, timeout=10):
    request_id = request_id or uuid.uuid4().hex
    data = None if body is None else json.dumps(body).encode()
    request = Request(f"http://127.0.0.1:{port}{path}", data, {
        "Content-Type": "application/json", "X-Request-ID": request_id,
    })
    try:
        with build_opener(ProxyHandler({})).open(request, timeout=timeout) as response:
            return response.status, json.load(response), ""
    except HTTPError as error:
        with error:
            return error.code, {}, error.read(512).decode(errors="replace")
    except (OSError, ValueError) as error:
        return 0, {}, str(error)


def register(port, slice_id, ue_id):
    status, result, error = call(port, "/register", {"ue_id": ue_id, "slice_id": slice_id})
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


def run(port, slice_id, requests, concurrency, work, output):
    session, _ = register(port, slice_id, f"load-{uuid.uuid4().hex[:10]}")
    start = time.perf_counter()

    def send(_):
        request_id = uuid.uuid4().hex
        sent = time.perf_counter()
        status, response, error = forward(port, session, work, request_id)
        elapsed = (time.perf_counter() - sent) * 1000
        expected = f"app-{slice_id[-1]}"
        ok = status == 200 and response.get("application") == expected and response.get("request_id") == request_id
        return {
            "started_offset_ms": round((sent - start) * 1000, 3),
            "request_id": request_id, "slice_id": slice_id, "status": status,
            "latency_ms": round(elapsed, 3), "ok": ok,
            "error": error or ("" if ok else "Unexpected application or request ID"),
        }

    with ThreadPoolExecutor(max_workers=concurrency) as workers:
        rows = list(workers.map(send, range(requests)))
    elapsed = time.perf_counter() - start
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    successful = sorted(row["latency_ms"] for row in rows if row["ok"])
    summary = {
        "slice": slice_id, "requests": requests, "concurrency": concurrency, "work_iterations": work,
        "successes": len(successful), "failures": requests - len(successful),
        "elapsed_s": round(elapsed, 3),
        "successful_requests_per_s": round(len(successful) / elapsed, 2),
        "p50_ms": percentile(successful, 0.50), "p95_ms": percentile(successful, 0.95),
    }
    print(json.dumps(summary), flush=True)
    return summary


def percentile(ordered, fraction):
    return ordered[math.ceil(len(ordered) * fraction) - 1] if ordered else None


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=bounded_integer(1, 65535), default=8080)
    parser.add_argument("--slice", choices=("slice-a", "slice-b"), default="slice-a")
    parser.add_argument("--requests", type=bounded_integer(1, 2000), default=100)
    parser.add_argument("--concurrency", type=bounded_integer(1, 16), default=2)
    parser.add_argument("--work", type=bounded_integer(0, 300_000), default=0)
    parser.add_argument("--output", default="results/traffic.csv")
    args = parser.parse_args()
    result = run(args.port, args.slice, args.requests, args.concurrency, args.work, args.output)
    raise SystemExit(bool(result["failures"]))
