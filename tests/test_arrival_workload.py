import asyncio
import csv
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import traffic_generator
from arrival_workload import ARRIVAL_FIELDS, ArrivalRun, demand_count, timings
from cluster_generator import UE_URL, UPF_UPLOAD_URL
from traffic_generator import Latencies, arguments, run_uploads


class VirtualClock:
    def __init__(self):
        self.now = 100.0
        self.waiters = []

    async def sleep(self, delay):
        if not delay:
            await asyncio.sleep(0)
            return
        future = asyncio.get_running_loop().create_future()
        self.waiters.append((self.now + delay, future))
        await future

    async def advance_to(self, offset):
        self.now = 100 + offset
        for deadline, future in self.waiters:
            if deadline <= self.now and not future.done():
                future.set_result(None)
        for _ in range(5):
            await asyncio.sleep(0)


def response(failure=""):
    return {"status": 0 if failure else 200, "admission": "unknown" if failure else "admitted",
            "upf_pod": "" if failure else "upf-proof", "upf_active": 0 if failure else 1,
            "bytes": 0 if failure else 64, "failure": failure, "detail": ""}


class ArrivalTimingTests(unittest.IsolatedAsyncioTestCase):
    def test_nineteen_second_wait_is_outside_legacy_upload_latency(self):
        clock = VirtualClock()
        row = timings(clock.now, clock.now, clock.now, clock.now + 19, clock.now + 19.2)
        self.assertEqual(row["queue_wait_ms"], 19000)
        self.assertEqual(row["upload_latency_ms"], 200)
        self.assertEqual(row["demand_to_completion_ms"], 19200)
        self.assertEqual(row["scheduling_delay_ms"], 0)

    def test_half_open_schedule_and_legacy_defaults(self):
        self.assertEqual(demand_count(40, 60), 2400)
        self.assertEqual(demand_count(2.3, 100), 230)
        self.assertEqual(demand_count(2.1, 0.5), 2)
        self.assertEqual(arguments([]).mode, "closed-loop")
        self.assertEqual(arguments([]).ues, 100)
        with patch("sys.stderr"):
            with self.assertRaises(SystemExit):
                arguments(["--mode", "arrival", "--rate", "40", "--duration", "60", "--ues", "1"])

    async def test_open_loop_overload_late_failure_drop_and_sla_denominator(self):
        clock = VirtualClock()
        rows = []
        args = arguments(["--mode", "arrival", "--rate", "1", "--duration", "5", "--size-bytes", "64",
                          "--concurrency", "1", "--max-pending", "1", "--sla-ms", "2000"])

        def ticket(index):
            return (f"ue-proof-{index + 1}", "ticket", float("inf")) if index != 3 else None

        async def send(session, size, request):
            if request == "proof-1":
                await clock.sleep(2.5)
            elif request == "proof-2":
                return response("client_timeout")
            elif request == "proof-5":
                await clock.sleep(0.125)
            return response()

        run = ArrivalRun(args, 100, "proof", ticket, send, lambda row, _: rows.append(row), Latencies,
                         clock=lambda: clock.now, sleep=clock.sleep)
        task = asyncio.create_task(run.run())
        for offset in (0, 1.25, 2, 2.5, 3, 4, 4.125, 5):
            await clock.advance_to(offset)
        await asyncio.wait_for(task, 1)
        rows.sort(key=lambda row: row["scheduled_offset_ms"])
        self.assertEqual([r["scheduled_offset_ms"] for r in rows], [0, 1000, 2000, 3000, 4000])
        self.assertEqual([r["actual_schedule_offset_ms"] for r in rows], [0, 1250, 2000, 3000, 4000])
        self.assertEqual([r["outcome"] for r in rows],
                         ["successful", "client_timeout", "queue_overflow", "registration_failed", "successful"])
        self.assertEqual(rows[1]["queue_wait_ms"], 1500)
        self.assertEqual(rows[1]["scheduling_delay_ms"], 250)
        self.assertIsNone(rows[1]["completed_offset_ms"])
        self.assertIsNone(rows[1]["upload_latency_ms"])
        self.assertEqual(rows[2]["admission"], "not_dispatched")
        self.assertIsNone(rows[2]["dispatch_started_offset_ms"])
        self.assertEqual([r["sla_met"] for r in rows], [False, False, False, False, True])
        summary = run.summary()
        self.assertEqual(summary["scheduled_demands"], 5)
        self.assertEqual(summary["dispatched_demands"], 3)
        self.assertEqual(summary["unserved_demands"], 2)
        self.assertEqual(summary["failed_dispatched_demands"], 1)
        self.assertEqual(summary["peak_pending"], 1)
        self.assertEqual(summary["peak_active"], 1)
        self.assertEqual(summary["sla_success_pct"], 20)
        self.assertEqual(summary["sla_violation_pct"], 80)

    async def test_cancellation_records_active_pending_and_future_demands(self):
        clock = VirtualClock()
        rows = []
        args = arguments(["--mode", "arrival", "--rate", "1", "--duration", "3", "--concurrency", "1"])

        async def send(*_):
            await clock.sleep(10)
            return response()

        run = ArrivalRun(args, 100, "proof", lambda i: (str(i), "ticket", float("inf")),
                         send, lambda row, _: rows.append(row), Latencies,
                         clock=lambda: clock.now, sleep=clock.sleep)
        task = asyncio.create_task(run.run())
        await clock.advance_to(0)
        await clock.advance_to(1)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual([r["outcome"] for r in rows],
                         ["upload_interrupted", "interrupted_before_dispatch", "schedule_interrupted"])
        self.assertIsNone(rows[-1]["actual_schedule_offset_ms"])
        self.assertEqual(run.summary()["sla_violations"], 3)


class RouteTests(unittest.IsolatedAsyncioTestCase):
    async def test_arrival_on_both_routes_and_legacy_result_schema(self):
        original_client = httpx.AsyncClient
        for target, mode in ((UPF_UPLOAD_URL, "arrival"), (UE_URL + "/upload", "arrival"),
                             (UE_URL + "/upload", "closed-loop")):
            with self.subTest(target=target, mode=mode), tempfile.TemporaryDirectory() as directory:
                registered = set()
                uploads = []

                async def handle(request):
                    if request.url.path == "/readyz":
                        return httpx.Response(200, json={"component": "ue"})
                    if request.url.path == "/register":
                        self.assertEqual(str(request.url), UE_URL + "/register")
                        ue = json.loads(request.content)["ue_id"]
                        registered.add(ue)
                        return httpx.Response(200, json={"registered": True, "ue_id": ue, "slice_id": "slice-a",
                                                        "session_id": "9999999999.nonce.signature"})
                    self.assertEqual(str(request.url), target)
                    self.assertEqual(len(registered), 2)
                    self.assertEqual(request.headers["X-Session-ID"], "9999999999.nonce.signature")
                    ue = request.headers["X-UE-ID"]
                    self.assertIn(ue, registered)
                    payload = await request.aread()
                    self.assertEqual(len(payload), 64)
                    uploads.append(ue)
                    return httpx.Response(200, headers={"X-UPF-Admitted": "1", "X-UPF-Pod": "proof"}, json={
                        "application": "app-a", "ue_id": ue, "request_id": request.headers["X-Request-ID"],
                        "bytes_received": len(payload),
                    })

                flags = ["--mode", mode, "--registration-base-url", UE_URL, "--upload-url", target,
                         "--ues", "2", "--size-bytes", "64", "--concurrency", "1", "--output", directory]
                if mode == "arrival":
                    flags += ["--rate", "25", "--duration", "0.08"]
                with (patch.object(traffic_generator.httpx, "AsyncClient", side_effect=lambda **kw:
                                   original_client(transport=httpx.MockTransport(handle), **kw)),
                      patch("builtins.print")):
                    summary = await run_uploads(arguments(flags))
                self.assertEqual(summary["uploads_successful"], 2)
                self.assertEqual(len(uploads), 2)
                self.assertEqual(summary["workload_mode"], mode)
                with (Path(directory) / "uploads.csv").open(newline="", encoding="utf-8") as handle:
                    data = list(csv.DictReader(handle))
                self.assertTrue(all(float(row["latency_ms"]) >= 0 for row in data))
                if mode == "arrival":
                    self.assertEqual(summary["arrival"]["sla_success_pct"], 100)
                    self.assertTrue(all(set(ARRIVAL_FIELDS) <= row.keys() for row in data))
                    self.assertTrue(all(row["latency_ms"] == row["upload_latency_ms"] for row in data))
                    self.assertTrue(all(abs(float(row["queue_wait_ms"]) + float(row["upload_latency_ms"])
                                            - float(row["demand_to_completion_ms"])) <= .002 for row in data))
                else:
                    self.assertNotIn("arrival", summary)
                    self.assertTrue(all(not set(ARRIVAL_FIELDS) & row.keys() for row in data))


if __name__ == "__main__":
    unittest.main()
