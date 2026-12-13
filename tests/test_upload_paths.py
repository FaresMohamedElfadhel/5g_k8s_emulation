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
from cluster_generator import UPF_UPLOAD_URL, UE_URL, job_manifest
from pod_metrics import ClientUsage, upload_window_usage
from traffic_generator import arguments, ticket, upload


class PathTransport(httpx.AsyncBaseTransport):
    def __init__(self, expected_url):
        self.expected_url = expected_url
        self.registration = None
        self.blocks = []

    async def handle_async_request(self, request):
        if request.url.path == "/register":
            self.registration = str(request.url)
            return httpx.Response(200, json={
                "registered": True, "ue_id": "ue-proof", "slice_id": "slice-a",
                "session_id": "1999999999.nonce.signature",
            })
        assert str(request.url) == self.expected_url, request.url
        assert request.headers["X-UE-ID"] == "ue-proof"
        assert request.headers["X-Slice-ID"] == "slice-a"
        assert request.headers["X-Session-ID"] == "1999999999.nonce.signature"
        assert request.headers["X-Request-ID"] == "request-proof"
        async for block in request.stream:
            self.blocks.append(block)
            await asyncio.sleep(0)
        return httpx.Response(200, headers={"X-UPF-Admitted": "1", "X-UPF-Pod": "upf-probe"},
                              json={"application": "app-a", "ue_id": "ue-proof",
                                    "request_id": "request-proof",
                                    "bytes_received": sum(len(block) for block in self.blocks)})


class UploadPathsTests(unittest.IsolatedAsyncioTestCase):
    async def test_distinct_registration_and_upload_urls_keep_auth_and_binary_chunks(self):
        cases = [
            ([], "http://127.0.0.1:8081", "http://127.0.0.1:8081/upload"),
            (["--registration-base-url", UE_URL, "--upload-url", UPF_UPLOAD_URL], UE_URL, UPF_UPLOAD_URL),
        ]
        for flags, registration, target in cases:
            with self.subTest(target=target):
                args = arguments(flags)
                transport = PathTransport(target)
                async with httpx.AsyncClient(base_url=registration, transport=transport) as client:
                    session, error, _ = await ticket(client, args, "ue-proof")
                    self.assertEqual(error, "")
                    result = await upload(client, args, session, b"abcd", 11, "request-proof")
                self.assertEqual(transport.registration, registration + "/register")
                self.assertEqual(transport.blocks, [b"abcd", b"abcd", b"abc"])
                self.assertEqual(result["bytes"], 11)
                self.assertEqual(result["admission"], "admitted")
                self.assertEqual(result["failure"], "")

    def test_job_outside_upf_quota_and_without_service_account_token(self):
        for path, url in (("direct", UPF_UPLOAD_URL), ("via-ue", UE_URL + "/upload")):
            traffic = ["--ues", "10", "--concurrency", "2", "--size-bytes", "64", "--rate", "5"]
            job = job_manifest("example", "emulator:local", path, traffic, 30)
            self.assertEqual(job["metadata"]["namespace"], "core")
            spec = job["spec"]["template"]["spec"]
            self.assertFalse(spec["automountServiceAccountToken"])
            self.assertEqual(job["spec"]["backoffLimit"], 0)
            self.assertEqual(spec["containers"][0]["resources"]["limits"], {"cpu": "3", "memory": "1Gi"})
            args = arguments(spec["containers"][0]["args"])
            self.assertEqual(args.upload_url, url)
            self.assertEqual((args.ues, args.concurrency, args.sizes_bytes, args.rate), (10, 2, [64], 5))

    def test_cgroup_usage_preserves_units_and_deltas(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict("os.environ", {"LOADGEN_POD": "proof"}):
            path = Path(directory)
            (path / "cpu.stat").write_text("usage_usec 100000\nnr_throttled 2\n")
            (path / "memory.current").write_text("10485760")
            monitor = ClientUsage(path)
            monitor.cgroup = path
            monitor.start(10)
            (path / "cpu.stat").write_text("usage_usec 350000\nnr_throttled 3\n")
            (path / "memory.current").write_text("15728640")
            monitor.sample(10.5)
            (path / "cpu.stat").write_text("usage_usec 360000\nnr_throttled 3\n")
            monitor.sample(10.501)
            result = monitor.summary()
            self.assertEqual(result["peak_sampled_cpu_m"], 500)
            self.assertEqual(result["peak_sampled_memory_mib"], 15)
            self.assertEqual(result["cpu_stat_delta"]["nr_throttled"], 1)

    def test_upload_window_requires_source_time_and_complete_component(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "pod-metrics.csv"
            with path.open("w", newline="") as handle:
                writer = csv.writer(handle)
                writer.writerow(("elapsed_s", "component", "metrics_timestamp_utc", "cpu_m", "memory_mib"))
                writer.writerows([
                    (1, "upf-a", "1970-01-01T00:00:05Z", 100, 20),
                    (1, "upf-a", "1970-01-01T00:00:11Z", 200, 30),
                    (2, "upf-a", "1970-01-01T00:00:12Z", 300, 50),
                    (2, "upf-a", "1970-01-01T00:00:12Z", 400, 60),
                    (3, "upf-a", "1970-01-01T00:00:25Z", 700, 80),
                ])
            self.assertEqual(upload_window_usage(path, 10, 20), {
                "upf-a": {"polls": 1, "peak_cpu_m": 700, "peak_memory_mib": 110},
            })
