import csv
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import patch

from scripts.pod_metrics import CPU, MEMORY, PodMonitor, quantity, rows_for


def iso(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()


def pod(name, created, restarts=0, termination=None):
    return {
        "metadata": {"name": name, "uid": name + "-uid", "creationTimestamp": iso(created)},
        "spec": {"containers": [{"name": "emulator", "resources": {
            "requests": {"cpu": "250m", "memory": "128Mi"},
            "limits": {"cpu": "1", "memory": "1Gi"},
        }}]},
        "status": {"containerStatuses": [{
            "name": "emulator", "ready": True, "restartCount": restarts,
            "lastState": {"terminated": {"reason": "OOMKilled", "finishedAt": iso(termination)}} if termination else {},
        }]},
    }


def usage(name, cpu, memory, when):
    return {
        "metadata": {"name": name}, "timestamp": iso(when), "window": "15s",
        "containers": [{"name": "emulator", "usage": {"cpu": cpu, "memory": memory}}],
    }


class MetricsParsingTests(unittest.TestCase):
    def test_supported_resources(self):
        self.assertEqual(quantity("7303125n", CPU), 7.303125)
        self.assertEqual(quantity("500m", CPU), 500)
        self.assertEqual(quantity("2", CPU), 2000)
        self.assertEqual(quantity("38400Ki", MEMORY), 37.5)
        self.assertEqual(quantity("768Mi", MEMORY), 768)
        self.assertEqual(quantity("1Gi", MEMORY), 1024)
        self.assertIsNone(quantity("broken", CPU))
        self.assertIsNone(quantity(None, MEMORY))

    def test_stale_measurements_and_missing_values_keep_status(self):
        row, = rows_for("core", "ue", [pod("ue", 100, 1, 108)],
                        [usage("ue", "9m", "63Mi", 90)])
        self.assertEqual(row["restart_count"], 1)
        self.assertEqual(row["last_termination_reason"], "OOMKilled")
        self.assertEqual(row["cpu_limit_m"], 1000)
        self.assertNotIn("cpu_m", row)


class MonitorTests(unittest.IsolatedAsyncioTestCase):
    async def test_collects_all_namespaces_and_keeps_status_when_api_is_missing(self):
        now = time.time()
        phase = "before"

        async def get(_context, *args):
            if args[0] == "get":
                path = args[2]
                if "/core/" in path:
                    return [usage("ue", "250m", "80Mi", now)], ""
                if "/slice-a/" in path:
                    return [usage("upf-1", "500m", "64Mi", now), usage("upf-2", "250m", "32Mi", now)], ""
                return [], "Metrics API not available"
            namespace = args[1]
            if args[3] == "events":
                if namespace == "apps":
                    return [{"involvedObject": {"uid": "app-a-uid", "name": "app-a"}, "reason": "Unhealthy",
                             "message": "probe failed"}], ""
                return [], ""
            if namespace == "core":
                return [pod("ue", now - 100, 4, now - 50)], ""
            if namespace == "slice-a":
                return [pod("upf-1", now - 100), pod("upf-2", now - 100)], ""
            return [pod("app-a", now - 100, 1, now + 1) if phase == "after" else pod("app-a", now - 100)], ""

        with tempfile.TemporaryDirectory() as tmp, patch("scripts.pod_metrics.fetch", side_effect=get):
            directory = Path(tmp)
            monitor = PodMonitor("minikube", directory, time.monotonic())
            await monitor.sample("before")
            await monitor.sample("upload")
            await monitor.sample("upload")
            phase = "after"
            await monitor.finish()
            report = monitor.summary()
            self.assertEqual(dict(monitor.usage), {"available": 4, "unavailable": 2})
            self.assertEqual(report["restarts_during_run"], 1)
            self.assertEqual(report["oom_killed_observed"], 1)
            self.assertEqual(report["terminations_during_run"][0]["namespace"], "apps")
            upf = report["components"]["upf-a"]
            self.assertEqual(upf["peak_cpu_m"], 750)
            self.assertEqual(upf["peak_memory_mib"], 96)
            self.assertEqual(upf["pods"]["upf-1-uid"]["containers"]["emulator"]["unique_upload_samples"], 1)
            self.assertEqual(upf["pods"]["upf-2-uid"]["containers"]["emulator"]["peak_cpu_m"], 250)
            self.assertNotIn("peak_memory_mib", report["components"]["app-a"])
            with (directory / "pod-metrics.csv").open(newline="", encoding="utf-8") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual({row["namespace"] for row in rows}, {"core", "slice-a", "apps"})
            app = next(row for row in rows if row["namespace"] == "apps" and row["phase"] == "after")
            self.assertEqual(app["cpu_m"], "")
            self.assertEqual(app["restart_count"], "1")
            self.assertIn("Metrics API not available", (directory / "pod-metrics.txt").read_text())
            self.assertIn("probe failed", (directory / "pod-events.json").read_text())
