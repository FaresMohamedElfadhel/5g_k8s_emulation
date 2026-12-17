import asyncio
import json
import sys
import tempfile
import unittest
from collections import Counter
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from arrival_workload import ArrivalRun, Demand
from cluster_generator import finish_guarded_job, job_manifest
from concurrency_study import comparison_rows, concurrency_plan, resume_concurrency, trial_hazard
from pod_metrics import PodMonitor
from test_arrival_workload import VirtualClock, response
from test_capacity_study import runner
from traffic_generator import Latencies, arguments


class ConcurrencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_fixed_arrival_schedule_at_all_three_caps(self):
        observed = []
        for limit in (25, 50, 100):
            clock = VirtualClock()
            rows = []
            args = arguments(["--mode", "arrival", "--rate", "95", "--duration", "1.2", "--concurrency", str(limit)])
            self.assertEqual(args.concurrency, limit)

            async def send(*_):
                return response()

            run = ArrivalRun(args, 100, "proof", lambda i: (str(i), "ticket", float("inf")),
                             send, lambda row, _: rows.append(row), Latencies,
                             clock=lambda: clock.now, sleep=clock.sleep)
            task = asyncio.create_task(run.run())
            for demand in range(114):
                await clock.advance_to(demand / 95)
            await clock.advance_to(1.2)
            await asyncio.wait_for(task, 1)
            observed.append([row["scheduled_offset_ms"] for row in rows])
        self.assertEqual(observed, [[round(1000 * i / 95, 3) for i in range(114)]] * 3)

    def test_offered_window_goodput_excludes_drain_and_sla_keeps_every_demand(self):
        args = arguments(["--mode", "arrival", "--rate", "1", "--duration", "4",
                          "--size-bytes", "64", "--sla-ms", "2000"])
        rows = []
        run = ArrivalRun(args, 100, "proof", None, None, lambda row, _: rows.append(row), Latencies,
                         clock=lambda: 104)
        run.record(Demand(0, 100, 100), "successful", dispatch=100, completed=100.25, reply=response())
        run.record(Demand(1, 101, 101), "client_timeout", dispatch=101, reply=response("client_timeout"))
        run.record(Demand(2, 102, 102), "queue_overflow")
        run.record(Demand(3, 103, 103), "successful", dispatch=103, completed=104, reply=response())
        totals = run.summary()
        self.assertEqual(totals["scheduled_demands"], 4)
        self.assertEqual(totals["successful_demands"], 2)
        self.assertEqual(totals["successful_completions_in_window"], 1)
        self.assertEqual(totals["successful_bytes_in_window"], 64)
        self.assertEqual(totals["successful_payload_mib_per_s_in_window"], 64 / (4 * 2**20))
        self.assertEqual(totals["sla_success_pct"], 50)
        self.assertEqual(sum(row["bytes"] for row in rows), 128)

    def test_plan_covers_matrix_and_gates_every_cap_with_lower_pilots_first(self):
        paths, rates, cpus, caps = ("via-ue", "direct"), (75, 95), (500, 1000), (25, 50, 100)
        plan = list(concurrency_plan(rates, paths, cpus, caps, 3))
        pilots, matrix = plan[:24], plan[24:]
        self.assertTrue(all(trial[0] == "pilot" for trial in pilots))
        self.assertTrue(all(trial[0] == "matrix" for trial in matrix))
        self.assertEqual(Counter(trial[3:] for trial in matrix),
                         {trial[3:]: 3 for trial in pilots})
        self.assertEqual([row[3] for row in pilots], [1000] * 12 + [500] * 12)
        for cpu in cpus:
            self.assertEqual([row[4] for row in pilots if row[3] == cpu], [25] * 4 + [50] * 4 + [100] * 4)

    def test_hazards_distinguish_partial_trial_from_unsafe_or_incomplete_pilot(self):
        failed = {"status": "failed", "unstable": False, "successful_uploads": 0}
        self.assertIsNone(trial_hazard(failed))
        self.assertEqual(trial_hazard(failed, pilot=True), "incomplete safety pilot")
        self.assertEqual(trial_hazard({**failed, "oom": 1}), "Pod instability")
        self.assertEqual(trial_hazard({**failed, "restarts": 1}), "Pod instability")
        self.assertEqual(trial_hazard({**failed, "client_queue_overflow": True}), "client queue or resource exhaustion")
        self.assertIsNone(trial_hazard({**failed, "client_queue_overflow": True}, allow_overflow=True))

    def test_resume_carries_healthy_trials_and_enforces_observed_unsafe_cap(self):
        plan = list(concurrency_plan([95], ["via-ue"], [1000], [25, 50], 3))
        cleared = {"path": "via-ue", "upf_cpu_m": 1000, "arrival_rate": 95, "concurrency": 25, "attempt": 1,
                   "status": "passed", "unstable": False, "successful_uploads": 900}
        previous = {"pilots": [cleared], "runs": [{**cleared, "client_queue_overflow": True}]}
        remaining = resume_concurrency(plan, previous)
        self.assertEqual([r[4] for r in remaining if r[0] == "pilot"], [50])
        self.assertEqual([r[1] for r in remaining if r[0] == "matrix" and r[4] == 25], [2, 3])
        previous["pilots"].append({**cleared, "concurrency": 50, "oom": 1})
        with self.assertRaisesRegex(RuntimeError, "Choose a lower cap"):
            resume_concurrency(plan, previous)

    def test_oom_and_restarts_are_detected_even_without_generator_summary(self):
        args = SimpleNamespace(context="lab", study="concurrency", image="local", job_timeout=30,
                               arrival_duration=12, arrival_pending=2048, sla_ms=2000, arrival_timeout=30)
        for job in (
            {"pods": [{"containerStatuses": [{"state": {"terminated": {"reason": "OOMKilled"}}}]}]},
            {"resource_monitoring": {"restarts_during_run": 1}},
        ):
            with self.subTest(job=job), tempfile.TemporaryDirectory() as directory:
                with (patch.object(runner, "verify", return_value=[]),
                      patch.object(runner, "cgroups", return_value={}),
                      patch.object(runner, "sample_cgroups", return_value=nullcontext()),
                      patch.object(runner, "run_job", return_value=(None, job))):
                    result = runner.workload(args, Path(directory) / "trial", "direct", {}, 12, 4, 64, {},
                                             arrival_rate=1)
                self.assertEqual(result["status"], "failed")
                self.assertTrue(result["unstable"])
                self.assertTrue(result["oom"] or result["restarts"])

    async def test_monitor_flags_instability_on_first_observed_sample(self):
        for restart, oom in ((True, False), (False, True)):
            monitor = PodMonitor("lab", None, 0)

            async def sample(_):
                if restart:
                    monitor.restarts[("uid", "emulator")] = (1, 2)
                if oom:
                    monitor.terminations[("uid", "generator", "now")] = {"last_termination_reason": "OOMKilled"}

            with patch.object(monitor, "sample", side_effect=sample) as poll:
                stopped = await asyncio.wait_for(monitor.run(asyncio.Event(), 60, stop_on_instability=True), timeout=1)
            self.assertTrue(stopped)
            poll.assert_awaited_once()

    async def test_guard_interrupts_only_the_running_generator_and_collects_its_exit(self):
        signal_received = asyncio.Event()
        loop = asyncio.get_running_loop()
        monitor = loop.create_future()
        monitor.set_result(True)
        evidence = {}

        async def log(*_):
            await signal_received.wait()
            return 1

        def interrupt(*_, **kwargs):
            loop.call_soon_threadsafe(signal_received.set)
            return SimpleNamespace(returncode=0)

        with (patch("cluster_generator.finish_log", new_callable=AsyncMock, side_effect=log),
              patch("cluster_generator.kube", side_effect=interrupt) as kube):
            result = await asyncio.wait_for(finish_guarded_job("lab", "load-123", None, 60, monitor, evidence), 1)
        self.assertEqual(result, 1)
        self.assertEqual(evidence["early_stop"], "Pod instability")
        self.assertEqual(kube.call_args.args[:8], ("lab", "-n", "core", "exec", "load-123", "--", "python", "-c"))
        self.assertIn("signal.SIGINT", kube.call_args.args[-1])

    def test_guarded_job_records_the_python_pid_only_when_requested(self):
        for guarded in (False, True):
            manifest = job_manifest("load-123", "local", "direct", [], 60, interruptible=guarded)
            launcher = manifest["spec"]["template"]["spec"]["containers"][0]["command"][2]
            self.assertEqual("capacity-generator-pid" in launcher, guarded)
            self.assertIn('python scripts/traffic_generator.py "$@"', launcher)
            if guarded:
                self.assertIn('echo "$$$$"', launcher)

    def test_unsafe_pilot_stops_before_matrix_and_restores_both_allocations(self):
        original = {"replicas": 1, "cpu_m": 800, "memory_mib": 512}
        app = {"limits": {"cpu": "500m", "memory": "768Mi"},
               "requests": {"cpu": "250m", "memory": "256Mi"}}
        state = {"quota_hard": {"limits.cpu": "1", "limits.memory": "1Gi"}}
        apply = Mock()
        with tempfile.TemporaryDirectory() as directory:
            args = SimpleNamespace(study="concurrency", output=Path(directory), context="lab", image="local",
                                   repeats=3, settle=0, paths=["via-ue", "direct"], arrival_rates=[75, 95],
                                   arrival_cpus=[500, 1000], arrival_concurrencies=[25, 50, 100],
                                   arrival_duration=60, pilot_duration=12, arrival_size=2**21,
                                   arrival_pending=2048, sla_ms=2000, arrival_timeout=30, headroom_index=None)
            with (patch.object(runner, "kube", return_value=SimpleNamespace(stdout='{"items":[]}')),
                  patch.object(runner, "verify", return_value=[{"component": "app-a", "resources": app, "image": "image"}]),
                  patch.object(runner, "apply_app_cpu") as set_app,
                  patch.object(runner, "workload") as run,
                  patch.object(runner, "study_result", return_value={
                      "status": "failed", "unstable": True, "successful_uploads": 0, "throughput_mib_s": None,
                      "app_headroom": False, "oom": 1,
                  })):
                with self.assertRaisesRegex(RuntimeError, "Pod instability"):
                    runner.resource_study(args, state, original, {"app-a": (app, "image")}, apply)
            self.assertEqual(run.call_count, 1)
            self.assertEqual(apply.call_args_list[-1].args, (original,))
            self.assertEqual(set_app.call_args_list[-1].args, ("lab", 500))
            saved = json.loads((Path(directory) / "concurrency-index.json").read_text())
            self.assertEqual(len(saved["pilots"]), 1)
            self.assertEqual(saved["runs"], [])
            self.assertEqual(saved["restored"]["upf"], original)
            self.assertEqual(comparison_rows(saved)[0]["completed"], 0)


if __name__ == "__main__":
    unittest.main()
