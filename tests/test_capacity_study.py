import importlib.util
import json
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"
sys.path.insert(0, str(SCRIPTS))
from capacity_evidence import aggregate, nearest_rank_latency, pod_headroom, summarize_cgroup

spec = importlib.util.spec_from_file_location("capacity_runner", SCRIPTS / "upf-capacity.py")
runner = importlib.util.module_from_spec(spec)
spec.loader.exec_module(runner)


class StudyTests(unittest.TestCase):
    def test_stage_orders_cover_all_configurations(self):
        app = runner.study_plan("app", 3)
        self.assertEqual([cpu for _, cpu, _, _ in app], [250, 500, 1000, 500, 1000, 250, 1000, 250, 500])
        self.assertTrue(all(upf == 1000 and active == 100 for _, _, upf, active in app))
        upf = runner.study_plan("upf", 3)
        self.assertEqual(Counter((cpu, active) for _, _, cpu, active in upf),
                         {(cpu, active): 3 for cpu in runner.UPF_CPU for active in runner.CONCURRENCY})

    def test_gate_prefers_more_headroom_and_requires_completed_evidence(self):
        data = [
            {"app_cpu_m": cpu, "status": "passed", "throughput_mib_s": 100 + run, "latency_s": {"p95": 3},
             "app_headroom": cpu == 1000, "generator_headroom": True}
            for cpu in (500, 1000) for run in range(3)
        ]
        groups = aggregate(data, ("app_cpu_m",))
        self.assertEqual(groups[1]["mean_throughput_mib_s"], 101)
        self.assertEqual(groups[1]["sd_throughput_mib_s"], 1)
        index = {"repeats": 3, "groups": groups, "restored": {"upf": {"cpu_m": 800}}}
        self.assertEqual(runner.eligible_app_cpu(index), 1000)
        self.assertIsNone(runner.eligible_app_cpu({**index, "restored": None}))
        self.assertIsNone(runner.eligible_app_cpu({**index, "stop_reason": "Pod restarted"}))
        groups[1]["runs_with_headroom"] = 2
        self.assertIsNone(runner.eligible_app_cpu(index))

    def test_cpu_patch_keeps_the_other_app_resources(self):
        before = {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "500m", "memory": "768Mi"}}
        after = runner.app_resources_at(before, 1000)
        self.assertEqual(after, {"requests": before["requests"], "limits": {"cpu": "1", "memory": "768Mi"}})
        self.assertEqual(before["limits"]["cpu"], "500m")

    def test_retry_only_schedules_missing_successes_with_fresh_attempts(self):
        plan = runner.study_plan("app", 3)
        runs = [
            {"app_cpu_m": app, "upf_cpu_m": upf, "concurrency": active, "attempt": attempt,
             "status": "failed" if app == 500 and attempt == 3 else "passed"}
            for attempt, app, upf, active in plan
        ]
        self.assertEqual(runner.missing_trials(plan, {"stage": "app", "runs": runs}), [(4, 500, 1000, 100)])

    def test_stopped_upf_sweep_resumes_only_below_unstable_concurrency(self):
        full = runner.study_plan("upf", 3)
        safe = [trial for trial in full if trial[3] <= 100]
        source = {"stage": "upf", "stop_reason": "Pod instability", "runs": [
            {"upf_cpu_m": 250, "concurrency": c, "attempt": 1, "status": "passed", "app_cpu_m": 1000}
            for c in (25, 50, 100)
        ] + [{"upf_cpu_m": 250, "concurrency": 200, "attempt": 1, "status": "failed",
              "unstable": True, "app_cpu_m": 1000}]}
        with self.assertRaisesRegex(RuntimeError, "unstable UPF concurrency"):
            runner.missing_trials(full, source)
        remaining = runner.missing_trials(safe, source)
        self.assertEqual(len(remaining), 33)
        self.assertNotIn((1, None, 250, 100), remaining)
        self.assertIn((3, None, 250, 100), remaining)

    def test_retry_history_carries_forward_trials_across_directories(self):
        with tempfile.TemporaryDirectory() as directory:
            original = Path(directory) / "first.json"
            retry = Path(directory) / "retry.json"
            original.write_text(json.dumps({"stage": "upf", "runs": [{"attempt": 1}]}))
            retry.write_text(json.dumps({"stage": "upf", "retry_of": str(original), "runs": [{"attempt": 2}]}))
            history = runner.study_history(retry)
            self.assertEqual(history["runs"], [{"attempt": 1}, {"attempt": 2}])
            self.assertEqual(history["retry_of"], str(original))

    def test_stage_restores_both_allocations_after_trial_error(self):
        with tempfile.TemporaryDirectory() as directory:
            app = {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "500m", "memory": "768Mi"}}
            desired = {"replicas": 1, "cpu_m": 1000, "memory_mib": 512}
            original = {**desired, "cpu_m": 800}
            args = SimpleNamespace(context="lab", study="app", repeats=3, output=Path(directory),
                                   image="local", headroom_index=None, settle=0)
            apply = Mock()
            verify = Mock(side_effect=[
                [{"component": "app-a", "resources": app, "image": "image"}],
                [{"component": "app-a", "resources": runner.app_resources_at(app, 250), "image": "image"}],
                [{"component": "app-a", "resources": app, "image": "image"}],
            ])
            with (patch.object(runner, "verify", verify),
                  patch.object(runner, "kube", return_value=SimpleNamespace(stdout='{"items": []}')),
                  patch.object(runner, "apply_app_cpu") as apply_app,
                  patch.object(runner, "workload", side_effect=RuntimeError("test failure"))):
                with self.assertRaisesRegex(RuntimeError, "test failure"):
                    runner.resource_study(args, {"quota_hard": {"limits.cpu": "1", "limits.memory": "1Gi"}},
                                          original, {"app-a": (app, "image")}, apply)
            self.assertEqual([call.args for call in apply.call_args_list], [(desired,), (original,)])
            self.assertEqual([call.args for call in apply_app.call_args_list], [("lab", 250), ("lab", 500)])
            evidence = json.loads((args.output / "study-index.json").read_text())
            self.assertEqual(evidence["stop_reason"], "test failure")
            self.assertEqual(evidence["restored"]["app_resources"], app)
            self.assertEqual(evidence["restored"]["upf"], original)

    def test_cgroup_only_uses_in_window_samples_and_rejects_reset(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "samples.jsonl"
            rows = [
                {"time_ns": int(time * 1e9), "memory_bytes": memory * 1048576, "cpu": {
                    "usage_usec": used, "nr_periods": periods, "nr_throttled": throttled, "throttled_usec": throttled * 100,
                }}
                for time, used, periods, throttled, memory in (
                    (9.9, 10000, 1, 1, 700), (10.1, 100000, 4, 2, 100),
                    (19.9, 4020000, 102, 3, 200), (20.1, 4200000, 105, 4, 750),
                )
            ]
            source.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
            report = summarize_cgroup(source, 10, 20)
            self.assertEqual(report["samples"], 2)
            self.assertAlmostEqual(report["mean_cpu_m"], 400)
            self.assertEqual(report["peak_memory_mib"], 200)
            self.assertEqual(report["cpu_stat_delta"]["nr_throttled"], 1)
            self.assertTrue(pod_headroom(report, 1000, 768))
            self.assertFalse(pod_headroom(report, 250, 768))
            self.assertIn("error", summarize_cgroup(source, 12, 15))
            rows[2]["cpu"]["nr_throttled"] = 0
            source.write_text("\n".join(map(json.dumps, rows)), encoding="utf-8")
            self.assertIn("reset", summarize_cgroup(source, 10, 20)["error"])

    def test_exact_percentiles_use_successful_uploads(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "uploads.csv"
            source.write_text("latency_ms,bytes,failure\n1000,64,\n500,64,\n5000,0,timeout\n", encoding="utf-8")
            self.assertEqual(nearest_rank_latency(source), {"p50": 0.5, "p95": 1, "p99": 1})


if __name__ == "__main__":
    unittest.main()
