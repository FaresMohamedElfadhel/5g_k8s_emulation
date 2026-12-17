"""Run the shared generator in a disposable, resource-bounded core Job."""
import argparse
import asyncio
import json
import os
import subprocess
import time
import uuid
from contextlib import suppress
from pathlib import Path

from experiment import kube
from pod_metrics import LABEL, PodMonitor, upload_window_usage
from traffic_generator import arguments as generator_arguments, failed, positive_int

UE_URL = "http://ue.core.svc.cluster.local:8080"
UPF_UPLOAD_URL = "http://upf-a.slice-a.svc.cluster.local:8080/forward-upload"
RESOURCE = {
    "requests": {"cpu": "500m", "memory": "256Mi"},
    "limits": {"cpu": "3", "memory": "1Gi"},
}
DIRECTORY = "/tmp/capacity-results"
ARTIFACTS = ("summary.json", "uploads.csv", "registration-errors.csv", "client-usage.csv")
PID_FILE = "/tmp/capacity-generator-pid"
STOP_FILE = "/tmp/capacity-stop"


def job_manifest(name, image, path, workload, timeout, *, interruptible=False):
    upload_url = UPF_UPLOAD_URL if path == "direct" else UE_URL + "/upload"
    generator = 'python scripts/traffic_generator.py "$@"'
    if interruptible:
        # Kubernetes collapses each pair of '$' before the shell expands its PID.
        launch_child = f'echo "$$$$" > {PID_FILE}; test ! -e {STOP_FILE} && exec {generator}'
        generator = f'''sh -c '{launch_child}' generator "$@"'''
    launch = (
        "until test -f /tmp/capacity-start; do sleep 0.25; done; "
        f'{generator}; rc=$?; '
        'printf "LOAD_GENERATOR_EXIT=%s\\n" "$rc"; sleep 120; exit "$rc"'
    )
    labels = {LABEL.split("=")[0]: LABEL.split("=")[1], "app.kubernetes.io/name": "load-generator"}
    return {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": "core", "labels": labels},
        "spec": {"backoffLimit": 0, "activeDeadlineSeconds": timeout + 120, "ttlSecondsAfterFinished": 300,
                 "template": {"metadata": {"labels": labels}, "spec": {
                     "restartPolicy": "Never", "automountServiceAccountToken": False,
                     "terminationGracePeriodSeconds": 1,
                     "containers": [{
                         "name": "generator", "image": image, "imagePullPolicy": "Never",
                         "command": ["sh", "-c", launch, "generator"],
                         "args": [*workload, "--registration-base-url", UE_URL, "--upload-url", upload_url,
                                  "--output", DIRECTORY],
                         "env": [{"name": "LOADGEN_POD", "valueFrom": {"fieldRef": {"fieldPath": "metadata.name"}}}],
                         "resources": RESOURCE,
                     }],
                 }}},
    }


def pod_list(context, job):
    output = kube(context, "-n", "core", "get", "pods", "-l", f"batch.kubernetes.io/job-name={job}", "-o", "json")
    return json.loads(output.stdout)["items"]


async def ready_pod(context, job):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for pod in await asyncio.to_thread(pod_list, context, job):
            containers = pod["status"].get("containerStatuses", [])
            if any(item.get("ready") for item in containers):
                return pod["metadata"]["name"]
            if any(item.get("state", {}).get("terminated") for item in containers):
                raise RuntimeError(f"Generator terminated before readiness: {containers}")
        await asyncio.sleep(0.5)
    raise RuntimeError(f"Generator Job {job} had no Ready Pod after 60 seconds")


async def finish_log(context, pod, output, timeout):
    process = await asyncio.create_subprocess_exec(
        "kubectl", "--context", context, "-n", "core", "logs", "-f", pod,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        limit=1024 * 1024,
    )
    try:
        with output.open("wb") as log:
            async with asyncio.timeout(timeout):
                while line := await process.stdout.readline():
                    log.write(line)
                    log.flush()
                    if line.startswith(b"LOAD_GENERATOR_EXIT="):
                        return int(line.split(b"=", 1)[1])
        raise RuntimeError("Generator log stream ended before an exit marker")
    finally:
        if process.returncode is None:
            process.terminate()
        await process.wait()


async def finish_guarded_job(context, pod, output, timeout, monitor, evidence):
    log = asyncio.create_task(finish_log(context, pod, output, timeout))
    try:
        finished, _ = await asyncio.wait((monitor, log), return_when=asyncio.FIRST_COMPLETED)
        if monitor in finished and monitor.result():
            evidence["early_stop"] = "Pod instability"
            if not log.done():
                interrupt = f"""import os, signal
from pathlib import Path
Path({STOP_FILE!r}).touch()
pid_file = Path({PID_FILE!r})
pid = pid_file.read_text().strip() if pid_file.exists() else ''
if pid:
    os.kill(int(pid), signal.SIGINT)
"""
                result = await asyncio.to_thread(kube, context, "-n", "core", "exec", pod, "--", "python", "-c",
                                                 interrupt, check=False)
                if result.returncode:
                    raise RuntimeError(result.stderr.strip() or "Could not interrupt the generator")
                return await asyncio.wait_for(log, timeout=15)
        return await log
    finally:
        if not log.done():
            log.cancel()
            with suppress(asyncio.CancelledError):
                await log


def copy_artifacts(context, pod, directory):
    errors = {}
    for filename in ARTIFACTS:
        with (directory / filename).open("wb") as target:
            result = subprocess.run(
                ["kubectl", "--context", context, "-n", "core", "exec", pod, "--",
                 "cat", f"{DIRECTORY}/{filename}"],
                stdout=target, stderr=subprocess.PIPE, timeout=45, check=False,
                creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
            )
        if result.returncode:
            errors[filename] = result.stderr.decode(errors="replace").strip()
    return errors


async def run_job(context, image, path, directory, workload, timeout, *, study=False, stop_on_instability=False):
    job = "upf-load-" + uuid.uuid4().hex[:12]
    manifest = job_manifest(job, image, path, workload, timeout, interruptible=stop_on_instability)
    (directory / "job-manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    kube(context, "create", "-f", "-", input=json.dumps(manifest))
    monitor = PodMonitor(context, directory, time.monotonic(), generator_job=job, node_metrics=study)
    stop = asyncio.Event()
    task = None
    summary = None
    pod = None
    evidence = {"name": job}
    try:
        pod = await ready_pod(context, job)
        await monitor.sample("before")
        task = asyncio.create_task(monitor.run(stop, 5 if study else 1, phase="job",
                                              stop_on_instability=stop_on_instability))
        await asyncio.to_thread(kube, context, "-n", "core", "exec", pod, "--", "touch", "/tmp/capacity-start")
        log = directory / "job.log"
        if stop_on_instability:
            evidence["exit_code"] = await finish_guarded_job(context, pod, log, timeout, task, evidence)
        else:
            evidence["exit_code"] = await finish_log(context, pod, log, timeout)
        evidence["transfer_errors"] = await asyncio.to_thread(copy_artifacts, context, pod, directory)
        if "summary.json" not in evidence["transfer_errors"]:
            summary = json.loads((directory / "summary.json").read_text(encoding="utf-8"))
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as error:
        evidence["error"] = str(error) or type(error).__name__
    finally:
        try:
            stop.set()
            if task:
                await task
            if pod and "transfer_errors" not in evidence:
                try:
                    evidence["transfer_errors"] = await asyncio.to_thread(copy_artifacts, context, pod, directory)
                except (OSError, subprocess.SubprocessError) as error:
                    evidence["transfer_errors"] = {"interrupted_job": str(error)}
            if summary:
                monitor.upload_started_utc = summary.get("upload_started_utc")
                monitor.upload_finished_utc = summary.get("upload_finished_utc")
            await monitor.finish()
            evidence["pods"] = [pod["status"] for pod in await asyncio.to_thread(pod_list, context, job)]
            evidence["resource_monitoring"] = monitor.summary()
            if summary:
                summary.update(
                    metrics_samples=dict(monitor.usage), metrics_requested=True,
                    resource_monitoring=monitor.summary(), job_exit_code=evidence["exit_code"],
                    upload_window_usage=upload_window_usage(
                        directory / "pod-metrics.csv", monitor.upload_started_utc, monitor.upload_finished_utc,
                    ),
                )
                (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
        finally:
            result = await asyncio.to_thread(
                kube, context, "-n", "core", "delete", f"job/{job}", "--ignore-not-found",
                "--cascade=foreground", check=False,
            )
            evidence["cleanup"] = {"exit_code": result.returncode, "detail": result.stderr.strip()}
            (directory / "job-evidence.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    return summary, evidence


def main():
    parser = argparse.ArgumentParser(
        description=__doc__,
        epilog="Pass generator options after --, for example -- --ues 50 --concurrency 10 --rate 5.",
    )
    parser.add_argument("--context", default="minikube")
    parser.add_argument("--image", required=True, help="Generator image already loaded into Minikube")
    parser.add_argument("--path", choices=("direct", "via-ue"), default="direct")
    parser.add_argument("--job-timeout", type=positive_int, default=900)
    parser.add_argument("--output", type=Path, required=True, help="New local result directory")
    parser.add_argument("traffic", nargs=argparse.REMAINDER, help="Options for the shared generator")
    options = parser.parse_args()
    traffic = options.traffic[1:] if options.traffic[:1] == ["--"] else options.traffic
    if generator_arguments(traffic).context:
        parser.error("set --context before -- so the host can collect Pod metrics")
    options.output.mkdir(parents=True)
    summary, evidence = asyncio.run(run_job(
        options.context, options.image, options.path, options.output, traffic, options.job_timeout,
    ))
    print(f"Generator results written to {options.output}", flush=True)
    return int(not summary or failed(summary) or evidence.get("exit_code") != 0
               or bool(evidence.get("error") or evidence.get("transfer_errors") or evidence["cleanup"]["exit_code"]))


if __name__ == "__main__":
    raise SystemExit(main())
