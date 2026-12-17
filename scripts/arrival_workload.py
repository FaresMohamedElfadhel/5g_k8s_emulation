"""Schedule constant-rate upload demands against a bounded client queue."""
import asyncio
import math
import time
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction


ARRIVAL_FIELDS = (
    "scheduled_offset_ms", "actual_schedule_offset_ms", "dispatch_started_offset_ms",
    "completed_offset_ms", "outcome_offset_ms", "scheduling_delay_ms", "queue_wait_ms",
    "upload_latency_ms", "demand_to_completion_ms", "pending_queue_depth",
    "active_uploads_at_arrival", "outcome", "sla_met",
)


def demand_count(rate, duration):
    """Number of offsets i/rate in the half-open interval [0, duration)."""
    return math.ceil(Fraction(str(rate)) * Fraction(str(duration)))


@dataclass
class Demand:
    index: int
    scheduled: float
    actual: float | None
    pending: int | None = None
    active: int | None = None


def milliseconds(seconds):
    return round(seconds * 1000, 3) if seconds is not None else None


def timings(origin, scheduled, actual, dispatch, completed):
    """Build relative monotonic times. Only a confirmed success has a completion."""
    return {
        "scheduled_offset_ms": milliseconds(scheduled - origin),
        "actual_schedule_offset_ms": milliseconds(actual - origin if actual is not None else None),
        "dispatch_started_offset_ms": milliseconds(dispatch - origin if dispatch is not None else None),
        "completed_offset_ms": milliseconds(completed - origin if completed is not None else None),
        "scheduling_delay_ms": milliseconds(actual - scheduled if actual is not None else None),
        "queue_wait_ms": milliseconds(dispatch - scheduled if dispatch is not None else None),
        "upload_latency_ms": milliseconds(completed - dispatch if completed is not None else None),
        "demand_to_completion_ms": milliseconds(completed - scheduled if completed is not None else None),
    }


class ArrivalRun:
    def __init__(self, args, origin, run_id, lookup, upload, write, latency_factory, *,
                 clock=time.monotonic, sleep=asyncio.sleep):
        self.args = args
        self.origin = origin
        self.end = origin + args.duration
        self.run_id = run_id
        self.planned = demand_count(args.rate, args.duration)
        self.lookup, self.upload, self.write = lookup, upload, write
        self.clock, self.sleep = clock, sleep
        self.queue = asyncio.Queue(maxsize=args.max_pending)
        self.active = 0
        self.next_index = 0
        self.counts = Counter()
        self.outcomes = Counter()
        self.latencies = {name: latency_factory() for name in (
            "scheduling_delay", "queue_wait", "upload_latency", "demand_to_completion",
        )}
        self.success_wait = self.success_schedule_delay = self.success_total_delay = 0.0

    def size(self, index):
        return self.args.sizes_bytes[index % len(self.args.sizes_bytes)]

    def record(self, demand, outcome, *, dispatch=None, completed=None, reply=None):
        observed = self.clock() if completed is None else completed
        measured = timings(self.origin, demand.scheduled, demand.actual, dispatch, completed)
        met = completed is not None and completed <= demand.scheduled + self.args.sla_ms / 1000
        self.outcomes[outcome] += 1
        self.counts["sla_met"] += met
        if demand.actual is not None:
            self.latencies["scheduling_delay"].add(demand.actual - demand.scheduled)
            self.counts["arrived_in_window"] += demand.actual < self.end
        if dispatch is not None:
            self.latencies["queue_wait"].add(dispatch - demand.scheduled)
            self.counts["dispatched"] += 1
            self.counts["dispatched_in_window"] += dispatch < self.end
        if completed is not None:
            self.latencies["upload_latency"].add(completed - dispatch)
            self.latencies["demand_to_completion"].add(completed - demand.scheduled)
            self.success_wait += dispatch - demand.scheduled
            self.success_schedule_delay += demand.actual - demand.scheduled
            self.success_total_delay += completed - demand.scheduled
            self.counts["successful_in_window"] += completed < self.end
            if completed < self.end:
                self.counts["successful_bytes_in_window"] += reply["bytes"]
        reply = reply or {
            "status": 0, "admission": "not_dispatched" if dispatch is None else "unknown",
            "upf_pod": "", "upf_active": 0, "bytes": 0, "failure": outcome, "detail": "",
        }
        self.write({
            "ue_id": f"ue-{self.run_id}-{demand.index + 1}", "request_id": f"{self.run_id}-{demand.index + 1}",
            "started_offset_ms": measured["dispatch_started_offset_ms"], "latency_ms": measured["upload_latency_ms"],
            "requested_bytes": self.size(demand.index), **reply, **measured,
            "outcome_offset_ms": milliseconds(observed - self.origin),
            "pending_queue_depth": demand.pending, "active_uploads_at_arrival": demand.active,
            "outcome": outcome, "sla_met": met,
        }, completed - dispatch if completed is not None else None)

    async def wait_until(self, scheduled):
        while (remaining := scheduled - self.clock()) > 0:
            await self.sleep(remaining)

    async def worker(self):
        while True:
            demand, session = await self.queue.get()
            try:
                if session[2] <= time.time():
                    self.record(demand, "ticket_expired")
                    continue
                dispatch = self.clock()
                self.active += 1
                self.counts["peak_active"] = max(self.counts["peak_active"], self.active)
                try:
                    reply = await self.upload(session, self.size(demand.index), f"{self.run_id}-{demand.index + 1}")
                except asyncio.CancelledError:
                    self.record(demand, "upload_interrupted", dispatch=dispatch)
                    raise
                except Exception:
                    self.record(demand, "upload_interrupted", dispatch=dispatch)
                    raise
                finally:
                    self.active -= 1
                failure = reply["failure"]
                self.record(demand, failure or "successful", dispatch=dispatch,
                            completed=None if failure else self.clock(), reply=reply)
            finally:
                self.queue.task_done()

    async def run(self):
        try:
            async with asyncio.TaskGroup() as group:
                workers = [group.create_task(self.worker()) for _ in range(self.args.concurrency)]
                for index in range(self.planned):
                    scheduled = self.origin + index / self.args.rate
                    await self.wait_until(scheduled)
                    actual = self.clock()
                    session = self.lookup(index)
                    depth = self.queue.qsize()
                    if session and not self.queue.full():
                        depth += 1
                    demand = Demand(index, scheduled, actual, depth, self.active)
                    self.counts["arrivals_at_active_limit"] += self.active >= self.args.concurrency
                    self.counts["peak_pending"] = max(self.counts["peak_pending"], depth)
                    self.counts["pending_at_last_arrival"] = depth
                    if not session:
                        self.record(demand, "registration_failed")
                    elif self.queue.full():
                        self.record(demand, "queue_overflow")
                    else:
                        self.queue.put_nowait((demand, session))
                    self.next_index = index + 1
                    # A delayed producer can catch up without monopolizing the event loop.
                    if actual >= scheduled + 1 / self.args.rate:
                        await self.sleep(0)
                await self.wait_until(self.end)
                await self.queue.join()
                for worker in workers:
                    worker.cancel()
        finally:
            while not self.queue.empty():
                demand, _ = self.queue.get_nowait()
                self.record(demand, "interrupted_before_dispatch")
                self.queue.task_done()
            for index in range(self.next_index, self.planned):
                self.record(Demand(index, self.origin + index / self.args.rate, None), "schedule_interrupted")

    def summary(self):
        counts = self.counts
        success = self.outcomes["successful"]
        dispatched = counts["dispatched"]
        duration = self.args.duration
        return {
            "arrival_process": "constant", "offered_rate_per_s": self.args.rate, "offered_window_s": duration,
            "scheduled_demands": self.planned, "recorded_outcomes": self.outcomes.total(),
            "actually_scheduled_demands": self.latencies["scheduling_delay"].count,
            "arrivals_in_window": counts["arrived_in_window"],
            "arrivals_per_s_in_window": counts["arrived_in_window"] / duration,
            "dispatched_demands": dispatched, "dispatches_in_window": counts["dispatched_in_window"],
            "dispatches_per_s_in_window": counts["dispatched_in_window"] / duration,
            "successful_demands": success, "successful_completions_in_window": counts["successful_in_window"],
            "successful_completions_per_s_in_window": counts["successful_in_window"] / duration,
            "successful_bytes_in_window": counts["successful_bytes_in_window"],
            "successful_payload_mib_per_s_in_window": counts["successful_bytes_in_window"] / (1024 ** 2 * duration),
            "failed_dispatched_demands": dispatched - success, "unserved_demands": self.planned - dispatched,
            "queue_overflow_drops": self.outcomes["queue_overflow"], "outcomes": dict(self.outcomes),
            "max_pending_configured": self.args.max_pending, "peak_pending": counts["peak_pending"],
            "pending_at_last_arrival": counts["pending_at_last_arrival"], "peak_active": counts["peak_active"],
            "arrivals_at_active_limit": counts["arrivals_at_active_limit"],
            "sla_deadline_ms": self.args.sla_ms, "sla_met_demands": counts["sla_met"],
            "sla_violations": self.planned - counts["sla_met"],
            "sla_success_pct": 100 * counts["sla_met"] / self.planned,
            "sla_violation_pct": 100 * (self.planned - counts["sla_met"]) / self.planned,
            "successful_delay_client_wait_pct": (
                100 * self.success_wait / self.success_total_delay if self.success_total_delay else None
            ),
            "successful_delay_scheduler_pct": (
                100 * self.success_schedule_delay / self.success_total_delay if self.success_total_delay else None
            ),
            **{name + "_ms": distribution.summary() for name, distribution in self.latencies.items()},
        }
