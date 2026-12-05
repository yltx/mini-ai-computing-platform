"""Deterministic discrete-event benchmark comparing GPU scheduling policies."""

from __future__ import annotations

import tempfile
from dataclasses import dataclass
from pathlib import Path

from app.config import DEFAULT_NODES, PlatformConfig
from app.db import DatabaseManager
from app.domain.models import SchedulingPolicy, TaskPriority, WorkloadType
from app.scheduler.engine import SchedulerEngine


@dataclass(frozen=True)
class WorkloadItem:
    arrival_sec: float
    name: str
    gpu_count: int
    duration_sec: float
    priority: TaskPriority = TaskPriority.NORMAL
    workload_type: WorkloadType = WorkloadType.INFERENCE


@dataclass(frozen=True)
class PolicyBenchmarkMetrics:
    policy: str
    makespan_sec: float
    avg_wait_sec: float
    max_wait_sec: float
    large_job_wait_sec: float
    avg_utilization_pct: float


DEFAULT_MIXED_TRACE: tuple[WorkloadItem, ...] = (
    # Initial staggered cluster load: long 2-GPU VLM service + four staggered 1-GPU jobs
    WorkloadItem(0.0, "seed-vlm-2gpu", 2, 32.0, TaskPriority.NORMAL, WorkloadType.INFERENCE),
    WorkloadItem(0.0, "seed-a0-1gpu", 1, 8.0, TaskPriority.NORMAL, WorkloadType.INFERENCE),
    WorkloadItem(0.0, "seed-a1-1gpu", 1, 12.0, TaskPriority.NORMAL, WorkloadType.INFERENCE),
    WorkloadItem(0.0, "seed-a2-1gpu", 1, 16.0, TaskPriority.NORMAL, WorkloadType.INFERENCE),
    WorkloadItem(0.0, "seed-a3-1gpu", 1, 20.0, TaskPriority.NORMAL, WorkloadType.INFERENCE),
    # 4-GPU distributed training job arrives while cluster is full
    WorkloadItem(2.0, "train-dit-4gpu", 4, 20.0, TaskPriority.NORMAL, WorkloadType.TRAINING),
    # Continuous stream of short 1-GPU agent-eval tasks (HoL in FIFO vs starvation in Best-Fit)
    WorkloadItem(7.0, "agent-eval-1", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(10.0, "agent-eval-2", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(13.0, "agent-eval-3", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(16.0, "agent-eval-4", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(19.0, "agent-eval-5", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(22.0, "agent-eval-6", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(25.0, "agent-eval-7", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
    WorkloadItem(28.0, "agent-eval-8", 1, 10.0, TaskPriority.NORMAL, WorkloadType.AGENT_EVAL),
)


def simulate_policy(
    policy: SchedulingPolicy,
    trace: tuple[WorkloadItem, ...] = DEFAULT_MIXED_TRACE,
) -> PolicyBenchmarkMetrics:
    """Simulate a workload trace against the real SchedulerEngine with virtual time."""
    current_time = 0.0

    def virtual_clock() -> float:
        return current_time

    with tempfile.TemporaryDirectory() as tmpdir:
        db_path = Path(tmpdir) / f"bench_{policy.value}.db"
        cfg = PlatformConfig(
            db_path=db_path,
            instance_id=f"bench-{policy.value}",
            default_policy=policy,
            starvation_guard_sec=15.0,
            enable_background_worker=False,
            initial_nodes=DEFAULT_NODES,
        )
        db = DatabaseManager(db_path)
        db.initialize(DEFAULT_NODES)
        try:
            engine = SchedulerEngine(db=db, config=cfg, clock=virtual_clock)

            pending_arrivals = list(sorted(trace, key=lambda w: w.arrival_sec))
            submitted_total = 0
            total_cluster_gpus = sum(gpus for _, gpus, _ in DEFAULT_NODES)
            gpu_busy_seconds = sum(w.gpu_count * w.duration_sec for w in trace)

            # Discrete-event stepping at 1.0s resolution up to max horizon
            for step in range(0, 500):
                current_time = float(step)

                while pending_arrivals and pending_arrivals[0].arrival_sec <= current_time:
                    item = pending_arrivals.pop(0)
                    engine.submit_task(
                        name=item.name,
                        gpu_count=item.gpu_count,
                        priority=item.priority,
                        workload_type=item.workload_type,
                        auto_complete_sec=item.duration_sec,
                    )
                    submitted_total += 1

                engine.tick_background()

                tasks = engine.list_tasks()
                if (
                    not pending_arrivals
                    and len(tasks) == submitted_total
                    and all(t.status.is_terminal for t in tasks)
                ):
                    break

            tasks = engine.list_tasks()
        finally:
            db.close()
        waits = [
            max(
                0.0,
                (t.started_at if t.started_at is not None else current_time) - t.created_at,
            )
            for t in tasks
        ]
        large_waits = [
            max(
                0.0,
                (t.started_at if t.started_at is not None else current_time) - t.created_at,
            )
            for t in tasks
            if t.gpu_count >= 4
        ]
        makespan = (
            max(
                (t.finished_at if t.finished_at is not None else current_time)
                for t in tasks
            )
            if tasks
            else 1.0
        )
        utilization = (
            (gpu_busy_seconds / (makespan * total_cluster_gpus)) * 100.0
            if makespan > 0
            else 0.0
        )

        return PolicyBenchmarkMetrics(
            policy=policy.value,
            makespan_sec=round(makespan, 2),
            avg_wait_sec=round(sum(waits) / len(waits), 2) if waits else 0.0,
            max_wait_sec=round(max(waits), 2) if waits else 0.0,
            large_job_wait_sec=round(max(large_waits), 2) if large_waits else 0.0,
            avg_utilization_pct=round(utilization, 1),
        )


def run_comparative_benchmark() -> list[dict[str, float | str]]:
    """Run FIFO, Best-Fit, and Best-Fit+Aging side by side on the canonical mixed trace."""
    results = [
        simulate_policy(SchedulingPolicy.FIFO),
        simulate_policy(SchedulingPolicy.BEST_FIT),
        simulate_policy(SchedulingPolicy.BEST_FIT_AGING),
    ]
    return [
        {
            "policy": r.policy,
            "makespan_sec": r.makespan_sec,
            "avg_wait_sec": r.avg_wait_sec,
            "max_wait_sec": r.max_wait_sec,
            "large_job_wait_sec": r.large_job_wait_sec,
            "avg_utilization_pct": r.avg_utilization_pct,
        }
        for r in results
    ]
