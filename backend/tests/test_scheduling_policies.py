"""Scheduling strategy tests: Best-Fit packing, priority/aging anti-starvation, and benchmark."""

from __future__ import annotations

import pytest
from httpx import AsyncClient

from app.domain.models import SchedulingPolicy, TaskPriority, TaskStatus
from app.scheduler.benchmark import simulate_policy
from app.scheduler.engine import SchedulerEngine
from tests.conftest import ManualClock


def test_best_fit_prevents_fragmentation_for_subsequent_large_job(
    engine: SchedulerEngine,
) -> None:
    """Submitting a 2-GPU task first packs onto node-b (2 GPUs), keeping node-a (4 GPUs) intact."""
    t_small, _ = engine.submit_task(name="infer-2g", gpu_count=2)
    assert t_small.status is TaskStatus.RUNNING
    assert t_small.assigned_node == "node-b"

    # Subsequent 4-GPU training job immediately starts on node-a (100% cluster utilization!)
    t_large, _ = engine.submit_task(name="train-4g", gpu_count=4)
    assert t_large.status is TaskStatus.RUNNING
    assert t_large.assigned_node == "node-a"


def test_anti_starvation_reservation_protects_waiting_4gpu_task(
    engine: SchedulerEngine,
    clock: ManualClock,
) -> None:
    """Starving 4-GPU task reserves node-a while still allowing 1-GPU backfill on node-b."""
    # Fill node-b with a 2-GPU task first, then fill node-a with four 1-GPU tasks
    tb, _ = engine.submit_task(name="occupy-b", gpu_count=2)
    ta = [engine.submit_task(name=f"occupy-a-{i}", gpu_count=1)[0] for i in range(4)]
    assert tb.assigned_node == "node-b"
    assert all(t.assigned_node == "node-a" for t in ta)

    # Submit 4-GPU training task at t=0 -> enters QUEUED
    t_big, _ = engine.submit_task(name="starving-4g", gpu_count=4, priority=TaskPriority.HIGH)
    assert t_big.status is TaskStatus.QUEUED

    # Advance 25s (>= 20s starvation_guard_sec) and free 1 GPU on node-a
    clock.advance(25.0)
    engine.complete_task(ta[0].task_id)

    # Submit a brand-new 1-GPU task -> MUST NOT steal node-a's freed GPU because node-a is reserved!
    t_late_1g, _ = engine.submit_task(name="late-1g", gpu_count=1)
    assert t_late_1g.status is TaskStatus.QUEUED
    assert t_late_1g.queue_reason is not None and "预留排空" in t_late_1g.queue_reason

    # Meanwhile, freeing node-b allows t_late_1g to backfill onto node-b without blocking!
    engine.complete_task(tb.task_id)
    t_late_reloaded, _ = engine.get_task_detail(t_late_1g.task_id)
    assert t_late_reloaded.status is TaskStatus.RUNNING
    assert t_late_reloaded.assigned_node == "node-b"

    # Once the remaining 3 tasks on node-a finish, t_big immediately launches on node-a!
    for t in ta[1:]:
        engine.complete_task(t.task_id)

    t_big_final, _ = engine.get_task_detail(t_big.task_id)
    assert t_big_final.status is TaskStatus.RUNNING
    assert t_big_final.assigned_node == "node-a"
    assert list(t_big_final.assigned_gpus) == [0, 1, 2, 3]


@pytest.mark.asyncio
async def test_comparative_benchmark_and_observability_endpoints(
    api_client: AsyncClient,
) -> None:
    """Verify policy benchmark comparison invariants plus /health and /metrics endpoints."""
    fifo = simulate_policy(SchedulingPolicy.FIFO)
    best_fit = simulate_policy(SchedulingPolicy.BEST_FIT)
    best_fit_aging = simulate_policy(SchedulingPolicy.BEST_FIT_AGING)

    # Best-Fit+Aging achieves faster makespan & higher utilization than HoL-blocked FIFO
    assert best_fit_aging.makespan_sec < fifo.makespan_sec
    assert best_fit_aging.avg_utilization_pct > fifo.avg_utilization_pct
    # Best-Fit+Aging prevents 4-GPU starvation compared to pure greedy Best-Fit
    assert best_fit_aging.large_job_wait_sec < best_fit.large_job_wait_sec

    bench_resp = await api_client.post("/api/v1/scheduler/benchmark")
    assert bench_resp.status_code == 200
    assert len(bench_resp.json()["results"]) == 3

    health = await api_client.get("/api/v1/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["total_gpus"] == 6

    metrics = await api_client.get("/api/v1/metrics")
    assert metrics.status_code == 200
    assert "mini_aicp_gpu_total 6" in metrics.text
    assert 'mini_aicp_node_gpu_total{node="node-a"} 4' in metrics.text
    assert 'mini_aicp_node_gpu_total{node="node-b"} 2' in metrics.text
