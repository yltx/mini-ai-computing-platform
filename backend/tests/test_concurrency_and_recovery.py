"""Direction A tests: concurrent submissions, race safety, multi-replica leases, crash recovery."""

from __future__ import annotations

import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor

from app.domain.models import TaskStatus
from app.scheduler.engine import SchedulerEngine
from tests.conftest import ManualClock


def test_concurrent_submissions_never_over_allocate_gpus(
    engine: SchedulerEngine,
) -> None:
    """24 threads submitting tasks simultaneously must never exceed node GPU capacity."""
    worker_count = 24
    barrier = threading.Barrier(worker_count)

    def _submit_one(idx: int) -> str:
        barrier.wait()
        gpus = 2 if idx % 3 == 0 else 1
        task, _ = engine.submit_task(name=f"concurrent-job-{idx:02d}", gpu_count=gpus)
        return task.task_id

    with ThreadPoolExecutor(max_workers=worker_count) as pool:
        task_ids = list(pool.map(_submit_one, range(worker_count)))

    assert len(set(task_ids)) == worker_count

    snap = engine.get_cluster_snapshot()
    assert snap["summary"]["used_gpus"] == 6
    assert snap["summary"]["free_gpus"] == 0

    for node in snap["nodes"]:
        assert node["used_gpus"] <= node["total_gpus"]
        bound_slots = [s["allocated_task_id"] for s in node["slots"] if s["allocated_task_id"]]
        assert len(bound_slots) == node["used_gpus"]

    running = engine.list_tasks(status=TaskStatus.RUNNING)
    assert sum(t.gpu_count for t in running) == 6

    # Drain all tasks to completion and verify every task finishes & cluster returns to 6 free GPUs
    while True:
        active = engine.list_tasks(status=TaskStatus.RUNNING)
        if not active:
            break
        for t in active:
            engine.complete_task(t.task_id)

    final_snap = engine.get_cluster_snapshot()
    assert final_snap["summary"]["used_gpus"] == 0
    assert final_snap["summary"]["free_gpus"] == 6
    assert final_snap["summary"]["queued_tasks"] == 0
    assert final_snap["summary"]["completed_tasks"] == worker_count


def test_concurrent_complete_and_cancel_race_on_same_task(
    engine: SchedulerEngine,
) -> None:
    """Simultaneous complete + cancel calls on one running task must settle cleanly once."""
    t1, _ = engine.submit_task(name="race-target-4g", gpu_count=4)
    t2, _ = engine.submit_task(name="waiting-4g", gpu_count=4)
    assert t1.status is TaskStatus.RUNNING
    assert t2.status is TaskStatus.QUEUED

    barrier = threading.Barrier(8)
    outcomes: list[str] = []
    lock = threading.Lock()

    def _worker(idx: int) -> None:
        barrier.wait()
        try:
            if idx % 2 == 0:
                res = engine.complete_task(t1.task_id)
            else:
                res = engine.cancel_task(t1.task_id)
            with lock:
                outcomes.append(f"ok:{res.task.status.value}:noop={res.idempotent_noop}")
        except Exception as exc:
            with lock:
                outcomes.append(f"err:{type(exc).__name__}")

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(_worker, range(8)))

    assert len(outcomes) == 8
    t1_final, _ = engine.get_task_detail(t1.task_id)
    t2_final, _ = engine.get_task_detail(t2.task_id)
    assert t1_final.status in (TaskStatus.COMPLETED, TaskStatus.CANCELED)
    assert t2_final.status is TaskStatus.RUNNING
    assert t2_final.assigned_node == "node-a"

    snap = engine.get_cluster_snapshot()
    assert snap["summary"]["used_gpus"] == 4
    assert snap["summary"]["free_gpus"] == 2


def test_multi_replica_lease_fencing_and_failover(
    engine_factory: Callable[[str], SchedulerEngine],
    clock: ManualClock,
) -> None:
    """Only lease-holding replica runs background ticks; standby takes over on TTL expiry."""
    replica_a = engine_factory("replica-a")
    replica_b = engine_factory("replica-b")

    task, _ = replica_a.submit_task(
        name="auto-sim-job",
        gpu_count=2,
        auto_complete_sec=10.0,
    )
    assert task.status is TaskStatus.RUNNING

    # Replica A acquires epoch 1 lease; Replica B observes active leader and stays standby.
    lease_a, _ = replica_a.tick_background()
    lease_b, completed_b = replica_b.tick_background()
    assert lease_a.is_leader is True and lease_a.epoch == 1
    assert lease_b.is_leader is False and completed_b == []

    # Advance 11s (task runtime 10s elapsed, but Replica A's 15s lease has NOT expired yet).
    clock.advance(11.0)
    lease_b_mid, completed_b_mid = replica_b.tick_background()
    assert lease_b_mid.is_leader is False
    assert completed_b_mid == []

    # Simulate Replica A crash: advance another 5s so total 16s > 15s lease TTL.
    # Replica B now fences epoch 2, auto-completes the task, and releases GPUs!
    clock.advance(5.0)
    lease_b_takeover, completed_b_after = replica_b.tick_background()
    assert lease_b_takeover.is_leader is True
    assert lease_b_takeover.epoch == 2
    assert completed_b_after == [task.task_id]

    snap = replica_b.get_cluster_snapshot()
    assert snap["summary"]["used_gpus"] == 0
    assert snap["summary"]["completed_tasks"] == 1


def test_startup_reconciler_heals_orphan_slots_and_partial_allocations(
    engine_factory: Callable[[str], SchedulerEngine],
) -> None:
    """Reconciler recovers persisted state and heals crash-induced DB inconsistencies."""
    eng1 = engine_factory("instance-before-restart")
    t1, _ = eng1.submit_task(name="done-job", gpu_count=2)
    t2, _ = eng1.submit_task(name="corrupted-running-4g", gpu_count=4)
    t3, _ = eng1.submit_task(name="stranded-queued-2g", gpu_count=2)

    eng1.complete_task(t1.task_id)
    # At this point t3 took node-b (2 GPUs), t2 has node-a (4 GPUs).
    # Simulate crash corruption directly in SQLite:
    # 1) Put t3 back to QUEUED while leaving t1 falsely occupying node-b slot 0 (orphan slot)
    # 2) Strip 2 slots from RUNNING task t2 on node-a (partial slot mismatch: 2 != 4)
    with eng1.db.write_tx() as conn:
        conn.execute(
            "UPDATE gpu_slots SET allocated_task_id = NULL WHERE node_id = 'node-b'"
        )
        conn.execute(
            "UPDATE tasks SET status = 'QUEUED', assigned_node = NULL, assigned_gpus_json = '[]' "
            "WHERE task_id = ?",
            (t3.task_id,),
        )
        conn.execute(
            "UPDATE gpu_slots SET allocated_task_id = ? "
            "WHERE node_id = 'node-b' AND slot_index = 0",
            (t1.task_id,),
        )
        conn.execute(
            "UPDATE gpu_slots SET allocated_task_id = NULL "
            "WHERE node_id = 'node-a' AND slot_index IN (2, 3)"
        )

    # Boot fresh instance 2 and run startup reconciliation
    eng2 = engine_factory("instance-after-restart")
    report = eng2.reconcile()

    assert report.orphan_slots_released == 1
    assert report.inconsistent_running_tasks_healed == 1
    assert report.tasks_scheduled == 2  # Both healed t2 (4g->node-a) and stranded t3 (2g->node-b)!

    t2_after, t2_events = eng2.get_task_detail(t2.task_id)
    t3_after, _ = eng2.get_task_detail(t3.task_id)
    assert t2_after.status is TaskStatus.RUNNING and t2_after.assigned_node == "node-a"
    assert t3_after.status is TaskStatus.RUNNING and t3_after.assigned_node == "node-b"
    assert any(ev.event_type == "RECONCILED" for ev in t2_events)
