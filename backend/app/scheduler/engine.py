"""Transactional GPU task scheduler engine with CAS, slot ownership, and reconciliation."""

from __future__ import annotations

import json
import sqlite3
import time
from collections.abc import Callable
from typing import Any

from app.config import PlatformConfig
from app.db import DatabaseManager
from app.domain.errors import (
    InvalidStateTransitionError,
    InvalidTaskSpecError,
    TaskNotFoundError,
    UnschedulableResourceError,
)
from app.domain.models import (
    GpuNode,
    GpuSlot,
    GpuTask,
    LeaseState,
    NodeStatus,
    ReconcileReport,
    SchedulingPolicy,
    TaskEvent,
    TaskPriority,
    TaskStatus,
    TransitionResult,
    WorkloadType,
)
from app.domain.state_machine import evaluate_user_transition
from app.scheduler.lease import SchedulerLeaseManager
from app.scheduler.policies import diagnose_queue_reason, plan_dispatch


class SchedulerEngine:
    """Authoritative coordinator for GPU node slots, task state transitions, and queueing."""

    def __init__(
        self,
        db: DatabaseManager,
        config: PlatformConfig,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self.db = db
        self.config = config
        self.clock = clock
        self.policy: SchedulingPolicy = config.default_policy
        self.lease_manager = SchedulerLeaseManager(
            instance_id=config.instance_id,
            ttl_sec=config.lease_ttl_sec,
        )
        self._listeners: list[Callable[[int], None]] = []

    def subscribe(self, callback: Callable[[int], None]) -> Callable[[], None]:
        """Register post-commit revision listener (used by SSE hub)."""
        self._listeners.append(callback)

        def _unsubscribe() -> None:
            if callback in self._listeners:
                self._listeners.remove(callback)

        return _unsubscribe

    def _notify_listeners(self, revision: int) -> None:
        for listener in list(self._listeners):
            listener(revision)

    # ── Public Read Operations ──────────────────────────────────────────

    def get_cluster_snapshot(self) -> dict[str, Any]:
        now = self.clock()
        with self.db.read_conn() as conn:
            nodes = self._load_nodes(conn)
            tasks = self._load_tasks(conn, nodes=nodes, now=now)
            lease = self.lease_manager.read_lease(conn, now=now)
            meta = self._load_meta(conn)

        total_gpus = sum(n.total_gpus for n in nodes)
        used_gpus = sum(n.used_gpus for n in nodes)
        free_gpus = total_gpus - used_gpus
        counts = {status.value: 0 for status in TaskStatus}
        for t in tasks:
            counts[t.status.value] += 1

        return {
            "cluster_revision": int(meta.get("cluster_revision", "1")),
            "instance_id": self.config.instance_id,
            "policy": self.policy.value,
            "lease": {
                "lease_name": lease.lease_name,
                "holder_id": lease.holder_id,
                "epoch": lease.epoch,
                "expires_at": lease.expires_at,
                "is_leader": lease.is_leader,
            },
            "summary": {
                "total_nodes": len(nodes),
                "ready_nodes": sum(1 for n in nodes if n.status is NodeStatus.READY),
                "total_gpus": total_gpus,
                "used_gpus": used_gpus,
                "free_gpus": free_gpus,
                "utilization_pct": round(
                    (used_gpus / total_gpus * 100.0) if total_gpus else 0.0, 1
                ),
                "queued_tasks": counts[TaskStatus.QUEUED.value],
                "running_tasks": counts[TaskStatus.RUNNING.value],
                "completed_tasks": counts[TaskStatus.COMPLETED.value],
                "canceled_tasks": counts[TaskStatus.CANCELED.value],
                "schedule_cycles_total": int(meta.get("schedule_cycles_total", "0")),
                "reconcile_runs_total": int(meta.get("reconcile_runs_total", "0")),
            },
            "nodes": [self._serialize_node(n) for n in nodes],
        }

    def list_tasks(
        self,
        status: TaskStatus | None = None,
        priority: TaskPriority | None = None,
        search: str | None = None,
    ) -> list[GpuTask]:
        now = self.clock()
        with self.db.read_conn() as conn:
            nodes = self._load_nodes(conn)
            tasks = self._load_tasks(conn, nodes=nodes, now=now)

        filtered = tasks
        if status is not None:
            filtered = [t for t in filtered if t.status is status]
        if priority is not None:
            filtered = [t for t in filtered if t.priority is priority]
        if search:
            needle = search.strip().lower()
            if needle:
                filtered = [
                    t
                    for t in filtered
                    if needle in t.name.lower() or needle in t.task_id.lower()
                ]
        return filtered

    def get_task_detail(self, task_id: str) -> tuple[GpuTask, list[TaskEvent]]:
        now = self.clock()
        with self.db.read_conn() as conn:
            nodes = self._load_nodes(conn)
            task = self._load_single_task(conn, task_id, nodes=nodes, now=now)
            if task is None:
                raise TaskNotFoundError(task_id)
            events = self._load_task_events(conn, task_id)
        return task, events

    def set_policy(self, policy: SchedulingPolicy) -> int:
        now = self.clock()
        with self.db.write_tx() as conn:
            self.policy = policy
            self._dispatch_queued_in_tx(conn, now=now)
            revision = self._bump_revision(conn)
        self._notify_listeners(revision)
        return revision

    # ── Public Write Operations ─────────────────────────────────────────

    def submit_task(
        self,
        name: str,
        gpu_count: int,
        priority: TaskPriority = TaskPriority.NORMAL,
        workload_type: WorkloadType = WorkloadType.TRAINING,
        auto_complete_sec: float | None = None,
        idempotency_key: str | None = None,
    ) -> tuple[GpuTask, int]:
        cleaned_name = name.strip() if isinstance(name, str) else ""
        if not cleaned_name:
            raise InvalidTaskSpecError("任务名称不能为空。", code="EMPTY_TASK_NAME")
        if len(cleaned_name) > 120:
            raise InvalidTaskSpecError(
                "任务名称长度不能超过 120 个字符。",
                code="TASK_NAME_TOO_LONG",
            )

        if isinstance(gpu_count, bool) or not isinstance(gpu_count, int) or gpu_count <= 0:
            raise InvalidTaskSpecError(
                "申请 GPU 数量必须为大于等于 1 的正整数。",
                code="INVALID_GPU_COUNT",
            )

        if auto_complete_sec is not None:
            if auto_complete_sec <= 0 or auto_complete_sec > 86400:
                raise InvalidTaskSpecError(
                    "模拟自动完成时长必须在 (0, 86400] 秒范围内。",
                    code="INVALID_AUTO_COMPLETE_SEC",
                )

        cleaned_idem = idempotency_key.strip() if idempotency_key else None
        now = self.clock()

        with self.db.write_tx() as conn:
            if cleaned_idem:
                existing_row = conn.execute(
                    "SELECT task_id FROM tasks WHERE idempotency_key = ?",
                    (cleaned_idem,),
                ).fetchone()
                if existing_row is not None:
                    nodes = self._load_nodes(conn)
                    existing_task = self._load_single_task(
                        conn, str(existing_row["task_id"]), nodes=nodes, now=now
                    )
                    assert existing_task is not None
                    rev = self._get_int_meta(conn, "cluster_revision", 1)
                    return existing_task, rev

            max_row = conn.execute(
                "SELECT COALESCE(MAX(total_gpus), 0) AS max_gpus FROM gpu_nodes"
            ).fetchone()
            max_node_gpus = int(max_row["max_gpus"]) if max_row is not None else 0
            if gpu_count > max_node_gpus:
                raise UnschedulableResourceError(
                    requested_gpus=gpu_count,
                    max_node_gpus=max_node_gpus,
                )

            task_seq = self._next_meta_counter(conn, "next_task_seq")
            task_id = f"task-{task_seq:04d}"

            conn.execute(
                """
                INSERT INTO tasks(
                    task_id, idempotency_key, name, gpu_count, priority, workload_type,
                    status, assigned_node, assigned_gpus_json, auto_complete_sec,
                    version, created_at, started_at, finished_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, 'QUEUED', NULL, '[]', ?, 1, ?, NULL, NULL, ?)
                """,
                (
                    task_id,
                    cleaned_idem,
                    cleaned_name,
                    gpu_count,
                    priority.value,
                    workload_type.value,
                    auto_complete_sec,
                    now,
                    now,
                ),
            )
            self._append_event(
                conn,
                task_id=task_id,
                event_type="SUBMITTED",
                from_status=None,
                to_status=TaskStatus.QUEUED.value,
                detail=f"提交任务：{cleaned_name}（需求 {gpu_count} GPU，优先级 {priority.value}）",
                now=now,
            )

            self._dispatch_queued_in_tx(conn, now=now)
            revision = self._bump_revision(conn)

            nodes = self._load_nodes(conn)
            final_task = self._load_single_task(conn, task_id, nodes=nodes, now=now)
            assert final_task is not None

        self._notify_listeners(revision)
        return final_task, revision

    def complete_task(self, task_id: str) -> TransitionResult:
        return self._transition_task(task_id=task_id, target_status=TaskStatus.COMPLETED)

    def cancel_task(self, task_id: str) -> TransitionResult:
        return self._transition_task(task_id=task_id, target_status=TaskStatus.CANCELED)

    def reconcile(self) -> ReconcileReport:
        """Verify and heal task <-> GPU slot invariants on startup or manual trigger."""
        now = self.clock()
        changed = False
        with self.db.write_tx() as conn:
            self.lease_manager.try_acquire_or_renew_in_tx(conn, now=now)

            # 1. Release any GPU slots still referencing COMPLETED or CANCELED tasks.
            orphan_cur = conn.execute(
                """
                UPDATE gpu_slots
                SET allocated_task_id = NULL, allocated_at = NULL
                WHERE allocated_task_id IN (
                    SELECT task_id FROM tasks WHERE status IN ('COMPLETED', 'CANCELED')
                )
                """
            )
            orphan_released = orphan_cur.rowcount
            if orphan_released > 0:
                changed = True

            # 2. Heal RUNNING tasks whose live allocated slot count diverges from gpu_count.
            bad_running_rows = conn.execute(
                """
                SELECT t.task_id, t.gpu_count, t.version, COUNT(s.slot_index) AS actual_slots
                FROM tasks t
                LEFT JOIN gpu_slots s ON s.allocated_task_id = t.task_id
                WHERE t.status = 'RUNNING'
                GROUP BY t.task_id
                HAVING actual_slots != t.gpu_count
                """
            ).fetchall()

            healed_count = 0
            for row in bad_running_rows:
                tid = str(row["task_id"])
                actual_slots = int(row["actual_slots"])
                expected_slots = int(row["gpu_count"])
                conn.execute(
                    """
                    UPDATE gpu_slots
                    SET allocated_task_id = NULL, allocated_at = NULL
                    WHERE allocated_task_id = ?
                    """,
                    (tid,),
                )
                conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'QUEUED',
                        assigned_node = NULL,
                        assigned_gpus_json = '[]',
                        started_at = NULL,
                        updated_at = ?,
                        version = version + 1
                    WHERE task_id = ?
                    """,
                    (now, tid),
                )
                self._append_event(
                    conn,
                    task_id=tid,
                    event_type="RECONCILED",
                    from_status=TaskStatus.RUNNING.value,
                    to_status=TaskStatus.QUEUED.value,
                    detail=(
                        f"启动对账检测到卡槽不一致（记录 RUNNING 需 {expected_slots} 卡，"
                        f"实际绑定 {actual_slots} 卡），已安全回收并重新入队"
                    ),
                    now=now,
                )
                healed_count += 1
                changed = True

            # 3. Dispatch any schedulable QUEUED tasks.
            scheduled_ids = self._dispatch_queued_in_tx(conn, now=now)
            if scheduled_ids:
                changed = True

            self._next_meta_counter(conn, "reconcile_runs_total")
            revision = (
                self._bump_revision(conn)
                if changed
                else self._get_int_meta(conn, "cluster_revision", 1)
            )

        if changed:
            self._notify_listeners(revision)

        return ReconcileReport(
            orphan_slots_released=orphan_released,
            inconsistent_running_tasks_healed=healed_count,
            tasks_scheduled=len(scheduled_ids),
            cluster_revision=revision,
        )

    def tick_background(self) -> tuple[LeaseState, list[str]]:
        """Renew leader lease and auto-complete expired simulated tasks if leader."""
        now = self.clock()
        completed_ids: list[str] = []
        revision: int | None = None

        with self.db.write_tx() as conn:
            lease = self.lease_manager.try_acquire_or_renew_in_tx(conn, now=now)
            if not lease.is_leader:
                return lease, []

            due_rows = conn.execute(
                """
                SELECT task_id, version
                FROM tasks
                WHERE status = 'RUNNING'
                  AND auto_complete_sec IS NOT NULL
                  AND started_at IS NOT NULL
                  AND (started_at + auto_complete_sec) <= ?
                ORDER BY seq_id ASC
                """,
                (now,),
            ).fetchall()

            for row in due_rows:
                tid = str(row["task_id"])
                ver = int(row["version"])
                cur = conn.execute(
                    """
                    UPDATE tasks
                    SET status = 'COMPLETED',
                        finished_at = ?,
                        updated_at = ?,
                        version = version + 1
                    WHERE task_id = ? AND status = 'RUNNING' AND version = ?
                    """,
                    (now, now, tid, ver),
                )
                if cur.rowcount == 1:
                    conn.execute(
                        """
                        UPDATE gpu_slots
                        SET allocated_task_id = NULL, allocated_at = NULL
                        WHERE allocated_task_id = ?
                        """,
                        (tid,),
                    )
                    self._append_event(
                        conn,
                        task_id=tid,
                        event_type="COMPLETED",
                        from_status=TaskStatus.RUNNING.value,
                        to_status=TaskStatus.COMPLETED.value,
                        detail="模拟执行器到达预设运行时长，自动完成并释放 GPU",
                        now=now,
                    )
                    completed_ids.append(tid)

            scheduled_ids = self._dispatch_queued_in_tx(conn, now=now)
            if completed_ids or scheduled_ids:
                revision = self._bump_revision(conn)

        if revision is not None:
            self._notify_listeners(revision)
        return lease, completed_ids

    def reset_demo_state(self) -> int:
        """Clear all tasks and free all GPU slots back to clean initial cluster state."""
        now = self.clock()
        with self.db.write_tx() as conn:
            conn.execute("UPDATE gpu_slots SET allocated_task_id = NULL, allocated_at = NULL")
            conn.execute("DELETE FROM task_events")
            conn.execute("DELETE FROM tasks")
            conn.execute("UPDATE cluster_meta SET value = '1' WHERE key = 'next_task_seq'")
            self.lease_manager.try_acquire_or_renew_in_tx(conn, now=now)
            revision = self._bump_revision(conn)
        self._notify_listeners(revision)
        return revision

    # ── Internal Transactional Helpers ──────────────────────────────────

    def _transition_task(self, task_id: str, target_status: TaskStatus) -> TransitionResult:
        now = self.clock()
        with self.db.write_tx() as conn:
            row = conn.execute(
                "SELECT task_id, status, version, assigned_node FROM tasks WHERE task_id = ?",
                (task_id,),
            ).fetchone()
            if row is None:
                raise TaskNotFoundError(task_id)

            current_status = TaskStatus(str(row["status"]))
            current_version = int(row["version"])
            assigned_node = str(row["assigned_node"]) if row["assigned_node"] else None

            decision = evaluate_user_transition(
                task_id=task_id,
                current_status=current_status,
                target_status=target_status,
            )

            if decision.is_idempotent_noop:
                nodes = self._load_nodes(conn)
                existing = self._load_single_task(conn, task_id, nodes=nodes, now=now)
                assert existing is not None
                rev = self._get_int_meta(conn, "cluster_revision", 1)
                return TransitionResult(
                    task=existing,
                    idempotent_noop=True,
                    released_gpus=0,
                    scheduled_task_ids=(),
                    cluster_revision=rev,
                )

            # Optimistic CAS guard ensuring concurrent mutations cannot race.
            upd = conn.execute(
                """
                UPDATE tasks
                SET status = ?,
                    finished_at = ?,
                    updated_at = ?,
                    version = version + 1
                WHERE task_id = ? AND status = ? AND version = ?
                """,
                (
                    target_status.value,
                    now,
                    now,
                    task_id,
                    current_status.value,
                    current_version,
                ),
            )
            if upd.rowcount != 1:
                raise InvalidStateTransitionError(
                    task_id=task_id,
                    current_status=current_status.value,
                    action=target_status.value.lower(),
                )

            released_gpus = 0
            if decision.should_release_gpus:
                rel = conn.execute(
                    """
                    UPDATE gpu_slots
                    SET allocated_task_id = NULL, allocated_at = NULL
                    WHERE allocated_task_id = ?
                    """,
                    (task_id,),
                )
                released_gpus = rel.rowcount

            action_label = "完成" if target_status is TaskStatus.COMPLETED else "取消"
            release_note = (
                f"，释放 {assigned_node} 上 {released_gpus} 张 GPU"
                if released_gpus > 0
                else "（未占用物理 GPU 卡槽）"
            )
            self._append_event(
                conn,
                task_id=task_id,
                event_type=target_status.value,
                from_status=current_status.value,
                to_status=target_status.value,
                detail=f"任务已{action_label}{release_note}",
                now=now,
            )

            scheduled_ids = self._dispatch_queued_in_tx(conn, now=now)
            revision = self._bump_revision(conn)

            nodes = self._load_nodes(conn)
            updated_task = self._load_single_task(conn, task_id, nodes=nodes, now=now)
            assert updated_task is not None

        self._notify_listeners(revision)
        return TransitionResult(
            task=updated_task,
            idempotent_noop=False,
            released_gpus=released_gpus,
            scheduled_task_ids=scheduled_ids,
            cluster_revision=revision,
        )

    def _dispatch_queued_in_tx(self, conn: sqlite3.Connection, now: float) -> tuple[str, ...]:
        """Run one atomic scheduling pass for waiting QUEUED tasks."""
        nodes = self._load_nodes(conn)
        queued = self._load_queued_tasks_raw(conn)
        if not queued:
            return ()

        plan = plan_dispatch(
            nodes=nodes,
            queued_tasks=queued,
            policy=self.policy,
            now=now,
            aging_rate_per_sec=self.config.aging_rate_per_sec,
            starvation_guard_sec=self.config.starvation_guard_sec,
        )
        if not plan.placements:
            return ()

        scheduled_ids: list[str] = []
        for item in plan.placements:
            task = item.task
            slots_json = json.dumps(list(item.slot_indices))
            task_upd = conn.execute(
                """
                UPDATE tasks
                SET status = 'RUNNING',
                    assigned_node = ?,
                    assigned_gpus_json = ?,
                    started_at = ?,
                    updated_at = ?,
                    version = version + 1
                WHERE task_id = ? AND status = 'QUEUED' AND version = ?
                """,
                (
                    item.node_id,
                    slots_json,
                    now,
                    now,
                    task.task_id,
                    task.version,
                ),
            )
            if task_upd.rowcount != 1:
                raise RuntimeError(f"CAS conflict while dispatching queued task {task.task_id}")

            for slot_idx in item.slot_indices:
                slot_upd = conn.execute(
                    """
                    UPDATE gpu_slots
                    SET allocated_task_id = ?, allocated_at = ?
                    WHERE node_id = ? AND slot_index = ? AND allocated_task_id IS NULL
                    """,
                    (task.task_id, now, item.node_id, slot_idx),
                )
                if slot_upd.rowcount != 1:
                    raise RuntimeError(
                        f"GPU slot {item.node_id}[{slot_idx}] already occupied during dispatch"
                    )

            slot_list_text = ", ".join(f"GPU-{idx}" for idx in item.slot_indices)
            detail_msg = (
                f"调度成功：分配至节点 {item.node_id} [{slot_list_text}]"
                f"（策略: {self.policy.value}）"
            )
            self._append_event(
                conn,
                task_id=task.task_id,
                event_type="SCHEDULED",
                from_status=TaskStatus.QUEUED.value,
                to_status=TaskStatus.RUNNING.value,
                detail=detail_msg,
                now=now,
            )
            scheduled_ids.append(task.task_id)

        self._next_meta_counter(conn, "schedule_cycles_total")
        return tuple(scheduled_ids)

    # ── SQL Hydration & Metadata Helpers ────────────────────────────────

    def _load_nodes(self, conn: sqlite3.Connection) -> list[GpuNode]:
        node_rows = conn.execute(
            "SELECT node_id, total_gpus, gpu_model, status FROM gpu_nodes ORDER BY node_id ASC"
        ).fetchall()
        slot_rows = conn.execute(
            """
            SELECT s.node_id, s.slot_index, s.allocated_task_id, s.allocated_at,
                   t.name AS task_name, t.workload_type AS workload_type
            FROM gpu_slots s
            LEFT JOIN tasks t ON t.task_id = s.allocated_task_id
            ORDER BY s.node_id ASC, s.slot_index ASC
            """
        ).fetchall()

        slots_by_node: dict[str, list[GpuSlot]] = {str(r["node_id"]): [] for r in node_rows}
        for s in slot_rows:
            nid = str(s["node_id"])
            alloc_tid = str(s["allocated_task_id"]) if s["allocated_task_id"] else None
            alloc_at = float(s["allocated_at"]) if s["allocated_at"] is not None else None
            slots_by_node.setdefault(nid, []).append(
                GpuSlot(
                    node_id=nid,
                    slot_index=int(s["slot_index"]),
                    allocated_task_id=alloc_tid,
                    allocated_task_name=str(s["task_name"]) if s["task_name"] else None,
                    workload_type=str(s["workload_type"]) if s["workload_type"] else None,
                    allocated_at=alloc_at,
                )
            )

        return [
            GpuNode(
                node_id=str(r["node_id"]),
                total_gpus=int(r["total_gpus"]),
                gpu_model=str(r["gpu_model"]),
                status=NodeStatus(str(r["status"])),
                slots=tuple(slots_by_node.get(str(r["node_id"]), ())),
            )
            for r in node_rows
        ]

    def _load_queued_tasks_raw(self, conn: sqlite3.Connection) -> list[GpuTask]:
        rows = conn.execute(
            "SELECT * FROM tasks WHERE status = 'QUEUED' ORDER BY seq_id ASC"
        ).fetchall()
        return [self._row_to_task(r, queue_reason=None) for r in rows]

    def _load_tasks(
        self,
        conn: sqlite3.Connection,
        nodes: list[GpuNode],
        now: float,
    ) -> list[GpuTask]:
        rows = conn.execute("SELECT * FROM tasks ORDER BY seq_id DESC").fetchall()
        queued_raw = [
            self._row_to_task(r, queue_reason=None)
            for r in reversed(rows)
            if str(r["status"]) == TaskStatus.QUEUED.value
        ]
        reserved: dict[str, str] = {}
        if queued_raw:
            plan = plan_dispatch(
                nodes=nodes,
                queued_tasks=queued_raw,
                policy=self.policy,
                now=now,
                aging_rate_per_sec=self.config.aging_rate_per_sec,
                starvation_guard_sec=self.config.starvation_guard_sec,
            )
            reserved = plan.reserved_nodes

        result: list[GpuTask] = []
        for r in rows:
            base = self._row_to_task(r, queue_reason=None)
            if base.status is TaskStatus.QUEUED:
                reason = diagnose_queue_reason(base, nodes=nodes, reserved_nodes=reserved)
                base = self._row_to_task(r, queue_reason=reason)
            result.append(base)
        return result

    def _load_single_task(
        self,
        conn: sqlite3.Connection,
        task_id: str,
        nodes: list[GpuNode],
        now: float,
    ) -> GpuTask | None:
        row = conn.execute("SELECT * FROM tasks WHERE task_id = ?", (task_id,)).fetchone()
        if row is None:
            return None
        base = self._row_to_task(row, queue_reason=None)
        if base.status is TaskStatus.QUEUED:
            queued_raw = self._load_queued_tasks_raw(conn)
            plan = plan_dispatch(
                nodes=nodes,
                queued_tasks=queued_raw,
                policy=self.policy,
                now=now,
                aging_rate_per_sec=self.config.aging_rate_per_sec,
                starvation_guard_sec=self.config.starvation_guard_sec,
            )
            reason = diagnose_queue_reason(base, nodes=nodes, reserved_nodes=plan.reserved_nodes)
            return self._row_to_task(row, queue_reason=reason)
        return base

    def _load_task_events(self, conn: sqlite3.Connection, task_id: str) -> list[TaskEvent]:
        rows = conn.execute(
            """
            SELECT event_id, task_id, event_type, from_status, to_status, detail, created_at
            FROM task_events
            WHERE task_id = ?
            ORDER BY event_id ASC
            """,
            (task_id,),
        ).fetchall()
        return [
            TaskEvent(
                event_id=int(r["event_id"]),
                task_id=str(r["task_id"]),
                event_type=str(r["event_type"]),
                from_status=str(r["from_status"]) if r["from_status"] else None,
                to_status=str(r["to_status"]),
                detail=str(r["detail"]),
                created_at=float(r["created_at"]),
            )
            for r in rows
        ]

    def _row_to_task(self, row: sqlite3.Row, queue_reason: str | None) -> GpuTask:
        raw_gpus = json.loads(str(row["assigned_gpus_json"]))
        return GpuTask(
            seq_id=int(row["seq_id"]),
            task_id=str(row["task_id"]),
            name=str(row["name"]),
            gpu_count=int(row["gpu_count"]),
            priority=TaskPriority(str(row["priority"])),
            workload_type=WorkloadType(str(row["workload_type"])),
            status=TaskStatus(str(row["status"])),
            assigned_node=str(row["assigned_node"]) if row["assigned_node"] else None,
            assigned_gpus=tuple(int(x) for x in raw_gpus),
            auto_complete_sec=(
                float(row["auto_complete_sec"]) if row["auto_complete_sec"] is not None else None
            ),
            version=int(row["version"]),
            created_at=float(row["created_at"]),
            started_at=float(row["started_at"]) if row["started_at"] is not None else None,
            finished_at=float(row["finished_at"]) if row["finished_at"] is not None else None,
            updated_at=float(row["updated_at"]),
            queue_reason=queue_reason,
            idempotency_key=str(row["idempotency_key"]) if row["idempotency_key"] else None,
        )

    def _append_event(
        self,
        conn: sqlite3.Connection,
        task_id: str,
        event_type: str,
        from_status: str | None,
        to_status: str,
        detail: str,
        now: float,
    ) -> None:
        conn.execute(
            """
            INSERT INTO task_events(task_id, event_type, from_status, to_status, detail, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (task_id, event_type, from_status, to_status, detail, now),
        )

    def _load_meta(self, conn: sqlite3.Connection) -> dict[str, str]:
        rows = conn.execute("SELECT key, value FROM cluster_meta").fetchall()
        return {str(r["key"]): str(r["value"]) for r in rows}

    def _get_int_meta(self, conn: sqlite3.Connection, key: str, default: int = 0) -> int:
        row = conn.execute("SELECT value FROM cluster_meta WHERE key = ?", (key,)).fetchone()
        return int(row["value"]) if row is not None else default

    def _next_meta_counter(self, conn: sqlite3.Connection, key: str) -> int:
        current = self._get_int_meta(conn, key, 0)
        nxt = current + 1
        conn.execute(
            "INSERT OR REPLACE INTO cluster_meta(key, value) VALUES (?, ?)",
            (key, str(nxt)),
        )
        return current

    def _bump_revision(self, conn: sqlite3.Connection) -> int:
        current = self._get_int_meta(conn, "cluster_revision", 1)
        nxt = current + 1
        conn.execute(
            "INSERT OR REPLACE INTO cluster_meta(key, value) VALUES ('cluster_revision', ?)",
            (str(nxt),),
        )
        return nxt

    @staticmethod
    def _serialize_node(node: GpuNode) -> dict[str, Any]:
        return {
            "node_id": node.node_id,
            "total_gpus": node.total_gpus,
            "used_gpus": node.used_gpus,
            "free_gpus": node.free_gpus,
            "gpu_model": node.gpu_model,
            "status": node.status.value,
            "slots": [
                {
                    "slot_index": s.slot_index,
                    "allocated_task_id": s.allocated_task_id,
                    "allocated_task_name": s.allocated_task_name,
                    "workload_type": s.workload_type,
                    "allocated_at": s.allocated_at,
                }
                for s in node.slots
            ],
        }
