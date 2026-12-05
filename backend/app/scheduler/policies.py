"""Pluggable GPU placement & queue ordering policies (FIFO, Best-Fit, Best-Fit + Aging)."""

from __future__ import annotations

from dataclasses import dataclass

from app.domain.models import GpuNode, GpuTask, NodeStatus, SchedulingPolicy


@dataclass(frozen=True)
class PlacementPlan:
    task: GpuTask
    node_id: str
    slot_indices: tuple[int, ...]


@dataclass(frozen=True)
class DispatchPlanResult:
    placements: tuple[PlacementPlan, ...]
    reserved_nodes: dict[str, str]  # node_id -> reserving task_id


def effective_task_score(task: GpuTask, now: float, aging_rate_per_sec: float) -> float:
    """Compute dynamic scheduling score combining base priority and queue wait aging."""
    wait_sec = max(0.0, now - task.created_at)
    return task.priority.weight + wait_sec * aging_rate_per_sec


def select_node_for_task(
    gpu_count: int,
    candidate_nodes: list[GpuNode],
    working_free_slots: dict[str, list[int]],
    use_best_fit: bool,
) -> GpuNode | None:
    """Select a single physical node with at least `gpu_count` free slots.

    - Best-Fit minimizes `(free_slots - gpu_count, total_gpus, node_id)` so smaller
      jobs pack onto tighter nodes (`node-b` with 2 GPUs) instead of fragmenting
      large nodes (`node-a` with 4 GPUs).
    - First-Fit (used by baseline FIFO) selects in node order `(node_id)`.
    """
    eligible = [
        node
        for node in candidate_nodes
        if len(working_free_slots.get(node.node_id, ())) >= gpu_count
    ]
    if not eligible:
        return None

    if use_best_fit:
        eligible.sort(
            key=lambda n: (
                len(working_free_slots[n.node_id]) - gpu_count,
                n.total_gpus,
                n.node_id,
            )
        )
    else:
        eligible.sort(key=lambda n: n.node_id)
    return eligible[0]


def plan_dispatch(
    nodes: list[GpuNode],
    queued_tasks: list[GpuTask],
    policy: SchedulingPolicy,
    now: float,
    aging_rate_per_sec: float = 0.25,
    starvation_guard_sec: float = 20.0,
) -> DispatchPlanResult:
    """Compute conflict-free GPU slot placements for queued tasks under the chosen policy."""
    ready_nodes = [n for n in nodes if n.status is NodeStatus.READY]
    if not ready_nodes or not queued_tasks:
        return DispatchPlanResult(placements=(), reserved_nodes={})

    working_free: dict[str, list[int]] = {
        n.node_id: sorted(n.free_slot_indices) for n in ready_nodes
    }
    placements: list[PlacementPlan] = []
    reserved_nodes: dict[str, str] = {}

    if policy is SchedulingPolicy.FIFO:
        ordered = sorted(queued_tasks, key=lambda t: t.seq_id)
        for task in ordered:
            chosen = select_node_for_task(
                task.gpu_count, ready_nodes, working_free, use_best_fit=False
            )
            if chosen is None:
                # Strict FIFO stops at head-of-line when the oldest task cannot fit.
                break
            free_list = working_free[chosen.node_id]
            allocated = tuple(free_list[: task.gpu_count])
            del free_list[: task.gpu_count]
            placements.append(
                PlacementPlan(task=task, node_id=chosen.node_id, slot_indices=allocated)
            )
        return DispatchPlanResult(placements=tuple(placements), reserved_nodes={})

    if policy is SchedulingPolicy.BEST_FIT:
        ordered = sorted(queued_tasks, key=lambda t: (-t.priority.weight, t.seq_id))
        for task in ordered:
            chosen = select_node_for_task(
                task.gpu_count, ready_nodes, working_free, use_best_fit=True
            )
            if chosen is None:
                continue
            free_list = working_free[chosen.node_id]
            allocated = tuple(free_list[: task.gpu_count])
            del free_list[: task.gpu_count]
            placements.append(
                PlacementPlan(task=task, node_id=chosen.node_id, slot_indices=allocated)
            )
        return DispatchPlanResult(placements=tuple(placements), reserved_nodes={})

    # Default: BEST_FIT_AGING (Best-Fit placement + Priority Aging + Target-Node Reservation)
    ordered = sorted(
        queued_tasks,
        key=lambda t: (-effective_task_score(t, now, aging_rate_per_sec), t.seq_id),
    )
    for task in ordered:
        unreserved_nodes = [n for n in ready_nodes if n.node_id not in reserved_nodes]
        chosen = select_node_for_task(
            task.gpu_count, unreserved_nodes, working_free, use_best_fit=True
        )
        if chosen is not None:
            free_list = working_free[chosen.node_id]
            allocated = tuple(free_list[: task.gpu_count])
            del free_list[: task.gpu_count]
            placements.append(
                PlacementPlan(task=task, node_id=chosen.node_id, slot_indices=allocated)
            )
            continue

        # Anti-starvation: if a task has waited past threshold, reserve the single
        # most-available capable node so smaller arriving tasks cannot starve it forever.
        wait_sec = max(0.0, now - task.created_at)
        if wait_sec >= starvation_guard_sec:
            capable = [
                n
                for n in unreserved_nodes
                if n.total_gpus >= task.gpu_count
            ]
            if capable:
                capable.sort(
                    key=lambda n: (
                        -len(working_free[n.node_id]),
                        n.total_gpus,
                        n.node_id,
                    )
                )
                reserved_nodes[capable[0].node_id] = task.task_id

    return DispatchPlanResult(
        placements=tuple(placements),
        reserved_nodes=reserved_nodes,
    )


def diagnose_queue_reason(
    task: GpuTask,
    nodes: list[GpuNode],
    reserved_nodes: dict[str, str] | None = None,
) -> str:
    """Generate an operator-friendly explanation of why a QUEUED task is waiting."""
    ready_nodes = [n for n in nodes if n.status is NodeStatus.READY]
    if not ready_nodes:
        return "集群当前无处于 READY 状态的计算节点"

    total_free = sum(n.free_gpus for n in ready_nodes)
    max_single_free = max(n.free_gpus for n in ready_nodes)
    per_node = ", ".join(f"{n.node_id}: {n.free_gpus}/{n.total_gpus} 空闲" for n in ready_nodes)

    if max_single_free >= task.gpu_count:
        if reserved_nodes:
            for node_id, holder_task_id in reserved_nodes.items():
                if holder_task_id != task.task_id:
                    return (
                        f"节点 {node_id} 正为防饥饿高优任务 {holder_task_id} 预留排空"
                        f"（{per_node}）"
                    )
        return f"受队首任务顺序约束等待调度（{per_node}）"

    if total_free >= task.gpu_count:
        return (
            f"跨节点碎片受限：集群共空闲 {total_free} 卡（{per_node}），"
            f"但单任务需同一节点连续 {task.gpu_count} 卡"
        )

    return f"GPU 资源不足：需单节点 {task.gpu_count} 卡，当前空闲 {total_free} 卡（{per_node}）"
