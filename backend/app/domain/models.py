"""Domain value objects and entities for GPU nodes, slots, tasks, and events."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum


class TaskStatus(StrEnum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    CANCELED = "CANCELED"

    @property
    def is_terminal(self) -> bool:
        return self in (TaskStatus.COMPLETED, TaskStatus.CANCELED)


class TaskPriority(StrEnum):
    LOW = "LOW"
    NORMAL = "NORMAL"
    HIGH = "HIGH"

    @property
    def weight(self) -> float:
        if self is TaskPriority.HIGH:
            return 30.0
        if self is TaskPriority.NORMAL:
            return 20.0
        return 10.0


class WorkloadType(StrEnum):
    TRAINING = "training"
    INFERENCE = "inference"
    AGENT_EVAL = "agent-eval"


class SchedulingPolicy(StrEnum):
    FIFO = "fifo"
    BEST_FIT = "best_fit"
    BEST_FIT_AGING = "best_fit_aging"


class NodeStatus(StrEnum):
    READY = "READY"
    CORDONED = "CORDONED"


@dataclass(frozen=True)
class GpuSlot:
    node_id: str
    slot_index: int
    allocated_task_id: str | None = None
    allocated_task_name: str | None = None
    workload_type: str | None = None
    allocated_at: float | None = None


@dataclass(frozen=True)
class GpuNode:
    node_id: str
    total_gpus: int
    gpu_model: str
    status: NodeStatus
    slots: tuple[GpuSlot, ...] = field(default_factory=tuple)

    @property
    def used_gpus(self) -> int:
        return sum(1 for slot in self.slots if slot.allocated_task_id is not None)

    @property
    def free_gpus(self) -> int:
        return self.total_gpus - self.used_gpus

    @property
    def free_slot_indices(self) -> list[int]:
        return [slot.slot_index for slot in self.slots if slot.allocated_task_id is None]


@dataclass(frozen=True)
class GpuTask:
    seq_id: int
    task_id: str
    name: str
    gpu_count: int
    priority: TaskPriority
    workload_type: WorkloadType
    status: TaskStatus
    assigned_node: str | None
    assigned_gpus: tuple[int, ...]
    auto_complete_sec: float | None
    version: int
    created_at: float
    started_at: float | None
    finished_at: float | None
    updated_at: float
    queue_reason: str | None = None
    idempotency_key: str | None = None


@dataclass(frozen=True)
class TaskEvent:
    event_id: int
    task_id: str
    event_type: str
    from_status: str | None
    to_status: str
    detail: str
    created_at: float


@dataclass(frozen=True)
class LeaseState:
    lease_name: str
    holder_id: str
    epoch: int
    expires_at: float
    is_leader: bool


@dataclass(frozen=True)
class ReconcileReport:
    orphan_slots_released: int
    inconsistent_running_tasks_healed: int
    tasks_scheduled: int
    cluster_revision: int


@dataclass(frozen=True)
class TransitionResult:
    task: GpuTask
    idempotent_noop: bool
    released_gpus: int
    scheduled_task_ids: tuple[str, ...]
    cluster_revision: int
