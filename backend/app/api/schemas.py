"""Pydantic v2 API DTO contracts."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, StrictInt

from app.domain.models import (
    GpuTask,
    SchedulingPolicy,
    TaskEvent,
    TaskPriority,
    TaskStatus,
    WorkloadType,
)


class ErrorDetailDto(BaseModel):
    code: str
    message: str


class ErrorEnvelopeDto(BaseModel):
    error: ErrorDetailDto


class SubmitTaskRequestDto(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(..., description="任务名称")
    gpu_count: StrictInt = Field(..., description="申请单节点独占 GPU 卡数")
    priority: TaskPriority = Field(default=TaskPriority.NORMAL, description="任务优先级")
    workload_type: WorkloadType = Field(default=WorkloadType.TRAINING, description="工作负载类型")
    auto_complete_sec: float | None = Field(
        default=None,
        description="可选：模拟执行器自动完成秒数（为空则手动完成）",
    )
    idempotency_key: str | None = Field(default=None, description="可选：客户端请求幂等键")


class UpdatePolicyRequestDto(BaseModel):
    model_config = ConfigDict(extra="forbid")

    policy: SchedulingPolicy


class TaskDto(BaseModel):
    seq_id: int
    task_id: str
    name: str
    gpu_count: int
    priority: TaskPriority
    workload_type: WorkloadType
    status: TaskStatus
    assigned_node: str | None
    assigned_gpus: list[int]
    auto_complete_sec: float | None
    version: int
    created_at: float
    started_at: float | None
    finished_at: float | None
    updated_at: float
    queue_reason: str | None = None

    @classmethod
    def from_domain(cls, task: GpuTask) -> TaskDto:
        return cls(
            seq_id=task.seq_id,
            task_id=task.task_id,
            name=task.name,
            gpu_count=task.gpu_count,
            priority=task.priority,
            workload_type=task.workload_type,
            status=task.status,
            assigned_node=task.assigned_node,
            assigned_gpus=list(task.assigned_gpus),
            auto_complete_sec=task.auto_complete_sec,
            version=task.version,
            created_at=task.created_at,
            started_at=task.started_at,
            finished_at=task.finished_at,
            updated_at=task.updated_at,
            queue_reason=task.queue_reason,
        )


class TaskEventDto(BaseModel):
    event_id: int
    task_id: str
    event_type: str
    from_status: str | None
    to_status: str
    detail: str
    created_at: float

    @classmethod
    def from_domain(cls, ev: TaskEvent) -> TaskEventDto:
        return cls(
            event_id=ev.event_id,
            task_id=ev.task_id,
            event_type=ev.event_type,
            from_status=ev.from_status,
            to_status=ev.to_status,
            detail=ev.detail,
            created_at=ev.created_at,
        )


class SubmitTaskResponseDto(BaseModel):
    task: TaskDto
    cluster_revision: int


class TaskListResponseDto(BaseModel):
    tasks: list[TaskDto]
    cluster_revision: int


class TaskDetailResponseDto(BaseModel):
    task: TaskDto
    events: list[TaskEventDto]


class TransitionResponseDto(BaseModel):
    task: TaskDto
    idempotent_noop: bool
    released_gpus: int
    scheduled_task_ids: list[str]
    cluster_revision: int
