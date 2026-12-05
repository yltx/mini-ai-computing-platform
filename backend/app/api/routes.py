"""REST API, SSE stream, and Prometheus metrics route definitions."""

from __future__ import annotations

import asyncio
from typing import Annotated, Any

from fastapi import APIRouter, Query, Request, status
from fastapi.responses import PlainTextResponse, StreamingResponse

from app.api.schemas import (
    SubmitTaskRequestDto,
    SubmitTaskResponseDto,
    TaskDetailResponseDto,
    TaskDto,
    TaskEventDto,
    TaskListResponseDto,
    TransitionResponseDto,
    UpdatePolicyRequestDto,
)
from app.api.sse import SseBroadcaster
from app.domain.models import TaskPriority, TaskStatus
from app.scheduler.benchmark import run_comparative_benchmark
from app.scheduler.engine import SchedulerEngine

router = APIRouter(prefix="/api/v1")


def _engine(request: Request) -> SchedulerEngine:
    return request.app.state.engine


def _broadcaster(request: Request) -> SseBroadcaster:
    return request.app.state.broadcaster


@router.get("/health")
async def get_health(request: Request) -> dict[str, Any]:
    snapshot = _engine(request).get_cluster_snapshot()
    return {
        "status": "ok",
        "instance_id": snapshot["instance_id"],
        "cluster_revision": snapshot["cluster_revision"],
        "leader_lease": snapshot["lease"],
        "ready_nodes": snapshot["summary"]["ready_nodes"],
        "total_gpus": snapshot["summary"]["total_gpus"],
    }


@router.get("/metrics", response_class=PlainTextResponse)
async def get_prometheus_metrics(request: Request) -> str:
    snapshot = _engine(request).get_cluster_snapshot()
    summary = snapshot["summary"]
    lines = [
        "# HELP mini_aicp_gpu_total Total physical GPUs registered in the cluster.",
        "# TYPE mini_aicp_gpu_total gauge",
        f"mini_aicp_gpu_total {summary['total_gpus']}",
        "# HELP mini_aicp_gpu_used Currently allocated GPUs across all nodes.",
        "# TYPE mini_aicp_gpu_used gauge",
        f"mini_aicp_gpu_used {summary['used_gpus']}",
        "# HELP mini_aicp_gpu_free Currently available GPUs across all nodes.",
        "# TYPE mini_aicp_gpu_free gauge",
        f"mini_aicp_gpu_free {summary['free_gpus']}",
    ]
    for node in snapshot["nodes"]:
        nid = node["node_id"]
        lines.append(f'mini_aicp_node_gpu_total{{node="{nid}"}} {node["total_gpus"]}')
        lines.append(f'mini_aicp_node_gpu_used{{node="{nid}"}} {node["used_gpus"]}')
        lines.append(f'mini_aicp_node_gpu_free{{node="{nid}"}} {node["free_gpus"]}')

    lines.extend(
        [
            "# HELP mini_aicp_tasks_count Current task count partitioned by lifecycle state.",
            "# TYPE mini_aicp_tasks_count gauge",
            f'mini_aicp_tasks_count{{status="QUEUED"}} {summary["queued_tasks"]}',
            f'mini_aicp_tasks_count{{status="RUNNING"}} {summary["running_tasks"]}',
            f'mini_aicp_tasks_count{{status="COMPLETED"}} {summary["completed_tasks"]}',
            f'mini_aicp_tasks_count{{status="CANCELED"}} {summary["canceled_tasks"]}',
            "# HELP mini_aicp_schedule_cycles_total Total successful scheduling passes.",
            "# TYPE mini_aicp_schedule_cycles_total counter",
            f"mini_aicp_schedule_cycles_total {summary['schedule_cycles_total']}",
            "# HELP mini_aicp_reconcile_runs_total Total state reconciliation runs.",
            "# TYPE mini_aicp_reconcile_runs_total counter",
            f"mini_aicp_reconcile_runs_total {summary['reconcile_runs_total']}",
            "",
        ]
    )
    return "\n".join(lines)


@router.get("/cluster")
async def get_cluster_snapshot(request: Request) -> dict[str, Any]:
    return _engine(request).get_cluster_snapshot()


@router.put("/cluster/policy")
async def update_scheduler_policy(
    payload: UpdatePolicyRequestDto,
    request: Request,
) -> dict[str, Any]:
    engine = _engine(request)
    engine.set_policy(payload.policy)
    return engine.get_cluster_snapshot()


@router.post("/cluster/reconcile")
async def reconcile_cluster(request: Request) -> dict[str, Any]:
    report = _engine(request).reconcile()
    return {
        "orphan_slots_released": report.orphan_slots_released,
        "inconsistent_running_tasks_healed": report.inconsistent_running_tasks_healed,
        "tasks_scheduled": report.tasks_scheduled,
        "cluster_revision": report.cluster_revision,
    }


@router.post("/cluster/reset")
async def reset_cluster_demo_state(request: Request) -> dict[str, Any]:
    engine = _engine(request)
    engine.reset_demo_state()
    return engine.get_cluster_snapshot()


@router.get("/tasks", response_model=TaskListResponseDto)
async def list_tasks(
    request: Request,
    task_status: Annotated[TaskStatus | None, Query(alias="status")] = None,
    priority: Annotated[TaskPriority | None, Query()] = None,
    search: Annotated[str | None, Query()] = None,
) -> TaskListResponseDto:
    engine = _engine(request)
    tasks = engine.list_tasks(status=task_status, priority=priority, search=search)
    snapshot = engine.get_cluster_snapshot()
    return TaskListResponseDto(
        tasks=[TaskDto.from_domain(t) for t in tasks],
        cluster_revision=int(snapshot["cluster_revision"]),
    )


@router.post(
    "/tasks",
    response_model=SubmitTaskResponseDto,
    status_code=status.HTTP_201_CREATED,
)
async def submit_task(
    payload: SubmitTaskRequestDto,
    request: Request,
) -> SubmitTaskResponseDto:
    task, revision = _engine(request).submit_task(
        name=payload.name,
        gpu_count=payload.gpu_count,
        priority=payload.priority,
        workload_type=payload.workload_type,
        auto_complete_sec=payload.auto_complete_sec,
        idempotency_key=payload.idempotency_key,
    )
    return SubmitTaskResponseDto(
        task=TaskDto.from_domain(task),
        cluster_revision=revision,
    )


@router.get("/tasks/{task_id}", response_model=TaskDetailResponseDto)
async def get_task_detail(task_id: str, request: Request) -> TaskDetailResponseDto:
    task, events = _engine(request).get_task_detail(task_id)
    return TaskDetailResponseDto(
        task=TaskDto.from_domain(task),
        events=[TaskEventDto.from_domain(e) for e in events],
    )


@router.post("/tasks/{task_id}/complete", response_model=TransitionResponseDto)
async def complete_task(task_id: str, request: Request) -> TransitionResponseDto:
    res = _engine(request).complete_task(task_id)
    return TransitionResponseDto(
        task=TaskDto.from_domain(res.task),
        idempotent_noop=res.idempotent_noop,
        released_gpus=res.released_gpus,
        scheduled_task_ids=list(res.scheduled_task_ids),
        cluster_revision=res.cluster_revision,
    )


@router.post("/tasks/{task_id}/cancel", response_model=TransitionResponseDto)
async def cancel_task(task_id: str, request: Request) -> TransitionResponseDto:
    res = _engine(request).cancel_task(task_id)
    return TransitionResponseDto(
        task=TaskDto.from_domain(res.task),
        idempotent_noop=res.idempotent_noop,
        released_gpus=res.released_gpus,
        scheduled_task_ids=list(res.scheduled_task_ids),
        cluster_revision=res.cluster_revision,
    )


@router.post("/scheduler/benchmark")
async def run_scheduler_benchmark() -> dict[str, Any]:
    metrics = await asyncio.to_thread(run_comparative_benchmark)
    return {
        "cluster_spec": {"node-a": 4, "node-b": 2},
        "workload_count": 14,
        "results": metrics,
    }


@router.get("/events/stream")
async def stream_cluster_events(request: Request) -> StreamingResponse:
    snapshot = _engine(request).get_cluster_snapshot()
    initial_rev = int(snapshot["cluster_revision"])
    broadcaster = _broadcaster(request)
    return StreamingResponse(
        broadcaster.stream(initial_revision=initial_rev),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
