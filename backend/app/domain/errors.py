"""Domain-level exceptions with structured error codes and HTTP status mappings."""

from __future__ import annotations


class DomainError(Exception):
    """Base domain exception carrying machine-readable code and HTTP status."""

    def __init__(self, code: str, message: str, http_status: int = 400) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.http_status = http_status


class InvalidTaskSpecError(DomainError):
    """Raised when task submission parameters violate resource or schema rules."""

    def __init__(self, message: str, code: str = "INVALID_TASK_SPEC") -> None:
        super().__init__(code=code, message=message, http_status=400)


class UnschedulableResourceError(DomainError):
    """Raised when requested GPUs exceed any single physical node's capacity."""

    def __init__(self, requested_gpus: int, max_node_gpus: int) -> None:
        super().__init__(
            code="EXCEEDS_MAX_NODE_GPUS",
            message=(
                f"请求 {requested_gpus} 张 GPU 超过集群单节点最大容量（{max_node_gpus} 张）；"
                "单任务不允许跨节点拆分 GPU 需求。"
            ),
            http_status=400,
        )


class TaskNotFoundError(DomainError):
    """Raised when operating on a non-existent task ID."""

    def __init__(self, task_id: str) -> None:
        super().__init__(
            code="TASK_NOT_FOUND",
            message=f"任务 '{task_id}' 不存在。",
            http_status=404,
        )


class InvalidStateTransitionError(DomainError):
    """Raised when a requested lifecycle action violates finite state machine rules."""

    def __init__(self, task_id: str, current_status: str, action: str) -> None:
        super().__init__(
            code="INVALID_STATE_TRANSITION",
            message=(
                f"任务 '{task_id}' 当前状态为 {current_status}，不允许执行 '{action}' 操作。"
            ),
            http_status=409,
        )
