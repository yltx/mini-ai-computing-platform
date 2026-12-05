"""Explicit finite state machine governing GPU task lifecycle transitions."""

from __future__ import annotations

from dataclasses import dataclass

from app.domain.errors import InvalidStateTransitionError
from app.domain.models import TaskStatus

ALLOWED_TRANSITIONS: dict[TaskStatus, frozenset[TaskStatus]] = {
    TaskStatus.QUEUED: frozenset({TaskStatus.RUNNING, TaskStatus.CANCELED}),
    TaskStatus.RUNNING: frozenset({TaskStatus.COMPLETED, TaskStatus.CANCELED}),
    TaskStatus.COMPLETED: frozenset(),
    TaskStatus.CANCELED: frozenset(),
}


@dataclass(frozen=True)
class TransitionDecision:
    target_status: TaskStatus
    is_idempotent_noop: bool
    should_release_gpus: bool


def evaluate_user_transition(
    task_id: str,
    current_status: TaskStatus,
    target_status: TaskStatus,
) -> TransitionDecision:
    """Validate COMPLETE or CANCEL transition and determine GPU release responsibility.

    Idempotency invariant:
    - Repeating COMPLETE on COMPLETED or CANCEL on CANCELED returns a safe no-op
      with `should_release_gpus=False`, guaranteeing GPUs are never double-freed.
    - Cross-terminal or premature completion transitions (e.g., COMPLETE on QUEUED,
      CANCEL on COMPLETED, COMPLETE on CANCELED) fail closed with HTTP 409.
    """
    if current_status is target_status and current_status.is_terminal:
        return TransitionDecision(
            target_status=target_status,
            is_idempotent_noop=True,
            should_release_gpus=False,
        )

    allowed = ALLOWED_TRANSITIONS.get(current_status, frozenset())
    if target_status not in allowed:
        action = "complete" if target_status is TaskStatus.COMPLETED else "cancel"
        raise InvalidStateTransitionError(
            task_id=task_id,
            current_status=current_status.value,
            action=action,
        )

    return TransitionDecision(
        target_status=target_status,
        is_idempotent_noop=False,
        should_release_gpus=(current_status is TaskStatus.RUNNING),
    )
