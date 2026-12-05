"""Runtime configuration for Mini AI Computing Platform."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass
from pathlib import Path

from app.domain.models import SchedulingPolicy

DEFAULT_NODES: tuple[tuple[str, int, str], ...] = (
    ("node-a", 4, "NVIDIA-A100-80GB"),
    ("node-b", 2, "NVIDIA-A100-80GB"),
)


@dataclass(frozen=True)
class PlatformConfig:
    """Immutable configuration for a backend scheduler instance."""

    db_path: Path
    instance_id: str
    default_policy: SchedulingPolicy = SchedulingPolicy.BEST_FIT_AGING
    lease_ttl_sec: float = 15.0
    aging_rate_per_sec: float = 0.25
    starvation_guard_sec: float = 20.0
    background_tick_sec: float = 1.0
    enable_background_worker: bool = True
    initial_nodes: tuple[tuple[str, int, str], ...] = DEFAULT_NODES

    @classmethod
    def from_env(cls) -> PlatformConfig:
        base_dir = Path(__file__).resolve().parent.parent
        raw_db = os.getenv("AICP_DB_PATH")
        db_path = Path(raw_db) if raw_db else (base_dir / "data" / "platform.db")

        default_instance = f"aicp-{socket.gethostname()}-{os.getpid()}"
        instance_id = os.getenv("AICP_INSTANCE_ID", default_instance)

        raw_policy = os.getenv("AICP_SCHEDULER_POLICY", SchedulingPolicy.BEST_FIT_AGING.value)
        policy = SchedulingPolicy(raw_policy)

        enable_worker = os.getenv("AICP_BACKGROUND_WORKER", "1").lower() not in {"0", "false", "no"}

        return cls(
            db_path=db_path,
            instance_id=instance_id,
            default_policy=policy,
            enable_background_worker=enable_worker,
        )
