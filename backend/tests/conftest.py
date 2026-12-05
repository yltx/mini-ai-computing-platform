"""Shared pytest fixtures for engine unit tests and FastAPI integration tests."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Iterator
from pathlib import Path

import pytest
from httpx import ASGITransport, AsyncClient

from app.config import DEFAULT_NODES, PlatformConfig
from app.db import DatabaseManager
from app.main import create_app
from app.scheduler.engine import SchedulerEngine


class ManualClock:
    """Deterministic controllable clock for testing aging, leases, and auto-completion."""

    def __init__(self, initial: float = 1_700_000_000.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> float:
        self.now += seconds
        return self.now


@pytest.fixture()
def clock() -> ManualClock:
    return ManualClock()


@pytest.fixture()
def engine_factory(
    tmp_path: Path, clock: ManualClock
) -> Iterator[Callable[[str], SchedulerEngine]]:
    db_path = tmp_path / "cluster_test.db"
    db = DatabaseManager(db_path)
    db.initialize(DEFAULT_NODES)

    def _make(instance_id: str = "test-ctrl-1") -> SchedulerEngine:
        cfg = PlatformConfig(
            db_path=db_path,
            instance_id=instance_id,
            lease_ttl_sec=15.0,
            aging_rate_per_sec=0.25,
            starvation_guard_sec=20.0,
            enable_background_worker=False,
            initial_nodes=DEFAULT_NODES,
        )
        return SchedulerEngine(db=db, config=cfg, clock=clock)

    try:
        yield _make
    finally:
        db.close()


@pytest.fixture()
def engine(engine_factory: Callable[[str], SchedulerEngine]) -> SchedulerEngine:
    return engine_factory("test-ctrl-1")


@pytest.fixture()
async def api_client(tmp_path: Path) -> AsyncIterator[AsyncClient]:
    cfg = PlatformConfig(
        db_path=tmp_path / "api_test.db",
        instance_id="api-ctrl-1",
        enable_background_worker=False,
        initial_nodes=DEFAULT_NODES,
    )
    app = create_app(cfg)
    async with app.router.lifespan_context(app):
        transport = ASGITransport(app=app)
        async with AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield client
