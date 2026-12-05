"""FastAPI application entrypoint, lifespan management, and unified error handling."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles

from app.api.routes import router as api_router
from app.api.sse import SseBroadcaster
from app.config import PlatformConfig
from app.db import DatabaseManager
from app.domain.errors import DomainError
from app.scheduler.engine import SchedulerEngine


def create_app(config: PlatformConfig | None = None) -> FastAPI:
    cfg = config or PlatformConfig.from_env()
    db = DatabaseManager(cfg.db_path)
    engine = SchedulerEngine(db=db, config=cfg)
    broadcaster = SseBroadcaster()
    unsubscribe = engine.subscribe(broadcaster.publish_revision)

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncIterator[None]:
        db.initialize(cfg.initial_nodes)
        broadcaster.bind_loop(asyncio.get_running_loop())
        # Startup reconciliation heals any crash inconsistencies and acquires leader lease.
        engine.reconcile()

        worker_task: asyncio.Task[None] | None = None
        if cfg.enable_background_worker:

            async def _background_loop() -> None:
                while True:
                    await asyncio.sleep(cfg.background_tick_sec)
                    await asyncio.to_thread(engine.tick_background)

            worker_task = asyncio.create_task(_background_loop())

        try:
            yield
        finally:
            broadcaster.close_all()
            if worker_task is not None:
                worker_task.cancel()
                with suppress(asyncio.CancelledError):
                    await worker_task
            unsubscribe()
            db.close()

    application = FastAPI(
        title="Mini AI Computing Platform",
        version="0.1.0",
        description="GPU Task Management, Scheduling, and Cluster Observability API",
        lifespan=lifespan,
    )
    application.state.config = cfg
    application.state.db = db
    application.state.engine = engine
    application.state.broadcaster = broadcaster

    application.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["*"],
    )

    @application.exception_handler(DomainError)
    async def handle_domain_error(_request: Request, exc: DomainError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.http_status,
            content={
                "error": {
                    "code": exc.code,
                    "message": exc.message,
                }
            },
        )

    @application.exception_handler(RequestValidationError)
    async def handle_validation_error(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        first_err = exc.errors()[0] if exc.errors() else {}
        field_loc = ".".join(str(part) for part in first_err.get("loc", ()) if part != "body")
        raw_msg = str(first_err.get("msg", "请求参数格式不合法"))
        readable = f"参数 '{field_loc}' 校验失败：{raw_msg}" if field_loc else raw_msg
        return JSONResponse(
            status_code=422,
            content={
                "error": {
                    "code": "VALIDATION_ERROR",
                    "message": readable,
                }
            },
        )

    application.include_router(api_router)

    frontend_dist = Path(__file__).resolve().parent.parent.parent / "frontend" / "dist"
    if frontend_dist.is_dir():
        application.mount("/", StaticFiles(directory=str(frontend_dist), html=True), name="web")

    return application


app = create_app()
