"""FastAPI 애플리케이션 진입점.

실행: ``uv run uvicorn app.main:app --host 127.0.0.1 --port 8000``
작업 상태가 프로세스 메모리에 있으므로 worker는 1개로 실행한다.
"""

from __future__ import annotations

import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles

from app.api import browse, connections, deletion, flush, runs, verification
from app.core.config import get_settings
from app.core.logging import setup_logging
from app.redis_clients.factory import TargetFactory, create_target
from app.services.run_manager import RunManager

STATIC_DIR = Path(__file__).parent / "static"
logger = logging.getLogger(__name__)


def create_app(target_factory: TargetFactory = create_target) -> FastAPI:
    settings = get_settings()
    setup_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        app.state.target_factory = target_factory
        app.state.manager = RunManager(settings, target_factory=target_factory)
        logger.info("app started")
        yield
        await app.state.manager.shutdown()
        logger.info("app stopped")

    app = FastAPI(title="Redis Failover Data Integrity Tester", version="0.1.0", lifespan=lifespan)
    app.include_router(connections.router)
    app.include_router(runs.router)
    app.include_router(verification.router)
    app.include_router(deletion.router)
    app.include_router(browse.router)
    app.include_router(flush.router)
    app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

    @app.get("/", include_in_schema=False)
    async def index() -> FileResponse:
        return FileResponse(STATIC_DIR / "index.html", headers={"Cache-Control": "no-store"})

    @app.get("/api/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    return app


app = create_app()
