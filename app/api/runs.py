from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.api.deps import get_manager, http_error
from app.core.config import get_settings
from app.models.run import CreateRunRequest, RunSnapshot
from app.services.run_manager import ConflictError, NotFoundError, RunManager

router = APIRouter(prefix="/api/runs", tags=["runs"])
Manager = Annotated[RunManager, Depends(get_manager)]

_HEARTBEAT_S = 15.0


@router.post("", response_model=RunSnapshot, status_code=201)
async def create_run(body: CreateRunRequest, manager: Manager) -> RunSnapshot:
    return manager.create_run(body).snapshot()


@router.get("", response_model=list[RunSnapshot])
async def list_runs(manager: Manager) -> list[RunSnapshot]:
    return [ctx.snapshot() for ctx in manager.list()]


@router.get("/{run_id}", response_model=RunSnapshot)
async def get_run(run_id: str, manager: Manager) -> RunSnapshot:
    try:
        return manager.get(run_id).snapshot()
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


@router.post("/{run_id}/stop", response_model=RunSnapshot)
async def stop_run(run_id: str, manager: Manager) -> RunSnapshot:
    try:
        return manager.stop(run_id).snapshot()
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


def _event_payload(manager: RunManager, run_id: str) -> dict[str, Any]:
    ctx = manager.get(run_id)
    payload: dict[str, Any] = {"run": ctx.snapshot().model_dump(mode="json")}
    if ctx.verification is not None:
        payload["verification"] = ctx.verification.snapshot(sample_limit=20).model_dump(mode="json")
    if ctx.deletion is not None:
        payload["deletion"] = ctx.deletion.snapshot().model_dump(mode="json")
    return payload


@router.get("/{run_id}/events")
async def run_events(run_id: str, request: Request, manager: Manager) -> StreamingResponse:
    """SSE: 실행/검증/삭제 상태를 주기적으로(기본 300ms) 집계해 변경이 있을 때만 전송한다."""
    try:
        manager.get(run_id)
    except NotFoundError as exc:
        raise http_error(exc) from exc
    interval = get_settings().progress_interval_ms / 1000

    async def stream() -> AsyncIterator[str]:
        last = ""
        last_sent = time.monotonic()
        yield "retry: 2000\n\n"
        while not await request.is_disconnected():
            try:
                data = json.dumps(_event_payload(manager, run_id), ensure_ascii=False)
            except NotFoundError:
                yield "event: gone\ndata: {}\n\n"
                return
            now = time.monotonic()
            if data != last:
                last = data
                last_sent = now
                yield f"event: progress\ndata: {data}\n\n"
            elif now - last_sent > _HEARTBEAT_S:
                last_sent = now
                yield ": keep-alive\n\n"
            await asyncio.sleep(interval)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
