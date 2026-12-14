"""DB 전체 삭제(FLUSHDB) API."""

from __future__ import annotations

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request

from app.api.deps import get_manager, http_error
from app.models.flush import FlushPreview, FlushPreviewRequest, FlushRequest, FlushResult
from app.services.flush_service import FlushConnectError, preview_flush
from app.services.run_manager import ConflictError, RunManager

router = APIRouter(prefix="/api/flushdb", tags=["flush"])
Manager = Annotated[RunManager, Depends(get_manager)]


@router.post("/preview", response_model=FlushPreview)
async def flush_preview(body: FlushPreviewRequest, request: Request) -> FlushPreview:
    """삭제 전 대상 노드와 노드별 키 수(DBSIZE)."""
    try:
        return await preview_flush(body.connection, request.app.state.target_factory)
    except FlushConnectError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


@router.post("", response_model=FlushResult)
async def flush(body: FlushRequest, manager: Manager) -> FlushResult:
    try:
        return await manager.flush_db(body)
    except ConflictError as exc:
        raise http_error(exc) from exc
    except FlushConnectError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
