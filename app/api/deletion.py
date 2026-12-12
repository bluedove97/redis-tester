from __future__ import annotations

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException

from app.api.deps import get_manager, http_error
from app.models.deletion import DeletePrefixPreviewRequest, DeletePrefixRequest, DeleteRunRequest, DeletionSnapshot
from app.services import keys
from app.services.run_manager import ConflictError, NotFoundError, RunManager

router = APIRouter(tags=["deletion"])
Manager = Annotated[RunManager, Depends(get_manager)]


@router.get("/api/runs/{run_id}/delete/preview")
async def preview_run_deletion(run_id: str, manager: Manager) -> dict[str, Any]:
    """삭제 전 화면에 보여줄 대상 정보."""
    try:
        ctx = manager.get(run_id)
    except NotFoundError as exc:
        raise http_error(exc) from exc
    run = ctx.run
    last = max(run.last_attempted_seq, 0)
    return {
        "scope": "run",
        "run_id": run.run_id,
        "key_prefix": run.settings.key_prefix,
        "pattern": keys.run_scan_pattern(run.settings.key_prefix, run.run_id),
        "key_regex": keys.key_matcher(run.settings.key_prefix, run.run_id).pattern,
        "first_key": run.key_for(1) if last else None,
        "last_key": run.key_for(last) if last else None,
        "expected_max_keys": last,
        "connection": run.connection.summary(),
        "status": run.status.value,
    }


@router.post("/api/runs/{run_id}/delete", response_model=DeletionSnapshot, status_code=202)
async def delete_run_data(run_id: str, body: DeleteRunRequest, manager: Manager) -> DeletionSnapshot:
    try:
        return manager.start_run_deletion(run_id, body).snapshot()
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


@router.post("/api/deletions/prefix/preview")
async def preview_prefix_deletion(body: DeletePrefixPreviewRequest) -> dict[str, Any]:
    prefix = body.key_prefix.strip()
    if not keys.is_valid_prefix(prefix):
        raise HTTPException(status_code=422, detail="올바른 Key prefix가 아닙니다.")
    return {
        "scope": "prefix",
        "key_prefix": prefix,
        "pattern": keys.prefix_scan_pattern(prefix),
        "key_regex": keys.key_matcher(prefix).pattern,
    }


@router.post("/api/deletions/prefix", response_model=DeletionSnapshot, status_code=202)
async def delete_prefix_data(body: DeletePrefixRequest, manager: Manager) -> DeletionSnapshot:
    try:
        return manager.start_prefix_deletion(body).snapshot()
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


@router.get("/api/deletions", response_model=list[DeletionSnapshot])
async def list_deletions(manager: Manager) -> list[DeletionSnapshot]:
    return [j.snapshot() for j in manager.list_deletions()]


@router.get("/api/deletions/{job_id}", response_model=DeletionSnapshot)
async def get_deletion(job_id: str, manager: Manager) -> DeletionSnapshot:
    try:
        return manager.get_deletion(job_id).snapshot()
    except NotFoundError as exc:
        raise http_error(exc) from exc


@router.post("/api/deletions/{job_id}/stop", response_model=DeletionSnapshot)
async def stop_deletion(job_id: str, manager: Manager) -> DeletionSnapshot:
    try:
        return manager.stop_deletion(job_id).snapshot()
    except NotFoundError as exc:
        raise http_error(exc) from exc
