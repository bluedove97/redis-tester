from __future__ import annotations

from collections.abc import Iterator
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse

from app.api.deps import get_manager, http_error
from app.models.verification import MissingPage, VerificationSnapshot, VerifyRequest
from app.services.run_manager import ConflictError, NotFoundError, RunManager

router = APIRouter(prefix="/api/runs/{run_id}", tags=["verification"])
Manager = Annotated[RunManager, Depends(get_manager)]


@router.post("/verify", response_model=VerificationSnapshot, status_code=202)
async def start_verification(run_id: str, manager: Manager, body: VerifyRequest | None = None) -> VerificationSnapshot:
    try:
        return manager.start_verification(run_id, body or VerifyRequest()).snapshot()
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


@router.get("/verification", response_model=VerificationSnapshot)
async def get_verification(
    run_id: str, manager: Manager, sample_limit: Annotated[int, Query(ge=0, le=10000)] = 100
) -> VerificationSnapshot:
    try:
        return manager.get_verification(run_id).snapshot(sample_limit=sample_limit)
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


@router.post("/verification/stop", response_model=VerificationSnapshot)
async def stop_verification(run_id: str, manager: Manager) -> VerificationSnapshot:
    try:
        return manager.stop_verification(run_id).snapshot()
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc


@router.get("/verification/missing", response_model=MissingPage)
async def missing_page(
    run_id: str,
    manager: Manager,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=1000)] = 100,
) -> MissingPage:
    """누락 sequence 목록 페이지네이션."""
    try:
        job = manager.get_verification(run_id)
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc
    seqs = job.missing.slice(offset, limit)
    return MissingPage(
        run_id=run_id,
        offset=offset,
        limit=limit,
        total=len(job.missing),
        sequences=seqs,
        keys=[job.run.key_for(s) for s in seqs],
    )


@router.get("/verification/missing.csv")
async def missing_csv(run_id: str, manager: Manager) -> StreamingResponse:
    """누락 목록 전체를 CSV로 스트리밍 다운로드한다(브라우저 화면에 한 번에 보내지 않음)."""
    try:
        job = manager.get_verification(run_id)
    except (NotFoundError, ConflictError) as exc:
        raise http_error(exc) from exc
    run = job.run
    failed = run.failed_seqs

    def rows() -> Iterator[str]:
        yield "sequence,key,classification\n"
        buf: list[str] = []
        for seq in job.missing:
            if seq > run.last_attempted_seq:
                cls = "not_attempted"
            elif seq in failed:
                cls = "write_failed"
            else:
                cls = "missing_after_ack"
            buf.append(f"{seq},{run.key_for(seq)},{cls}\n")
            if len(buf) >= 5000:
                yield "".join(buf)
                buf.clear()
        if buf:
            yield "".join(buf)

    return StreamingResponse(
        rows(),
        media_type="text/csv",
        headers={"Content-Disposition": f'attachment; filename="missing-{run_id}.csv"'},
    )
