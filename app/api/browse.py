from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request

from app.models.browse import BrowsePage, BrowseRequest
from app.services.browse_service import BrowseError, browse

router = APIRouter(prefix="/api/browse", tags=["browse"])


@router.post("", response_model=BrowsePage)
async def browse_data(body: BrowseRequest, request: Request) -> BrowsePage:
    """현재 연결 설정으로 Redis의 테스트 데이터를 페이지 단위로 조회한다(읽기 전용)."""
    try:
        return await browse(body, request.app.state.target_factory)
    except BrowseError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
