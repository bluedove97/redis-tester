"""DB 전체 삭제(FLUSHDB) 요청/응답 모델."""

from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field

from app.models.connection import ConnectionConfig

# 사용자가 확인 대화상자에 직접 입력해야 하는 문구
FLUSH_CONFIRM_TEXT = "FLUSHDB"


class FlushPreviewRequest(BaseModel):
    connection: ConnectionConfig


class FlushRequest(BaseModel):
    connection: ConnectionConfig
    confirm_text: str = Field(description=f"삭제 확인을 위해 '{FLUSH_CONFIRM_TEXT}'를 입력")


class FlushNodeResult(BaseModel):
    node: str = Field(description="대상 노드(Standalone/Sentinel은 접속 대상, Cluster는 primary)")
    keys_before: int | None = None
    keys_after: int | None = None
    ok: bool = True
    error: str | None = None


class FlushPreview(BaseModel):
    connection: dict
    db: int
    nodes: list[FlushNodeResult]
    total_keys: int = Field(description="확인된 노드의 키 수 합계")
    confirm_text: str = FLUSH_CONFIRM_TEXT


class FlushResult(BaseModel):
    connection: dict
    db: int
    ok: bool = Field(description="모든 노드에서 FLUSHDB가 성공했는지")
    nodes: list[FlushNodeResult]
    total_before: int
    started_at: datetime
    finished_at: datetime
    message: str
