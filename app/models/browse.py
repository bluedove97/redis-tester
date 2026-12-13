from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.models.connection import ConnectionConfig
from app.services import keys


class BrowseRequest(BaseModel):
    """Redis에 들어 있는 테스트 데이터 조회 요청.

    - ``scan``: ``<prefix>:<run_id|*>:*`` 를 SCAN으로 훑어 페이지 단위로 보여준다(cursor 기반).
    - ``sequence``: run_id와 sequence 범위로 키를 직접 계산해 GET한다(존재/누락을 함께 표시).
    """

    model_config = ConfigDict(extra="forbid")

    connection: ConnectionConfig
    mode: Literal["scan", "sequence"] = "scan"
    key_prefix: str
    run_id: str | None = None
    page_size: int = Field(default=50, ge=1, le=500)
    include_ttl: bool = True
    # scan 모드
    cursor: str | None = Field(default=None, max_length=2048, description="이전 응답의 next_cursor")
    sequence: int | None = Field(default=None, ge=1, description="scan 모드에서 특정 sequence만 검색")
    # sequence 모드
    seq_from: int = Field(default=1, ge=1)
    sequence_width: int = Field(default=12, ge=keys.MIN_WIDTH, le=keys.MAX_WIDTH)

    @field_validator("key_prefix")
    @classmethod
    def _prefix(cls, v: str) -> str:
        v = v.strip()
        if not keys.is_valid_prefix(v):
            raise ValueError("올바른 Key prefix가 아닙니다.")
        return v

    @field_validator("run_id", "cursor")
    @classmethod
    def _empty_to_none(cls, v: str | None) -> str | None:
        v = v.strip() if v else None
        return v or None

    @field_validator("run_id")
    @classmethod
    def _run_id(cls, v: str | None) -> str | None:
        if v is not None and not keys.is_valid_run_id(v):
            raise ValueError("올바른 run_id 형식이 아닙니다. 예: 20261212-a1b2c3")
        return v

    @model_validator(mode="after")
    def _mode_rules(self) -> BrowseRequest:
        if self.mode == "sequence":
            if self.run_id is None:
                raise ValueError("Sequence 범위 조회에는 run_id가 필요합니다.")
            if self.seq_from > 10**self.sequence_width - 1:
                raise ValueError("시작 sequence가 자릿수 범위를 넘습니다.")
        return self


CheckResult = Literal["ok", "mismatch", "invalid", "missing", "error"]


class BrowseItem(BaseModel):
    key: str
    run_id: str
    sequence: int
    exists: bool
    value: str | None = None
    value_truncated: bool = False
    value_bytes: int | None = None
    ttl: int | None = Field(default=None, description="-1: 만료 없음")
    created_at: str | None = None
    check: CheckResult
    check_detail: str | None = None


class BrowsePage(BaseModel):
    mode: Literal["scan", "sequence"]
    key_prefix: str
    run_id: str | None
    pattern: str | None = None
    items: list[BrowseItem]
    next_cursor: str | None = None
    has_more: bool
    # scan 모드 통계
    scan_calls: int = 0
    scanned_keys: int = 0
    skipped_foreign: int = 0
    # sequence 모드 범위
    seq_from: int | None = None
    seq_to: int | None = None
    present: int
    missing: int
    elapsed_ms: float
