from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from app.models.connection import ConnectionConfig
from app.models.verification import JobStatus
from app.services import keys


class DeleteOptions(BaseModel):
    batch_size: int = Field(default=500, ge=10, le=5000, description="SCAN COUNT 및 삭제 batch 크기")
    max_keys_per_sec: int = Field(default=10000, ge=0, le=1_000_000, description="0이면 제한 없음")
    max_passes: int = Field(default=3, ge=1, le=10, description="SCAN 결과가 0건이 될 때까지 반복할 최대 횟수")


class DeleteRunRequest(DeleteOptions):
    confirm_run_id: str = Field(description="삭제 확인을 위해 run_id를 다시 입력")


class DeletePrefixRequest(DeleteOptions):
    connection: ConnectionConfig
    key_prefix: str
    confirm_text: str = Field(description="삭제 확인을 위해 prefix를 다시 입력")

    @field_validator("key_prefix")
    @classmethod
    def _prefix(cls, v: str) -> str:
        v = v.strip()
        if not keys.is_valid_prefix(v):
            raise ValueError("올바른 Key prefix가 아닙니다.")
        return v


class DeletePrefixPreviewRequest(BaseModel):
    key_prefix: str


class DeletionSnapshot(BaseModel):
    job_id: str
    scope: Literal["run", "prefix"]
    key_prefix: str
    run_id: str | None
    pattern: str
    key_regex: str
    connection: dict
    status: JobStatus
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    passes: int
    scanned: int
    matched: int
    deleted: int
    skipped_foreign: int = Field(description="패턴은 일치했지만 이 앱의 키 형식이 아니어서 건너뛴 키")
    errors: int
    delete_command: str
    last_error: str | None
