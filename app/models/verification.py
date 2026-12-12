from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field


class JobStatus(StrEnum):
    PENDING = "pending"
    WAITING = "waiting"  # 검증 전 대기 시간
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    COMPLETED = "completed"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in (JobStatus.STOPPED, JobStatus.COMPLETED, JobStatus.FAILED)


class VerifyRequest(BaseModel):
    wait_seconds: int = Field(default=0, ge=0, le=3600, description="검증 시작 전 대기(복제/라우팅 안정화)")
    scope: Literal["attempted", "target"] = Field(
        default="attempted",
        description="attempted: 1~마지막 시도 sequence, target: 1~목표 건수 전체",
    )
    batch_size: int = Field(default=500, ge=10, le=5000)
    max_keys_per_sec: int = Field(default=20000, ge=0, le=1_000_000, description="0이면 제한 없음")
    max_retries: int = Field(default=3, ge=0, le=10)
    check_values: bool = Field(default=True, description="Value의 sequence/run_id 일치 여부 확인")


class Mismatch(BaseModel):
    sequence: int
    reason: str


class VerificationSnapshot(BaseModel):
    run_id: str
    status: JobStatus
    request: VerifyRequest
    created_at: datetime
    started_at: datetime | None = Field(description="검사 시작 시각(대기 이후)")
    finished_at: datetime | None
    range_start: int
    range_end: int
    total_to_check: int
    checked: int
    present: int
    missing: int
    mismatched: int
    unknown: int = Field(description="오류로 확인하지 못한 건수")
    loss_rate_pct: float = Field(description="누락 건수 / 검사 대상 전체 건수 * 100")
    # Failover 분석용 분류
    missing_after_ack: int = Field(description="쓰기 성공 응답을 받았지만 없는 키(실제 유실)")
    missing_write_failed: int = Field(description="쓰기 실패로 기록된 키(예상된 누락)")
    missing_not_attempted: int = Field(description="시도하지 않은 범위(중단된 실행)")
    present_but_write_failed: int = Field(description="쓰기 실패로 집계됐지만 실제로는 존재(응답 timeout 등)")
    ack_loss_rate_pct: float = Field(description="실제 유실 / 성공 응답 건수 * 100")
    missing_ranges: list[tuple[int, int]] = Field(description="누락 구간(앞부분 일부)")
    missing_range_count: int
    mismatch_samples: list[Mismatch]
    progress_pct: float
    last_error: str | None
    note: str


class MissingPage(BaseModel):
    run_id: str
    offset: int
    limit: int
    total: int
    sequences: list[int]
    keys: list[str]
