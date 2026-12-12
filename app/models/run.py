from __future__ import annotations

from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, Field, field_validator, model_validator

from app.core.config import get_settings
from app.models.connection import ConnectionConfig
from app.services import keys


class RunStatus(StrEnum):
    CREATED = "created"
    CONNECTING = "connecting"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"
    COMPLETED = "completed"
    FAILED = "failed"

    @property
    def is_terminal(self) -> bool:
        return self in (RunStatus.STOPPED, RunStatus.COMPLETED, RunStatus.FAILED)


class RunSettings(BaseModel):
    tps: int = Field(ge=1, description="목표 TPS(초당 입력 건수)")
    total_count: int = Field(ge=1, description="총 입력 건수")
    key_prefix: str = Field(default="redis-test")
    sequence_width: int = Field(default=12, ge=keys.MIN_WIDTH, le=keys.MAX_WIDTH, description="sequence 자릿수(0 채움)")
    value_padding_bytes: int = Field(default=0, ge=0, le=65536, description="Value에 덧붙일 더미 데이터 크기")
    ttl_seconds: int | None = Field(default=None, ge=1, le=60 * 60 * 24 * 30, description="키 TTL(없으면 만료 없음)")
    batch_max: int = Field(default=200, ge=1, le=5000, description="파이프라인 1회 최대 명령 수")
    max_retries: int = Field(default=3, ge=0, le=10, description="실패 명령 재시도 횟수(무한 재시도 금지)")
    retry_backoff_ms: int = Field(default=200, ge=10, le=5000)
    catch_up: bool = Field(
        default=False,
        description="지연 후 밀린 건수를 몰아서 보낼지 여부. 끄면 1초 이상 밀렸을 때 기준 시각을 재설정한다.",
    )

    @field_validator("key_prefix")
    @classmethod
    def _prefix(cls, v: str) -> str:
        v = v.strip()
        if not keys.is_valid_prefix(v):
            raise ValueError("Key prefix는 영문/숫자로 시작하고 영문/숫자/._- 만 사용할 수 있습니다(최대 64자).")
        return v

    @model_validator(mode="after")
    def _limits(self) -> RunSettings:
        s = get_settings()
        if self.tps > s.max_tps:
            raise ValueError(f"TPS는 최대 {s.max_tps}까지 지정할 수 있습니다.")
        if self.total_count > s.max_total_count:
            raise ValueError(f"총 입력 건수는 최대 {s.max_total_count}까지 지정할 수 있습니다.")
        if len(str(self.total_count)) > self.sequence_width:
            raise ValueError("총 입력 건수가 sequence 자릿수를 초과합니다.")
        return self


class CreateRunRequest(BaseModel):
    connection: ConnectionConfig
    settings: RunSettings


class RunSnapshot(BaseModel):
    run_id: str
    status: RunStatus
    connection: dict[str, Any]
    settings: RunSettings
    key_example: str
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None
    target_tps: int
    current_tps: float = Field(description="최근 측정 구간의 성공 쓰기 TPS")
    processed_tps: float = Field(description="최근 측정 구간의 처리(성공+실패) TPS")
    average_tps: float
    below_target: bool = Field(description="실제 TPS가 목표보다 눈에 띄게 낮음")
    total_count: int
    attempted: int
    succeeded: int
    failed: int
    in_flight: int
    remaining: int
    progress_pct: float
    elapsed_s: float
    eta_s: float | None
    last_attempted_seq: int
    last_success_seq: int
    failed_ranges: list[tuple[int, int]] = Field(description="실패 sequence 구간(앞부분 일부)")
    failed_range_count: int
    retry_count: int
    error_count: int
    last_error: str | None
    last_error_at: datetime | None
    stop_requested: bool
    verification_status: str | None = None
    deletion_job_id: str | None = None
    deletion_status: str | None = None
