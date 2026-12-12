"""애플리케이션 설정.

환경변수로 덮어쓸 수 있는 운영 파라미터만 둔다. Redis 접속 정보는 여기에 두지 않는다
(사용자가 화면에서 입력하며, 서버 메모리에만 유지된다).
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from functools import lru_cache


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    return int(raw)


@dataclass(frozen=True, slots=True)
class Settings:
    log_level: str
    # SSE 진행 상황 전송 주기(ms). 요구사항: 200~500ms 단위로 집계해 전달.
    progress_interval_ms: int
    # 메모리에 보관할 최대 실행 수. 초과 시 종료된 오래된 실행부터 제거한다.
    max_runs_kept: int
    max_tps: int
    max_total_count: int
    # 입력 실패 sequence / 검증 불일치 샘플을 보관하는 최대 개수
    max_mismatch_samples: int


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings(
        log_level=os.environ.get("LOG_LEVEL", "INFO").upper(),
        progress_interval_ms=max(200, min(500, _env_int("PROGRESS_INTERVAL_MS", 300))),
        max_runs_kept=_env_int("MAX_RUNS_KEPT", 50),
        max_tps=_env_int("MAX_TPS", 100_000),
        max_total_count=_env_int("MAX_TOTAL_COUNT", 100_000_000),
        max_mismatch_samples=_env_int("MAX_MISMATCH_SAMPLES", 10_000),
    )
