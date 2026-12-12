"""TPS 기반 순차 데이터 입력 엔진.

- 단일 생산자(worker) 하나가 sequence를 1부터 순서대로 생성해 기록한다.
- 속도는 monotonic clock 기준 누적 목표 시각으로 제어한다: k번째 항목의 목표 시각은
  ``start + (k - 1) / tps``. 매 반복마다 "지금까지 보냈어야 할 건수"를 계산해 그만큼을
  하나의 비트랜잭션 파이프라인(최대 batch_max)으로 보낸다.
- 같은 sequence의 재시도는 같은 key/value로 SET 하므로 멱등적이다.
- 중단은 cooperative cancellation: stop 이벤트를 확인한 뒤 새 쓰기를 시작하지 않고,
  이미 보낸 파이프라인의 응답을 끝까지 받아 집계한 뒤 ``stopped``로 전환한다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque
from datetime import UTC, datetime
from typing import Any

from app.models.run import RunSettings, RunSnapshot, RunStatus
from app.redis_clients.base import RedisTarget
from app.redis_clients.errors import classify
from app.redis_clients.factory import AnyConfig, TargetFactory, create_target
from app.services import keys
from app.services.connection_service import overall_timeout
from app.services.pacing import sleep_or_stop
from app.services.rangeset import RangeSet

logger = logging.getLogger(__name__)

_RATE_WINDOW_S = 3.0
_MAX_BACKOFF_S = 5.0


def _now() -> datetime:
    return datetime.now(UTC)


def build_value(seq: int, run_id: str, created_at: str, padding: str) -> str:
    payload: dict[str, Any] = {"sequence": seq, "run_id": run_id, "created_at": created_at}
    if padding:
        payload["payload"] = padding
    return json.dumps(payload, separators=(",", ":"))


class IngestionRun:
    def __init__(
        self,
        run_id: str,
        connection: AnyConfig,
        settings: RunSettings,
        target_factory: TargetFactory = create_target,
    ) -> None:
        self.run_id = run_id
        self.connection = connection
        self.settings = settings
        self._factory = target_factory

        self.status = RunStatus.CREATED
        self.created_at = _now()
        self.started_at: datetime | None = None
        self.finished_at: datetime | None = None
        self._t_start: float | None = None
        self._t_end: float | None = None

        self.attempted = 0  # Redis로 전송한 sequence 수(재시도 제외)
        self.succeeded = 0
        self.failed = 0
        self.in_flight = 0
        self.retry_count = 0
        self.error_count = 0
        self.last_attempted_seq = 0
        self.last_success_seq = 0
        self.failed_seqs = RangeSet()
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

        self._stop = asyncio.Event()
        self._samples: deque[tuple[float, int, int]] = deque()

    # ------------------------------------------------------------------ 제어
    @property
    def stop_requested(self) -> bool:
        return self._stop.is_set()

    def request_stop(self) -> None:
        if self.status.is_terminal:
            return
        self._stop.set()
        if self.status in (RunStatus.RUNNING, RunStatus.CONNECTING, RunStatus.CREATED):
            self.status = RunStatus.STOPPING
        logger.info("run stop requested", extra={"run_id": self.run_id})

    def key_for(self, seq: int) -> str:
        return keys.make_key(self.settings.key_prefix, self.run_id, seq, self.settings.sequence_width)

    # ------------------------------------------------------------------ 실행
    async def execute(self) -> None:
        log_ctx = {"run_id": self.run_id, "connection": self.connection.summary()}
        if self._stop.is_set():
            self._finish(RunStatus.STOPPED)
            return
        self.status = RunStatus.CONNECTING
        target: RedisTarget | None = None
        try:
            target = self._factory(self.connection)
            await asyncio.wait_for(target.connect(), timeout=overall_timeout(self.connection))
        except Exception as exc:  # noqa: BLE001
            self._record_error(exc)
            logger.error("run connect failed", extra={**log_ctx, "error": self.last_error})
            if target is not None:
                await target.close()
            self._finish(RunStatus.FAILED)
            return

        if self._stop.is_set():
            await target.close()
            self._finish(RunStatus.STOPPED)
            return

        self.status = RunStatus.RUNNING
        self.started_at = _now()
        self._t_start = time.monotonic()
        logger.info("run started", extra={**log_ctx, "tps": self.settings.tps, "total": self.settings.total_count})
        final = RunStatus.COMPLETED
        try:
            await self._loop(target)
            if self._stop.is_set() and self.attempted < self.settings.total_count:
                final = RunStatus.STOPPED
        except asyncio.CancelledError:
            final = RunStatus.STOPPED
            self._finish(final)
            raise
        except Exception as exc:  # noqa: BLE001 - 예기치 못한 오류는 failed로 전환하고 부분 결과를 보존
            self._record_error(exc)
            logger.exception("run failed", extra=log_ctx)
            final = RunStatus.FAILED
        finally:
            await target.close()
        self._finish(final)
        logger.info(
            "run finished",
            extra={
                **log_ctx,
                "status": final.value,
                "attempted": self.attempted,
                "succeeded": self.succeeded,
                "failed": self.failed,
            },
        )

    def _finish(self, status: RunStatus) -> None:
        self.status = status
        self.finished_at = _now()
        self._t_end = time.monotonic()

    async def _loop(self, target: RedisTarget) -> None:
        s = self.settings
        tps = float(s.tps)
        total = s.total_count
        start = time.monotonic()
        next_seq = 1
        # 1초 이상 밀리면 catch_up=False일 때 기준 시각을 재설정(몰아치기 방지)
        lag_limit = max(s.batch_max, s.tps)

        while next_seq <= total and not self._stop.is_set():
            now = time.monotonic()
            due = min(total, int((now - start) * tps) + 1)  # 목표 시각이 지난 항목 수
            backlog = due - next_seq + 1
            if backlog <= 0:
                wake_at = start + (next_seq - 1) / tps
                await sleep_or_stop(self._stop, wake_at - now)
                continue
            if not s.catch_up and backlog > lag_limit:
                start = now - (next_seq - 1) / tps
                backlog = 1
            n = min(backlog, s.batch_max, total - next_seq + 1)
            await self._write_batch(target, next_seq, n)
            next_seq += n

    async def _write_batch(self, target: RedisTarget, first: int, n: int) -> None:
        s = self.settings
        created_at = _now().isoformat(timespec="milliseconds")
        padding = "x" * s.value_padding_bytes
        pending: list[tuple[int, tuple[str, str]]] = [
            (seq, (self.key_for(seq), build_value(seq, self.run_id, created_at, padding)))
            for seq in range(first, first + n)
        ]
        self.attempted += n
        self.in_flight = n
        self.last_attempted_seq = first + n - 1

        attempt = 0
        while pending:
            results = await target.set_many([item for _, item in pending], s.ttl_seconds)
            still: list[tuple[int, tuple[str, str]]] = []
            last_exc: BaseException | None = None
            for (seq, item), res in zip(pending, results, strict=True):
                if isinstance(res, BaseException):
                    still.append((seq, item))
                    last_exc = res
                else:
                    self.succeeded += 1
                    self.in_flight -= 1
                    if seq > self.last_success_seq:
                        self.last_success_seq = seq
            if not still:
                break
            self.error_count += len(still)
            if last_exc is not None:
                self._record_error(last_exc)
            if attempt >= s.max_retries or self._stop.is_set():
                for seq, _ in still:
                    self.failed_seqs.add(seq)
                self.failed += len(still)
                self.in_flight -= len(still)
                break
            attempt += 1
            self.retry_count += len(still)
            backoff = min(_MAX_BACKOFF_S, s.retry_backoff_ms / 1000 * (2 ** (attempt - 1)))
            # 대기 중 중단 요청이 오면 다음 루프에서 재시도 없이 실패로 집계된다.
            await sleep_or_stop(self._stop, backoff)
            pending = still
        self.in_flight = 0
        self._sample()

    def _record_error(self, exc: BaseException) -> None:
        err = classify(exc)
        self.last_error = err.text()
        self.last_error_at = _now()

    def _sample(self) -> None:
        now = time.monotonic()
        self._samples.append((now, self.succeeded, self.succeeded + self.failed))
        while len(self._samples) > 2 and now - self._samples[0][0] > _RATE_WINDOW_S:
            self._samples.popleft()

    # ------------------------------------------------------------------ 조회
    def _rates(self) -> tuple[float, float]:
        if self.status != RunStatus.RUNNING and self.status != RunStatus.STOPPING:
            return 0.0, 0.0
        now = time.monotonic()
        base: tuple[float, int, int] | None = None
        for sample in self._samples:
            if now - sample[0] <= _RATE_WINDOW_S:
                base = sample
                break
        if base is None:
            base = (self._t_start or now, 0, 0)
            if now - base[0] > _RATE_WINDOW_S:
                return 0.0, 0.0
        dt = now - base[0]
        if dt < 0.2:
            return 0.0, 0.0
        return (self.succeeded - base[1]) / dt, (self.succeeded + self.failed - base[2]) / dt

    def elapsed_s(self) -> float:
        if self._t_start is None:
            return 0.0
        end = self._t_end if self._t_end is not None else time.monotonic()
        return max(0.0, end - self._t_start)

    def snapshot(self, verification_status: str | None = None, deletion: tuple[str, str] | None = None) -> RunSnapshot:
        s = self.settings
        current, processed_rate = self._rates()
        elapsed = self.elapsed_s()
        processed = self.succeeded + self.failed
        remaining = max(0, s.total_count - self.attempted)
        eta: float | None = None
        if self.status == RunStatus.RUNNING and remaining > 0:
            rate = min(float(s.tps), processed_rate) if processed_rate > 0 else float(s.tps)
            eta = remaining / rate
        elif self.status.is_terminal:
            eta = 0.0
        running = self.status == RunStatus.RUNNING and elapsed > 2
        return RunSnapshot(
            run_id=self.run_id,
            status=self.status,
            connection=self.connection.summary(),
            settings=s,
            key_example=self.key_for(1),
            created_at=self.created_at,
            started_at=self.started_at,
            finished_at=self.finished_at,
            target_tps=s.tps,
            current_tps=round(current, 1),
            processed_tps=round(processed_rate, 1),
            average_tps=round(processed / elapsed, 1) if elapsed > 0 else 0.0,
            below_target=running and processed_rate < s.tps * 0.9,
            total_count=s.total_count,
            attempted=self.attempted,
            succeeded=self.succeeded,
            failed=self.failed,
            in_flight=self.in_flight,
            remaining=remaining,
            progress_pct=round(processed / s.total_count * 100, 2),
            elapsed_s=round(elapsed, 1),
            eta_s=round(eta, 1) if eta is not None else None,
            last_attempted_seq=self.last_attempted_seq,
            last_success_seq=self.last_success_seq,
            failed_ranges=self.failed_seqs.ranges()[:50],
            failed_range_count=self.failed_seqs.range_count,
            retry_count=self.retry_count,
            error_count=self.error_count,
            last_error=self.last_error,
            last_error_at=self.last_error_at,
            stop_requested=self._stop.is_set(),
            verification_status=verification_status,
            deletion_job_id=deletion[0] if deletion else None,
            deletion_status=deletion[1] if deletion else None,
        )
