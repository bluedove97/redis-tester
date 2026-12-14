"""TPS 기반 순차 데이터 입력 엔진.

- 단일 생산자(스케줄러) 하나가 sequence를 1부터 순서대로 생성해 전송한다.
- 속도는 monotonic clock 기준 누적 목표 시각으로 제어한다: k번째 항목의 목표 시각은
  ``start + (k - 1) / tps``. 매 tick마다 목표 시각이 지난 항목을 비트랜잭션 파이프라인
  (최대 batch_max)으로 묶어 보낸다.
- **응답을 기다리지 않는다.** 각 파이프라인은 백그라운드 task로 전송되고 스케줄러는 곧바로
  다음 sequence로 넘어간다. Redis가 내려가 있어도 sequence는 목표 TPS대로 계속 전송되며,
  각 sequence의 성공/실패는 응답(또는 timeout)이 도착할 때 따로 집계된다. 따라서 장애 구간의
  sequence는 '실패'로 남고, 최종 검증에서 유실률로 확인할 수 있다.
- 재시도는 기본 0회(한 번만 전송). 설정하더라도 백그라운드 task 안에서만 일어나므로 전송
  스케줄을 막지 않는다. 같은 sequence의 재시도는 같은 key/value로 SET 하므로 멱등적이다.
- 동시에 응답을 기다리는 파이프라인 수는 max_in_flight로 제한한다(연결 폭주 방지).
  한도에 도달하면 해당 sequence는 전송하지 않고 즉시 실패(dropped)로 집계해 스케줄을 유지한다.
- 중단은 cooperative cancellation: stop 이벤트를 확인한 뒤 새 전송을 시작하지 않고,
  이미 보낸 파이프라인의 응답을 끝까지 받아 집계한 뒤 ``stopped``로 전환한다.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections import deque
from datetime import datetime
from typing import Any

from app.core import clock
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
_TICK_S = 0.005  # 스케줄러 최소 깨어남 간격(작은 batch로 묶기)


def _now() -> datetime:
    return clock.now()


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

        self.attempted = 0  # 스케줄러가 처리한 sequence 수(전송 + dropped, 재시도 제외)
        self.succeeded = 0
        self.failed = 0  # 실패 응답/timeout + dropped
        self.dropped = 0  # 동시 전송 한도 초과로 보내지 못한 수(failed에 포함)
        self.retry_count = 0
        self.error_count = 0
        self.last_attempted_seq = 0
        self.last_success_seq = 0
        self.failed_seqs = RangeSet()
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None

        self._stop = asyncio.Event()
        self._samples: deque[tuple[float, int, int]] = deque()
        self._inflight: set[asyncio.Task[None]] = set()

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
            for t in list(self._inflight):
                t.cancel()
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
        # 이벤트 루프가 1초 이상 멈췄던 경우(catch_up=False) 기준 시각을 재설정해 몰아치기를 막는다.
        lag_limit = max(s.batch_max, s.tps)
        try:
            while next_seq <= total and not self._stop.is_set():
                now = time.monotonic()
                self._sample(now)
                due = min(total, int((now - start) * tps) + 1)  # 목표 시각이 지난 항목 수
                backlog = due - next_seq + 1
                if backlog <= 0:
                    # 다음 항목 목표 시각까지 대기. 단 최소 tick 단위로 깨어나 작은 batch로 묶는다.
                    wake_at = max(start + (next_seq - 1) / tps, now + _TICK_S)
                    await sleep_or_stop(self._stop, wake_at - now)
                    continue
                if not s.catch_up and backlog > lag_limit:
                    start = now - (next_seq - 1) / tps
                    backlog = 1
                while backlog > 0:
                    n = min(backlog, s.batch_max)
                    self._dispatch(target, next_seq, n)
                    next_seq += n
                    backlog -= n
                await asyncio.sleep(0)  # 응답 처리 task에 실행 기회를 준다
        finally:
            # 중단/완료 시: 새 전송은 하지 않고, 이미 보낸 명령의 응답을 끝까지 받아 집계한다.
            if self._inflight:
                await asyncio.gather(*list(self._inflight), return_exceptions=True)
            self._sample(time.monotonic())

    def _dispatch(self, target: RedisTarget, first: int, n: int) -> None:
        """응답을 기다리지 않고 파이프라인 전송 task를 띄운다."""
        self.attempted += n
        self.last_attempted_seq = first + n - 1
        if len(self._inflight) >= self.settings.max_in_flight:
            self.dropped += n
            self.failed += n
            self.failed_seqs.add_range(first, first + n - 1)
            self.last_error = (
                f"처리 중인 파이프라인 수가 동시 처리 한도(max_in_flight={self.settings.max_in_flight}개)에 도달해 "
                f"sequence {first}~{first + n - 1}을 전송하지 않고 실패로 처리했습니다. "
                "이 애플리케이션 서버의 CPU 부족 또는 Redis 응답 지연이 원인일 수 있습니다. "
                "목표 TPS를 낮추거나 서버 CPU를 늘리세요."
            )
            self.last_error_at = _now()
            return
        task = asyncio.create_task(self._send_batch(target, first, n))
        self._inflight.add(task)
        task.add_done_callback(self._inflight.discard)

    async def _send_batch(self, target: RedisTarget, first: int, n: int) -> None:
        s = self.settings
        created_at = _now().isoformat(timespec="milliseconds")
        padding = "x" * s.value_padding_bytes
        pending: list[tuple[int, tuple[str, str]]] = [
            (seq, (self.key_for(seq), build_value(seq, self.run_id, created_at, padding)))
            for seq in range(first, first + n)
        ]
        attempt = 0
        try:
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
                        if seq > self.last_success_seq:
                            self.last_success_seq = seq
                pending = still
                if not still:
                    break
                self.error_count += len(still)
                if last_exc is not None:
                    self._record_error(last_exc)
                if attempt >= s.max_retries or self._stop.is_set():
                    break
                attempt += 1
                self.retry_count += len(still)
                backoff = min(_MAX_BACKOFF_S, s.retry_backoff_ms / 1000 * (2 ** (attempt - 1)))
                await sleep_or_stop(self._stop, backoff)
        except Exception as exc:  # noqa: BLE001 - 어떤 예외든 해당 sequence는 실패로 집계
            self._record_error(exc)
        finally:
            # 응답을 받지 못한 나머지(예외, 취소 포함)는 모두 실패로 집계한다.
            for seq, _ in pending:
                self.failed_seqs.add(seq)
            self.failed += len(pending)

    def _record_error(self, exc: BaseException) -> None:
        err = classify(exc)
        self.last_error = err.text()
        self.last_error_at = _now()

    def _sample(self, now: float) -> None:
        if self._samples and now - self._samples[-1][0] < 0.1:
            return
        self._samples.append((now, self.attempted, self.succeeded))
        while len(self._samples) > 2 and now - self._samples[0][0] > _RATE_WINDOW_S:
            self._samples.popleft()

    @property
    def in_flight(self) -> int:
        return max(0, self.attempted - self.succeeded - self.failed)

    # ------------------------------------------------------------------ 조회
    def _rates(self) -> tuple[float, float]:
        """최근 측정 구간의 (전송 TPS, 성공 TPS)."""
        if self.status not in (RunStatus.RUNNING, RunStatus.STOPPING):
            return 0.0, 0.0
        now = time.monotonic()
        base = next((x for x in self._samples if now - x[0] <= _RATE_WINDOW_S), None)
        if base is None:
            return 0.0, 0.0
        dt = now - base[0]
        if dt < 0.2:
            return 0.0, 0.0
        return (self.attempted - base[1]) / dt, (self.succeeded - base[2]) / dt

    def elapsed_s(self) -> float:
        if self._t_start is None:
            return 0.0
        end = self._t_end if self._t_end is not None else time.monotonic()
        return max(0.0, end - self._t_start)

    def snapshot(self, verification_status: str | None = None, deletion: tuple[str, str] | None = None) -> RunSnapshot:
        s = self.settings
        send_rate, success_rate = self._rates()
        elapsed = self.elapsed_s()
        remaining = max(0, s.total_count - self.attempted)
        eta: float | None = None
        if self.status == RunStatus.RUNNING and remaining > 0:
            rate = min(float(s.tps), send_rate) if send_rate > 0 else float(s.tps)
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
            current_tps=round(send_rate, 1),
            success_tps=round(success_rate, 1),
            average_tps=round(self.attempted / elapsed, 1) if elapsed > 0 else 0.0,
            below_target=running and send_rate < s.tps * 0.9,
            total_count=s.total_count,
            attempted=self.attempted,
            succeeded=self.succeeded,
            failed=self.failed,
            dropped=self.dropped,
            in_flight=self.in_flight,
            remaining=remaining,
            progress_pct=round(self.attempted / s.total_count * 100, 2),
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
