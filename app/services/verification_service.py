"""실행(run) 데이터 누락 검증.

키를 전부 수집(SCAN)하는 대신, 실행에서 생성하기로 한 sequence 범위를 기준으로
키를 직접 GET해 존재 여부와 Value를 확인한다.

- Cluster에서는 파이프라인이 key의 slot에 따라 각 primary로 명령을 나눠 보내므로
  모든 shard가 자동으로 검사 대상이 된다(단일 노드 SCAN 결과에 의존하지 않음).
- batch 크기와 초당 키 수 상한으로 Redis 부하를 제한한다.
- 오류로 확인하지 못한 키는 누락으로 단정하지 않고 ``unknown``으로 따로 집계한다.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime

from app.core import clock
from app.models.verification import JobStatus, Mismatch, VerificationSnapshot, VerifyRequest
from app.redis_clients.base import RedisTarget
from app.redis_clients.errors import classify
from app.redis_clients.factory import TargetFactory, create_target
from app.services.connection_service import overall_timeout
from app.services.ingestion_service import IngestionRun
from app.services.pacing import Pacer, sleep_or_stop
from app.services.rangeset import RangeSet

logger = logging.getLogger(__name__)

NOTE = (
    "검증 결과는 검사 시점에 Redis가 응답한 상태입니다. Redis 복제는 비동기이므로 Failover 직후에는 "
    "라우팅 오류나 복제 지연으로 일시적으로 누락처럼 보일 수 있습니다. 대기 시간을 두거나 재검증해 "
    "최종 유실 여부를 확인하세요. '성공 응답 후 누락'이 실제 데이터 유실에 해당합니다."
)


def _now() -> datetime:
    return clock.now()


class VerificationJob:
    def __init__(
        self,
        run: IngestionRun,
        request: VerifyRequest,
        target_factory: TargetFactory = create_target,
        max_mismatch_samples: int = 10_000,
    ) -> None:
        self.run = run
        self.request = request
        self._factory = target_factory
        self._max_samples = max_mismatch_samples

        self.status = JobStatus.PENDING
        self.created_at = _now()
        self.started_at: datetime | None = None
        self.finished_at: datetime | None = None
        self.range_start = 1
        self.range_end = run.last_attempted_seq if request.scope == "attempted" else run.settings.total_count
        self.checked = 0
        self.present = 0
        self.mismatched = 0
        self.missing = RangeSet()
        self.unknown = RangeSet()
        self.missing_after_ack = 0
        self.missing_write_failed = 0
        self.missing_not_attempted = 0
        self.present_but_write_failed = 0
        self.mismatch_samples: list[Mismatch] = []
        self.last_error: str | None = None
        self._stop = asyncio.Event()

    @property
    def total_to_check(self) -> int:
        return max(0, self.range_end - self.range_start + 1)

    def request_stop(self) -> None:
        if not self.status.is_terminal:
            self._stop.set()
            self.status = JobStatus.STOPPING

    async def execute(self) -> None:
        ctx = {"run_id": self.run.run_id, "range_end": self.range_end}
        target: RedisTarget | None = None
        try:
            if self.request.wait_seconds > 0:
                self.status = JobStatus.WAITING
                if await sleep_or_stop(self._stop, self.request.wait_seconds):
                    self._finish(JobStatus.STOPPED)
                    return
            target = self._factory(self.run.connection)
            await asyncio.wait_for(target.connect(), timeout=overall_timeout(self.run.connection))
            if self._stop.is_set():
                self._finish(JobStatus.STOPPED)
                return
            self.status = JobStatus.RUNNING
            self.started_at = _now()
            logger.info("verification started", extra=ctx)
            await self._scan_range(target)
            self._finish(JobStatus.STOPPED if self._stop.is_set() else JobStatus.COMPLETED)
        except asyncio.CancelledError:
            self._finish(JobStatus.STOPPED)
            raise
        except Exception as exc:  # noqa: BLE001 - 부분 결과는 보존
            self.last_error = classify(exc).text()
            logger.exception("verification failed", extra=ctx)
            self._finish(JobStatus.FAILED)
        finally:
            if target is not None:
                await target.close()
        logger.info(
            "verification finished",
            extra={**ctx, "status": self.status.value, "missing": len(self.missing), "unknown": len(self.unknown)},
        )

    def _finish(self, status: JobStatus) -> None:
        self.status = status
        self.finished_at = _now()

    async def _scan_range(self, target: RedisTarget) -> None:
        req = self.request
        pacer = Pacer(req.max_keys_per_sec)
        seq = self.range_start
        while seq <= self.range_end and not self._stop.is_set():
            batch = list(range(seq, min(self.range_end, seq + req.batch_size - 1) + 1))
            values = await self._get_with_retry(target, batch)
            for s, value in zip(batch, values, strict=True):
                self._classify(s, value)
            self.checked += len(batch)
            seq = batch[-1] + 1
            await pacer.consume(len(batch), self._stop)

    async def _get_with_retry(self, target: RedisTarget, seqs: list[int]) -> list[object]:
        out: dict[int, object] = {}
        pending = seqs
        attempt = 0
        while pending:
            results = await target.get_many([self.run.key_for(s) for s in pending])
            failed: list[int] = []
            for s, res in zip(pending, results, strict=True):
                if isinstance(res, BaseException):
                    failed.append(s)
                    self.last_error = classify(res).text()
                else:
                    out[s] = res
            if not failed:
                break
            if attempt >= self.request.max_retries or self._stop.is_set():
                for s in failed:
                    out[s] = _UNKNOWN
                break
            attempt += 1
            await sleep_or_stop(self._stop, min(5.0, 0.2 * (2 ** (attempt - 1))))
            pending = failed
        return [out[s] for s in seqs]

    def _classify(self, seq: int, value: object) -> None:
        run = self.run
        if value is _UNKNOWN:
            self.unknown.add(seq)
            return
        if value is None:
            self.missing.add(seq)
            if seq > run.last_attempted_seq:
                self.missing_not_attempted += 1
            elif seq in run.failed_seqs:
                self.missing_write_failed += 1
            else:
                self.missing_after_ack += 1
            return
        self.present += 1
        if seq in run.failed_seqs:
            self.present_but_write_failed += 1
        if self.request.check_values:
            reason = _check_value(value, seq, run.run_id)
            if reason:
                self.mismatched += 1
                if len(self.mismatch_samples) < self._max_samples:
                    self.mismatch_samples.append(Mismatch(sequence=seq, reason=reason))

    def snapshot(self, sample_limit: int = 100) -> VerificationSnapshot:
        total = self.total_to_check
        missing = len(self.missing)
        succeeded = self.run.succeeded
        return VerificationSnapshot(
            run_id=self.run.run_id,
            status=self.status,
            request=self.request,
            created_at=self.created_at,
            started_at=self.started_at,
            finished_at=self.finished_at,
            range_start=self.range_start,
            range_end=self.range_end,
            total_to_check=total,
            checked=self.checked,
            present=self.present,
            missing=missing,
            mismatched=self.mismatched,
            unknown=len(self.unknown),
            loss_rate_pct=round(missing / total * 100, 6) if total else 0.0,
            missing_after_ack=self.missing_after_ack,
            missing_write_failed=self.missing_write_failed,
            missing_not_attempted=self.missing_not_attempted,
            present_but_write_failed=self.present_but_write_failed,
            ack_loss_rate_pct=round(self.missing_after_ack / succeeded * 100, 6) if succeeded else 0.0,
            missing_ranges=self.missing.ranges()[:100],
            missing_range_count=self.missing.range_count,
            mismatch_samples=self.mismatch_samples[:sample_limit],
            progress_pct=round(self.checked / total * 100, 2) if total else 100.0,
            last_error=self.last_error,
            note=NOTE,
        )


class _Unknown:
    __slots__ = ()


_UNKNOWN = _Unknown()


def _check_value(value: object, seq: int, run_id: str) -> str | None:
    if not isinstance(value, str):
        return f"unexpected type {type(value).__name__}"
    try:
        data = json.loads(value)
    except ValueError:
        return "value is not JSON"
    if not isinstance(data, dict):
        return "value is not a JSON object"
    if data.get("sequence") != seq:
        return f"sequence mismatch: {data.get('sequence')!r}"
    if data.get("run_id") != run_id:
        return f"run_id mismatch: {data.get('run_id')!r}"
    return None
