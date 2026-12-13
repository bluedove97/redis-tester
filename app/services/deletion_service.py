"""테스트 데이터 삭제.

- 대상 키는 SCAN MATCH로 찾는다(KEYS 사용 안 함). Cluster는 모든 primary를 순회한다.
- SCAN 결과를 이 애플리케이션의 키 형식 정규식으로 한 번 더 걸러 다른 키는 절대 지우지 않는다.
- UNLINK 우선, 미지원 시 DEL. batch 단위 + 초당 키 수 상한으로 부하를 제한한다.
- 한 번의 SCAN 순회 중 오류가 있었으면 최대 max_passes까지 다시 순회한다.
"""

from __future__ import annotations

import asyncio
import logging
import secrets
from datetime import datetime
from typing import Literal

from app.core import clock
from app.models.deletion import DeleteOptions, DeletionSnapshot
from app.models.verification import JobStatus
from app.redis_clients.base import RedisTarget
from app.redis_clients.errors import classify
from app.redis_clients.factory import AnyConfig, TargetFactory, create_target
from app.services import keys
from app.services.connection_service import overall_timeout
from app.services.pacing import Pacer

logger = logging.getLogger(__name__)


def _now() -> datetime:
    return clock.now()


class DeletionJob:
    def __init__(
        self,
        *,
        scope: Literal["run", "prefix"],
        connection: AnyConfig,
        key_prefix: str,
        run_id: str | None,
        options: DeleteOptions,
        target_factory: TargetFactory = create_target,
    ) -> None:
        if scope == "run" and not run_id:
            raise ValueError("run scope requires run_id")
        self.job_id = f"del-{secrets.token_hex(6)}"
        self.scope = scope
        self.connection = connection
        self.key_prefix = key_prefix
        self.run_id = run_id
        self.options = options
        self._factory = target_factory
        self.pattern = keys.run_scan_pattern(key_prefix, run_id) if scope == "run" and run_id else keys.prefix_scan_pattern(key_prefix)
        self.matcher = keys.key_matcher(key_prefix, run_id if scope == "run" else None)

        self.status = JobStatus.PENDING
        self.created_at = _now()
        self.started_at: datetime | None = None
        self.finished_at: datetime | None = None
        self.passes = 0
        self.scanned = 0
        self.matched = 0
        self.deleted = 0
        self.skipped_foreign = 0
        self.errors = 0
        self.delete_command = "UNLINK"
        self.last_error: str | None = None
        self._stop = asyncio.Event()

    def request_stop(self) -> None:
        if not self.status.is_terminal:
            self._stop.set()
            self.status = JobStatus.STOPPING

    async def execute(self) -> None:
        ctx = {"job_id": self.job_id, "scope": self.scope, "pattern": self.pattern}
        target: RedisTarget | None = None
        try:
            target = self._factory(self.connection)
            await asyncio.wait_for(target.connect(), timeout=overall_timeout(self.connection))
            self.status = JobStatus.STOPPING if self._stop.is_set() else JobStatus.RUNNING
            self.started_at = _now()
            logger.info("deletion started", extra=ctx)
            pacer = Pacer(self.options.max_keys_per_sec)
            for _ in range(self.options.max_passes):
                if self._stop.is_set():
                    break
                self.passes += 1
                errors_before = self.errors
                await self._one_pass(target, pacer)
                if self.errors == errors_before:
                    break
            self._finish(JobStatus.STOPPED if self._stop.is_set() else JobStatus.COMPLETED)
        except asyncio.CancelledError:
            self._finish(JobStatus.STOPPED)
            raise
        except Exception as exc:  # noqa: BLE001 - 부분 결과 보존
            self.last_error = classify(exc).text()
            logger.exception("deletion failed", extra=ctx)
            self._finish(JobStatus.FAILED)
        finally:
            if target is not None:
                self.delete_command = target.delete_command
                await target.close()
        logger.info("deletion finished", extra={**ctx, "status": self.status.value, "deleted": self.deleted})

    async def _one_pass(self, target: RedisTarget, pacer: Pacer) -> None:
        size = self.options.batch_size
        async for batch in target.scan_keys(self.pattern, size):
            if self._stop.is_set():
                return
            self.scanned += len(batch)
            mine = [k for k in batch if self.matcher.match(k)]
            self.skipped_foreign += len(batch) - len(mine)
            self.matched += len(mine)
            for i in range(0, len(mine), size):
                chunk = mine[i : i + size]
                results = await target.delete_many(chunk)
                self.delete_command = target.delete_command
                for res in results:
                    if isinstance(res, BaseException):
                        self.errors += 1
                        self.last_error = classify(res).text()
                    else:
                        self.deleted += int(res or 0)
                await pacer.consume(len(chunk), self._stop)
                if self._stop.is_set():
                    return

    def _finish(self, status: JobStatus) -> None:
        self.status = status
        self.finished_at = _now()

    def snapshot(self) -> DeletionSnapshot:
        return DeletionSnapshot(
            job_id=self.job_id,
            scope=self.scope,
            key_prefix=self.key_prefix,
            run_id=self.run_id,
            pattern=self.pattern,
            key_regex=self.matcher.pattern,
            connection=self.connection.summary(),
            status=self.status,
            created_at=self.created_at,
            started_at=self.started_at,
            finished_at=self.finished_at,
            passes=self.passes,
            scanned=self.scanned,
            matched=self.matched,
            deleted=self.deleted,
            skipped_foreign=self.skipped_foreign,
            errors=self.errors,
            delete_command=self.delete_command,
            last_error=self.last_error,
        )
