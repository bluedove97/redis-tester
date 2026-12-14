"""실행/검증/삭제 작업 관리자.

장시간 작업은 FastAPI 요청 수명과 분리된 asyncio task로 실행한다. 브라우저 연결이
끊어져도 작업은 계속되며, 상태는 메모리에 보관되어 재접속 시 다시 조회할 수 있다.

한계: 상태와 취소 신호는 이 프로세스 메모리에만 있다. 다중 worker/프로세스로 배포하면
요청이 다른 프로세스로 가서 실행을 찾지 못하므로 단일 프로세스(--workers 1)로 실행한다.
서버 재시작 후 복구가 필요하면 ``RunStore`` 구현을 SQLite/PostgreSQL 기반으로 교체한다.
"""

from __future__ import annotations

import abc
import asyncio
import logging
from collections.abc import Coroutine
from dataclasses import dataclass, field
from typing import Any

from app.core.config import Settings
from app.models.deletion import DeletePrefixRequest, DeleteRunRequest
from app.models.flush import FLUSH_CONFIRM_TEXT, FlushRequest, FlushResult
from app.models.run import CreateRunRequest, RunSnapshot
from app.models.verification import VerifyRequest
from app.redis_clients.factory import TargetFactory, create_target
from app.services import keys
from app.services.deletion_service import DeletionJob
from app.services.flush_service import flush_db
from app.services.ingestion_service import IngestionRun
from app.services.verification_service import VerificationJob

logger = logging.getLogger(__name__)


class NotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


@dataclass
class RunContext:
    run: IngestionRun
    task: asyncio.Task[None] | None = None
    verification: VerificationJob | None = None
    verification_task: asyncio.Task[None] | None = None
    deletion: DeletionJob | None = None
    extras: dict[str, Any] = field(default_factory=dict)

    @property
    def busy(self) -> bool:
        """실행/검증/삭제 중 하나라도 진행 중이면 True."""
        return (
            not self.run.status.is_terminal
            or (self.verification is not None and not self.verification.status.is_terminal)
            or (self.deletion is not None and not self.deletion.status.is_terminal)
        )

    def snapshot(self) -> RunSnapshot:
        v = self.verification.status.value if self.verification else None
        d = (self.deletion.job_id, self.deletion.status.value) if self.deletion else None
        return self.run.snapshot(verification_status=v, deletion=d)


class RunStore(abc.ABC):
    """실행 메타데이터 저장소 인터페이스. 초기 구현은 메모리."""

    @abc.abstractmethod
    def add(self, ctx: RunContext) -> None: ...

    @abc.abstractmethod
    def get(self, run_id: str) -> RunContext | None: ...

    @abc.abstractmethod
    def list(self) -> list[RunContext]: ...

    @abc.abstractmethod
    def remove(self, run_id: str) -> None: ...


class InMemoryRunStore(RunStore):
    def __init__(self) -> None:
        self._runs: dict[str, RunContext] = {}

    def add(self, ctx: RunContext) -> None:
        self._runs[ctx.run.run_id] = ctx

    def get(self, run_id: str) -> RunContext | None:
        return self._runs.get(run_id)

    def list(self) -> list[RunContext]:
        return sorted(self._runs.values(), key=lambda c: c.run.created_at, reverse=True)

    def remove(self, run_id: str) -> None:
        self._runs.pop(run_id, None)


class RunManager:
    def __init__(
        self,
        settings: Settings,
        store: RunStore | None = None,
        target_factory: TargetFactory = create_target,
    ) -> None:
        self._settings = settings
        self._store = store or InMemoryRunStore()
        self._factory = target_factory
        self._tasks: set[asyncio.Task[None]] = set()
        self._deletions: dict[str, DeletionJob] = {}
        self._flushing = False

    # ------------------------------------------------------------------ 공통
    def _spawn(self, coro: Coroutine[Any, Any, None], name: str) -> asyncio.Task[None]:
        task = asyncio.create_task(coro, name=name)
        self._tasks.add(task)

        def _done(t: asyncio.Task[None]) -> None:
            self._tasks.discard(t)
            if not t.cancelled() and t.exception() is not None:
                logger.error("background task crashed", extra={"task": name}, exc_info=t.exception())

        task.add_done_callback(_done)
        return task

    def _evict(self) -> None:
        runs = self._store.list()
        excess = len(runs) - self._settings.max_runs_kept
        for ctx in reversed(runs):
            if excess <= 0:
                break
            if not ctx.busy:
                self._store.remove(ctx.run.run_id)
                excess -= 1

    async def shutdown(self, timeout: float = 10.0) -> None:
        for ctx in self._store.list():
            ctx.run.request_stop()
            if ctx.verification:
                ctx.verification.request_stop()
        for job in self._deletions.values():
            job.request_stop()
        if self._tasks:
            _, pending = await asyncio.wait(set(self._tasks), timeout=timeout)
            for t in pending:
                t.cancel()

    # ------------------------------------------------------------------ 실행
    def create_run(self, req: CreateRunRequest) -> RunContext:
        run = IngestionRun(keys.new_run_id(self._run_ids()), req.connection, req.settings, self._factory)
        ctx = RunContext(run=run)
        self._store.add(ctx)
        self._evict()
        ctx.task = self._spawn(run.execute(), f"run:{run.run_id}")
        logger.info(
            "run created",
            extra={"run_id": run.run_id, "connection": req.connection.summary(), "settings": req.settings.model_dump()},
        )
        return ctx

    def _run_ids(self) -> set[str]:
        return {c.run.run_id for c in self._store.list()}

    def get(self, run_id: str) -> RunContext:
        ctx = self._store.get(run_id)
        if ctx is None:
            raise NotFoundError(f"실행을 찾을 수 없습니다: {run_id}")
        return ctx

    def list(self) -> list[RunContext]:
        return self._store.list()

    def stop(self, run_id: str) -> RunContext:
        ctx = self.get(run_id)
        ctx.run.request_stop()
        return ctx

    # ------------------------------------------------------------------ 검증
    def start_verification(self, run_id: str, req: VerifyRequest) -> VerificationJob:
        ctx = self.get(run_id)
        if not ctx.run.status.is_terminal:
            raise ConflictError("입력이 끝난(completed/stopped/failed) 실행만 검증할 수 있습니다.")
        if ctx.verification and not ctx.verification.status.is_terminal:
            raise ConflictError("이미 검증이 진행 중입니다.")
        if ctx.deletion and not ctx.deletion.status.is_terminal:
            raise ConflictError("삭제 작업이 진행 중입니다.")
        job = VerificationJob(ctx.run, req, self._factory, self._settings.max_mismatch_samples)
        ctx.verification = job
        ctx.verification_task = self._spawn(job.execute(), f"verify:{run_id}")
        return job

    def get_verification(self, run_id: str) -> VerificationJob:
        ctx = self.get(run_id)
        if ctx.verification is None:
            raise NotFoundError("검증 결과가 없습니다. 먼저 검증을 실행하세요.")
        return ctx.verification

    def stop_verification(self, run_id: str) -> VerificationJob:
        job = self.get_verification(run_id)
        job.request_stop()
        return job

    # ------------------------------------------------------------------ 삭제
    def start_run_deletion(self, run_id: str, req: DeleteRunRequest) -> DeletionJob:
        ctx = self.get(run_id)
        if req.confirm_run_id.strip() != run_id:
            raise ConflictError("확인용 run_id가 일치하지 않습니다.")
        if not ctx.run.status.is_terminal:
            raise ConflictError("입력 중인 실행은 삭제할 수 없습니다. 먼저 중단하세요.")
        if ctx.verification and not ctx.verification.status.is_terminal:
            raise ConflictError("검증이 진행 중입니다.")
        if ctx.deletion and not ctx.deletion.status.is_terminal:
            raise ConflictError("이미 삭제가 진행 중입니다.")
        job = DeletionJob(
            scope="run",
            connection=ctx.run.connection,
            key_prefix=ctx.run.settings.key_prefix,
            run_id=run_id,
            options=req,
            target_factory=self._factory,
        )
        ctx.deletion = job
        self._register_deletion(job)
        return job

    def start_prefix_deletion(self, req: DeletePrefixRequest) -> DeletionJob:
        if req.confirm_text.strip() != req.key_prefix:
            raise ConflictError("확인 문구가 prefix와 일치하지 않습니다.")
        for ctx in self._store.list():
            if ctx.run.settings.key_prefix == req.key_prefix and ctx.busy:
                raise ConflictError(f"같은 prefix를 쓰는 작업이 진행 중입니다: {ctx.run.run_id}")
        for job in self._deletions.values():
            if job.key_prefix == req.key_prefix and not job.status.is_terminal:
                raise ConflictError("같은 prefix의 삭제 작업이 이미 진행 중입니다.")
        job = DeletionJob(
            scope="prefix",
            connection=req.connection,
            key_prefix=req.key_prefix,
            run_id=None,
            options=req,
            target_factory=self._factory,
        )
        self._register_deletion(job)
        return job

    def _register_deletion(self, job: DeletionJob) -> None:
        self._deletions[job.job_id] = job
        # 오래된 종료 작업 정리
        done = [j for j in self._deletions.values() if j.status.is_terminal]
        for old in sorted(done, key=lambda j: j.created_at)[: max(0, len(self._deletions) - 100)]:
            self._deletions.pop(old.job_id, None)
        self._spawn(job.execute(), f"delete:{job.job_id}")
        logger.info("deletion created", extra={"job_id": job.job_id, "scope": job.scope, "pattern": job.pattern})

    def get_deletion(self, job_id: str) -> DeletionJob:
        job = self._deletions.get(job_id)
        if job is None:
            raise NotFoundError(f"삭제 작업을 찾을 수 없습니다: {job_id}")
        return job

    def list_deletions(self) -> list[DeletionJob]:
        return sorted(self._deletions.values(), key=lambda j: j.created_at, reverse=True)

    def stop_deletion(self, job_id: str) -> DeletionJob:
        job = self.get_deletion(job_id)
        job.request_stop()
        return job

    # ------------------------------------------------------------------ DB 전체 삭제
    async def flush_db(self, req: FlushRequest) -> FlushResult:
        """FLUSHDB ASYNC. 확인 문구가 맞고, 진행 중인 입력/검증/삭제 작업이 없을 때만 실행한다."""
        if req.confirm_text.strip() != FLUSH_CONFIRM_TEXT:
            raise ConflictError(f"확인 문구가 일치하지 않습니다. '{FLUSH_CONFIRM_TEXT}'를 입력하세요.")
        busy = [c.run.run_id for c in self._store.list() if c.busy]
        if busy:
            raise ConflictError(f"진행 중인 입력/검증/삭제 작업이 있습니다: {', '.join(busy)}. 먼저 중단하거나 끝난 뒤 실행하세요.")
        if any(not j.status.is_terminal for j in self._deletions.values()):
            raise ConflictError("진행 중인 삭제 작업이 있습니다. 끝난 뒤 실행하세요.")
        if self._flushing:
            raise ConflictError("이미 FLUSHDB가 실행 중입니다.")
        self._flushing = True
        try:
            return await flush_db(req.connection, self._factory)
        finally:
            self._flushing = False
