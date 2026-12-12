from __future__ import annotations

import asyncio
import json
import time

import pytest
from redis import exceptions as rex

from app.models.connection import StandaloneConfig
from app.models.deletion import DeleteOptions
from app.models.run import RunSettings, RunStatus
from app.models.verification import JobStatus, VerifyRequest
from app.services.deletion_service import DeletionJob
from app.services.ingestion_service import IngestionRun
from app.services.verification_service import VerificationJob
from tests.fakes import FakeStore, factory_for

CONN = StandaloneConfig(mode="standalone", host="127.0.0.1")


def make_run(store: FakeStore, **settings: object) -> IngestionRun:
    base: dict[str, object] = {"tps": 5000, "total_count": 1000, "key_prefix": "t", "retry_backoff_ms": 10}
    base.update(settings)
    return IngestionRun("20261212T000000-abcdef", CONN, RunSettings(**base), factory_for(store))  # type: ignore[arg-type]


async def test_ingestion_completes_in_order_with_correct_values() -> None:
    store = FakeStore()
    run = make_run(store)
    await run.execute()
    assert run.status == RunStatus.COMPLETED
    assert (run.attempted, run.succeeded, run.failed) == (1000, 1000, 0)
    assert run.last_success_seq == 1000
    value = json.loads(store.data[run.key_for(7)])
    assert value["sequence"] == 7 and value["run_id"] == run.run_id and "created_at" in value


async def test_tps_pacing_uses_cumulative_schedule() -> None:
    store = FakeStore()
    run = make_run(store, tps=2000, total_count=1000)
    t0 = time.monotonic()
    await run.execute()
    elapsed = time.monotonic() - t0
    # 1000건 / 2000 TPS = 0.5초 (첫 항목은 즉시 전송되므로 약 0.4995초)
    assert 0.45 <= elapsed <= 0.8, elapsed


async def test_sending_continues_while_redis_is_down() -> None:
    """Redis 장애 중에도 응답을 기다리지 않고 목표 TPS대로 다음 sequence를 계속 보낸다."""
    store = FakeStore()
    run = make_run(store, tps=1000, total_count=2000)
    now = time.monotonic()
    store.down_from, store.down_until, store.down_latency = now + 0.5, now + 1.2, 1.0  # 응답에 1초 걸리는 장애
    t0 = time.monotonic()
    await run.execute()
    elapsed = time.monotonic() - t0
    # 장애가 없을 때와 같은 2초 + 마지막 응답 대기 정도만 걸려야 한다(장애 구간만큼 밀리면 안 됨).
    assert elapsed < 2.4, elapsed
    assert run.status == RunStatus.COMPLETED
    assert run.attempted == 2000 and run.succeeded + run.failed == 2000
    assert 500 <= run.failed <= 900, run.failed
    # 실패는 장애 구간의 연속된 sequence여야 한다.
    ranges = run.failed_seqs.ranges()
    assert len(ranges) == 1 and ranges[0][1] - ranges[0][0] + 1 == run.failed
    assert run.dropped == 0 and run.in_flight == 0
    assert len(store.data) == run.succeeded


async def test_in_flight_limit_drops_instead_of_blocking() -> None:
    store = FakeStore()
    run = make_run(store, tps=1000, total_count=500, max_in_flight=3)
    now = time.monotonic()
    store.down_from, store.down_until, store.down_latency = now, now + 10, 0.3
    t0 = time.monotonic()
    await run.execute()
    assert time.monotonic() - t0 < 1.2
    assert run.failed == 500 and run.dropped > 0 and run.succeeded == 0
    assert len(run.failed_seqs) == 500


async def test_retry_then_success_is_idempotent() -> None:
    store = FakeStore()
    run = make_run(store, max_retries=2)
    key = run.key_for(10)
    store.fail_writes[key] = 2  # 두 번 실패 후 세 번째 시도 성공
    await run.execute()
    assert run.succeeded == 1000 and run.failed == 0
    assert run.retry_count >= 2
    assert json.loads(store.data[key])["sequence"] == 10


async def test_retries_are_bounded_and_failures_recorded() -> None:
    store = FakeStore()
    run = make_run(store, max_retries=1)
    for seq in range(100, 111):
        store.fail_writes[run.key_for(seq)] = 99
    await run.execute()
    assert run.status == RunStatus.COMPLETED
    assert run.failed == 11 and run.succeeded == 989
    assert run.failed_seqs.ranges() == [(100, 110)]
    assert run.last_error and "연결" in run.last_error


async def test_stop_is_cooperative() -> None:
    store = FakeStore()
    run = make_run(store, tps=1000, total_count=100_000)
    task = asyncio.create_task(run.execute())
    await asyncio.sleep(0.3)
    run.request_stop()
    assert run.status == RunStatus.STOPPING
    await asyncio.wait_for(task, 2)
    assert run.status == RunStatus.STOPPED
    assert 0 < run.attempted < 100_000
    assert run.succeeded + run.failed == run.attempted
    assert run.in_flight == 0
    assert len(store.data) == run.succeeded


async def test_connect_failure_marks_failed() -> None:
    store = FakeStore()
    store.connect_error = rex.AuthenticationError("WRONGPASS invalid username-password pair")
    run = make_run(store)
    await run.execute()
    assert run.status == RunStatus.FAILED
    assert run.last_error and "인증" in run.last_error


async def test_verification_classifies_missing() -> None:
    store = FakeStore()
    run = make_run(store, max_retries=0)
    for seq in (5, 6):
        store.fail_writes[run.key_for(seq)] = 99  # 쓰기 실패
    store.drop_after_ack.add(run.key_for(50))  # 성공 응답 후 유실
    await run.execute()
    # 별도 키 값 변조
    store.data[run.key_for(60)] = json.dumps({"sequence": 61, "run_id": run.run_id})

    job = VerificationJob(run, VerifyRequest(batch_size=100, max_keys_per_sec=0), factory_for(store))
    await job.execute()
    snap = job.snapshot()
    assert snap.status == JobStatus.COMPLETED
    assert (snap.total_to_check, snap.missing, snap.present) == (1000, 3, 997)
    assert snap.missing_write_failed == 2 and snap.missing_after_ack == 1
    assert snap.mismatched == 1 and snap.mismatch_samples[0].sequence == 60
    assert snap.loss_rate_pct == pytest.approx(0.3)
    assert job.missing.ranges() == [(5, 6), (50, 50)]
    assert snap.started_at and snap.finished_at


async def test_verification_target_scope_counts_not_attempted() -> None:
    store = FakeStore()
    run = make_run(store, tps=1000, total_count=10_000)
    task = asyncio.create_task(run.execute())
    await asyncio.sleep(0.2)
    run.request_stop()
    await task
    job = VerificationJob(run, VerifyRequest(scope="target", max_keys_per_sec=0), factory_for(store))
    await job.execute()
    snap = job.snapshot()
    assert snap.total_to_check == 10_000
    assert snap.missing_not_attempted == 10_000 - run.last_attempted_seq
    assert snap.missing_after_ack == 0


async def test_deletion_only_touches_own_keys() -> None:
    store = FakeStore()
    run = make_run(store, total_count=300)
    await run.execute()
    other = make_run(store, total_count=10)
    other.run_id = "20261212T000001-123456"
    await other.execute()
    store.data["t:session:abc"] = "foreign"
    store.data["t:20261212T000000-abcdef:notanumber"] = "foreign"
    store.data["other:x"] = "foreign"

    job = DeletionJob(
        scope="run", connection=CONN, key_prefix="t", run_id=run.run_id,
        options=DeleteOptions(batch_size=50, max_keys_per_sec=0), target_factory=factory_for(store),
    )
    await job.execute()
    assert job.status == JobStatus.COMPLETED
    assert job.deleted == 300 and job.skipped_foreign == 1
    assert "t:session:abc" in store.data and "other:x" in store.data
    assert sum(1 for k in store.data if k.startswith(f"t:{other.run_id}:")) == 10

    pjob = DeletionJob(
        scope="prefix", connection=CONN, key_prefix="t", run_id=None,
        options=DeleteOptions(max_keys_per_sec=0), target_factory=factory_for(store),
    )
    await pjob.execute()
    assert pjob.deleted == 10
    assert set(store.data) == {"t:session:abc", "t:20261212T000000-abcdef:notanumber", "other:x"}
