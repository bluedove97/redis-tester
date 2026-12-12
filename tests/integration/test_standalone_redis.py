"""실제 Redis(Standalone) 통합 테스트.

접속 정보는 프로젝트 루트 ``.env``(또는 환경변수)의 TEST_REDIS_IP / TEST_REDIS_PORT /
TEST_REDIS_PASSWORD를 사용한다. 접속할 수 없으면 건너뛴다.
"""

from __future__ import annotations

import os
import re
from pathlib import Path

import pytest

from app.models.connection import StandaloneConfig
from app.models.deletion import DeleteOptions
from app.models.run import RunSettings, RunStatus
from app.models.verification import VerifyRequest
from app.services import keys
from app.services.connection_service import test_connection as check_connection
from app.services.deletion_service import DeletionJob
from app.services.ingestion_service import IngestionRun
from app.services.verification_service import VerificationJob


def _load_env() -> dict[str, str]:
    env: dict[str, str] = {}
    path = Path(__file__).resolve().parents[2] / ".env"
    if path.exists():
        for line in path.read_text().splitlines():
            m = re.match(r"\s*([A-Za-z_][A-Za-z0-9_]*)\s*[:=]\s*(.*?)\s*$", line)
            if m and not line.lstrip().startswith("#"):
                env[m[1]] = m[2].strip("'\"")
    env.update({k: v for k, v in os.environ.items() if k.startswith("TEST_REDIS_")})
    return env


ENV = _load_env()
pytestmark = pytest.mark.skipif("TEST_REDIS_IP" not in ENV, reason="TEST_REDIS_IP not configured")


def _cfg(password: str | None = None) -> StandaloneConfig:
    return StandaloneConfig(
        mode="standalone",
        host=ENV["TEST_REDIS_IP"],
        port=int(ENV.get("TEST_REDIS_PORT", "6379")),
        password=password if password is not None else ENV.get("TEST_REDIS_PASSWORD") or None,
        connect_timeout=2,
        socket_timeout=2,
    )


@pytest.fixture(scope="module")
async def reachable() -> None:
    res = await check_connection(_cfg())
    if not res.ok:
        pytest.skip(f"Redis not reachable: {res.message}")


async def test_connection_and_auth_error(reachable: None) -> None:
    assert (await check_connection(_cfg())).ok
    bad = await check_connection(_cfg(password="definitely-wrong"))
    assert not bad.ok and bad.error_code == "auth_failed"


async def test_wrong_port_refused() -> None:
    cfg = _cfg().model_copy(update={"port": 1})
    res = await check_connection(cfg)
    assert not res.ok and res.error_code in ("connection_refused", "timeout", "connection_lost")


async def test_ingest_verify_delete_roundtrip(reachable: None) -> None:
    run = IngestionRun(keys.new_run_id(), _cfg(), RunSettings(tps=5000, total_count=3000, key_prefix="it-test"))
    await run.execute()
    assert run.status == RunStatus.COMPLETED and run.succeeded == 3000

    job = VerificationJob(run, VerifyRequest(max_keys_per_sec=0))
    await job.execute()
    snap = job.snapshot()
    assert snap.present == 3000 and snap.missing == 0 and snap.mismatched == 0

    deletion = DeletionJob(
        scope="run", connection=_cfg(), key_prefix="it-test", run_id=run.run_id,
        options=DeleteOptions(max_keys_per_sec=0),
    )
    await deletion.execute()
    assert deletion.deleted == 3000 and deletion.errors == 0

    job2 = VerificationJob(run, VerifyRequest(max_keys_per_sec=0))
    await job2.execute()
    assert job2.snapshot().missing == 3000
