from __future__ import annotations

import asyncio
import logging
import time

from app.models.connection import ConnectionTestResult
from app.redis_clients.errors import classify
from app.redis_clients.factory import AnyConfig, TargetFactory, create_target

logger = logging.getLogger(__name__)


def overall_timeout(cfg: AnyConfig) -> float:
    """topology 탐색(Sentinel/Cluster)은 여러 노드를 거치므로 여유를 둔다."""
    return cfg.connect_timeout + cfg.socket_timeout * 2 + 5


async def test_connection(cfg: AnyConfig, factory: TargetFactory = create_target) -> ConnectionTestResult:
    started = time.perf_counter()
    target = None
    try:
        target = factory(cfg)
        await asyncio.wait_for(target.connect(), timeout=overall_timeout(cfg))
        ping_started = time.perf_counter()
        await target.ping()
        latency_ms = (time.perf_counter() - ping_started) * 1000
        details = await asyncio.wait_for(target.describe(), timeout=overall_timeout(cfg))
        logger.info(
            "connection test ok",
            extra={"connection": cfg.summary(), "elapsed_ms": round((time.perf_counter() - started) * 1000, 1)},
        )
        return ConnectionTestResult(
            ok=True,
            mode=cfg.mode,
            message="연결에 성공했습니다.",
            latency_ms=round(latency_ms, 2),
            server_version=details.get("redis_version"),
            details=details,
        )
    except Exception as exc:  # noqa: BLE001 - 모든 연결 오류를 사용자 메시지로 변환
        err = classify(exc)
        logger.warning("connection test failed", extra={"connection": cfg.summary(), "error_code": err.code, "detail": err.detail})
        return ConnectionTestResult(ok=False, mode=cfg.mode, message=err.text(), error_code=err.code)
    finally:
        if target is not None:
            await target.close()
