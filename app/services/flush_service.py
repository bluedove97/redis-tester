"""DB 전체 삭제(FLUSHDB ASYNC).

- SCAN 없이 연결한 DB의 모든 키를 지운다. 이 도구의 테스트 데이터뿐 아니라 같은 DB의
  다른 키도 모두 지워지므로, 호출 전에 사용자가 확인 문구를 직접 입력해야 한다(API에서 검사).
- Standalone: 연결한 DB 번호, Sentinel: 현재 Master(Replica는 복제로 반영), Cluster: 모든 primary.
- ``FLUSHDB ASYNC``를 사용해 메모리 해제를 백그라운드로 돌려 Redis를 막지 않는다.
- ACL(-@dangerous)이나 rename-command로 막혀 있으면 노드별 오류로 그대로 보고한다.
"""

from __future__ import annotations

import asyncio
import logging

from app.core import clock
from app.models.flush import FlushNodeResult, FlushPreview, FlushResult
from app.redis_clients.base import RedisTarget
from app.redis_clients.errors import classify
from app.redis_clients.factory import AnyConfig, TargetFactory, create_target
from app.services.connection_service import overall_timeout

logger = logging.getLogger(__name__)


class FlushConnectError(Exception):
    """대상 Redis 연결/토폴로지 탐색 실패. 메시지는 사용자용으로 분류된 문구."""


def _db(cfg: AnyConfig) -> int:
    return int(getattr(cfg, "db", 0))


def _label(cfg: AnyConfig, node: str) -> str:
    if cfg.mode == "cluster":
        return node
    if cfg.mode == "sentinel":
        return f"master({cfg.master_name})"
    return str(cfg.summary().get("endpoint", node))


async def _open(cfg: AnyConfig, factory: TargetFactory) -> RedisTarget:
    target = factory(cfg)
    try:
        await asyncio.wait_for(target.connect(), timeout=overall_timeout(cfg))
    except Exception as exc:  # noqa: BLE001 - 사용자 메시지로 변환
        await target.close()
        raise FlushConnectError(classify(exc).text()) from exc
    return target


async def _dbsize(target: RedisTarget, node: str) -> tuple[int | None, str | None]:
    try:
        return await target.dbsize(node), None
    except Exception as exc:  # noqa: BLE001 - 노드별로 보고
        return None, classify(exc).text()


async def preview_flush(cfg: AnyConfig, factory: TargetFactory = create_target) -> FlushPreview:
    target = await _open(cfg, factory)
    try:
        nodes: list[FlushNodeResult] = []
        for node in target.scan_node_names():
            size, err = await _dbsize(target, node)
            nodes.append(FlushNodeResult(node=_label(cfg, node), keys_before=size, ok=err is None, error=err))
        return FlushPreview(
            connection=cfg.summary(),
            db=_db(cfg),
            nodes=nodes,
            total_keys=sum(n.keys_before or 0 for n in nodes),
        )
    finally:
        await target.close()


async def flush_db(cfg: AnyConfig, factory: TargetFactory = create_target) -> FlushResult:
    started = clock.now()
    target = await _open(cfg, factory)
    try:
        nodes: list[FlushNodeResult] = []
        for node in target.scan_node_names():
            result = FlushNodeResult(node=_label(cfg, node))
            result.keys_before, _ = await _dbsize(target, node)
            try:
                await target.flushdb(node)
            except Exception as exc:  # noqa: BLE001 - 한 노드가 실패해도 나머지 노드는 계속
                result.ok = False
                result.error = classify(exc).text()
            else:
                result.keys_after, _ = await _dbsize(target, node)
            nodes.append(result)
    finally:
        await target.close()

    ok = all(n.ok for n in nodes)
    failed = sum(1 for n in nodes if not n.ok)
    total_before = sum(n.keys_before or 0 for n in nodes)
    if ok:
        message = f"FLUSHDB를 {len(nodes)}개 노드에서 실행했습니다. 삭제 전 키 수: {total_before:,}"
    else:
        message = f"{len(nodes)}개 노드 중 {failed}개 노드에서 FLUSHDB가 실패했습니다. 노드별 오류를 확인하세요."
    log = logger.warning if ok else logger.error
    log(
        "flushdb executed",
        extra={
            "connection": cfg.summary(),
            "db": _db(cfg),
            "keys_before": total_before,
            "nodes": [n.model_dump() for n in nodes],
            "ok": ok,
        },
    )
    return FlushResult(
        connection=cfg.summary(),
        db=_db(cfg),
        ok=ok,
        nodes=nodes,
        total_before=total_before,
        started_at=started,
        finished_at=clock.now(),
        message=message,
    )
