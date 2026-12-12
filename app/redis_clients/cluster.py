from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator
from typing import Any

from redis.asyncio.cluster import ClusterNode, RedisCluster

from app.models.connection import ClusterConfig
from app.redis_clients.base import RedisTarget, common_connection_kwargs

logger = logging.getLogger(__name__)

_SCAN_NODE_RETRIES = 3


class ClusterTarget(RedisTarget):
    """redis-py RedisCluster 기반.

    - slot 위치는 클라이언트가 자동 탐색하고 MOVED/ASK, 노드 장애 시 topology를 다시 읽는다.
    - ``require_full_coverage=False``: 한 shard가 Failover 중이어도 나머지 shard에는 계속 쓴다.
    - SCAN은 노드 단위 명령이므로 ``get_primaries()``로 모든 primary를 순회한다.
    """

    mode = "cluster"

    def __init__(self, cfg: ClusterConfig) -> None:
        super().__init__()
        self._cfg = cfg
        kwargs = common_connection_kwargs(cfg)
        kwargs.pop("client_name", None)
        self._client = RedisCluster(
            startup_nodes=[ClusterNode(n.host, n.port) for n in cfg.nodes],
            require_full_coverage=False,
            read_from_replicas=False,
            **kwargs,
        )

    @property
    def client(self) -> RedisCluster:
        return self._client

    async def connect(self) -> None:
        await self._client.initialize()
        await self._client.ping()

    async def describe(self) -> dict[str, Any]:
        primaries = self._client.get_primaries()
        replicas = self._client.get_replicas()
        info = await self._client.cluster_info(target_nodes=primaries[0]) if primaries else {}
        version: str | None = None
        if primaries:
            server = await self._client.info("server", target_nodes=primaries[0])
            version = _first(server).get("redis_version") if isinstance(server, dict) else None
        return {
            "redis_version": version,
            "cluster_state": info.get("cluster_state") if isinstance(info, dict) else None,
            "cluster_slots_ok": info.get("cluster_slots_ok") if isinstance(info, dict) else None,
            "primaries": [f"{n.host}:{n.port}" for n in primaries],
            "replicas": [f"{n.host}:{n.port}" for n in replicas],
        }

    async def scan_keys(self, pattern: str, count: int) -> AsyncIterator[list[str]]:  # type: ignore[override]
        seen_nodes: set[str] = set()
        for node in list(self._client.get_primaries()):
            seen_nodes.add(node.name)
            cursor = 0
            failures = 0
            while True:
                try:
                    result = await self._client.scan(cursor=cursor, match=pattern, count=count, target_nodes=node)
                except Exception:
                    failures += 1
                    if failures > _SCAN_NODE_RETRIES:
                        raise
                    logger.warning("cluster scan retry", extra={"node": node.name, "attempt": failures})
                    await asyncio.sleep(0.5 * failures)
                    continue
                failures = 0
                cursor, keys = _parse_scan(result, node.name)
                if keys:
                    yield list(keys)
                if cursor == 0:
                    break


def _parse_scan(result: Any, node_name: str) -> tuple[int, list[str]]:
    """redis-py 버전에 따라 (cursor, keys) 또는 ({node: cursor}, keys) 형태로 반환된다."""
    cursor_part, keys = result
    if isinstance(cursor_part, dict):
        cursor_part = cursor_part.get(node_name, next(iter(cursor_part.values()), 0))
    return int(cursor_part), list(keys)


def _first(value: dict[str, Any]) -> dict[str, Any]:
    # target_nodes 하나를 지정하면 보통 dict 하나지만, 노드별 dict로 오는 경우도 처리한다.
    if value and all(isinstance(v, dict) for v in value.values()):
        return next(iter(value.values()))
    return value
