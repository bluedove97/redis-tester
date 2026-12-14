from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Sequence
from typing import Any

from redis.asyncio.cluster import ClusterNode, RedisCluster
from redis.cluster import PRIMARY
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from app.models.connection import ClusterConfig
from app.redis_clients.base import RedisTarget, Result, common_connection_kwargs

logger = logging.getLogger(__name__)

_SCAN_NODE_RETRIES = 3


class ClusterTarget(RedisTarget):
    """redis-py RedisCluster 기반.

    - slot 위치는 클라이언트가 자동 탐색하고 MOVED/ASK, 노드 장애 시 topology를 다시 읽는다.
    - ``require_full_coverage=False``: 한 shard가 Failover 중이어도 나머지 shard에는 계속 쓴다.
    - SCAN은 노드 단위 명령이므로 ``get_primaries()``로 모든 primary를 순회한다.
    - 내부 재시도는 1회만 허용한다. redis-py는 재시도 기회가 남아 있을 때만 topology 갱신을
      예약하므로, 0회로 두면 Failover 후에도 죽은 노드로 계속 보낸다. 이 재시도는 갱신된
      topology로 '실패한 명령만' 다시 라우팅하며, 입력 엔진의 백그라운드 task 안에서 일어나므로
      다음 sequence 전송을 막지 않는다.
    - 파이프라인을 노드별로 나눠 동시에 보낸다. 한 노드가 죽어도 다른 노드에 간 명령의
      성공/실패가 오염되지 않는다(노드를 섞은 파이프라인은 한 노드 오류로 전체가 예외가 됨).
    """

    mode = "cluster"

    def __init__(self, cfg: ClusterConfig) -> None:
        super().__init__()
        self._cfg = cfg
        kwargs = common_connection_kwargs(cfg)
        kwargs.pop("client_name", None)
        kwargs["retry"] = Retry(NoBackoff(), 1)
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

    async def _execute(self, commands: Sequence[tuple[Any, ...]]) -> list[Result]:
        groups: dict[str, list[int]] = {}
        for i, args in enumerate(commands):
            try:
                node = self._client.get_node_from_key(args[1])
                name = node.name if node is not None else "?"
            except Exception:  # noqa: BLE001 - slot 담당 노드를 모르면 별도 그룹으로 보내 redis-py가 라우팅
                name = "?"
            groups.setdefault(name, []).append(i)
        if len(groups) <= 1:
            return await self._pipeline(commands)
        names = list(groups)
        parts = await asyncio.gather(*(self._pipeline([commands[i] for i in groups[n]]) for n in names))
        out: list[Result] = [None] * len(commands)
        for name, results in zip(names, parts, strict=True):
            for i, res in zip(groups[name], results, strict=True):
                out[i] = res
        return out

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


    def scan_node_names(self) -> list[str]:
        return sorted(n.name for n in self._client.get_primaries())

    async def scan_once(self, node: str, cursor: int, pattern: str, count: int) -> tuple[int, list[str]]:
        target = self._primary(node)
        result = await self._client.scan(cursor=cursor, match=pattern, count=count, target_nodes=target)
        return _parse_scan(result, target.name)

    def _primary(self, node: str) -> Any:
        target = self._client.get_node(node_name=node)
        if target is None or target.server_type != PRIMARY:
            raise LookupError(f"primary node not found: {node}")
        return target

    async def dbsize(self, node: str) -> int:
        return int(await self._client.dbsize(target_nodes=self._primary(node)))

    async def flushdb(self, node: str) -> None:
        await self._client.flushdb(asynchronous=True, target_nodes=self._primary(node))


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
