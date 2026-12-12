from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from redis.asyncio import Redis

from app.models.connection import StandaloneConfig
from app.redis_clients.base import RedisTarget, common_connection_kwargs, info_summary


async def scan_single(client: Redis, pattern: str, count: int) -> AsyncIterator[list[str]]:
    cursor = 0
    while True:
        cursor, keys = await client.scan(cursor=cursor, match=pattern, count=count)
        if keys:
            yield list(keys)
        if int(cursor) == 0:
            break


class StandaloneTarget(RedisTarget):
    mode = "standalone"

    def __init__(self, cfg: StandaloneConfig) -> None:
        super().__init__()
        self._cfg = cfg
        self._client = Redis(host=cfg.host, port=cfg.port, db=cfg.db, **common_connection_kwargs(cfg))

    @property
    def client(self) -> Redis:
        return self._client

    async def connect(self) -> None:
        await self._client.ping()

    async def describe(self) -> dict[str, Any]:
        summary = await info_summary(self._client)
        if summary.get("redis_mode") == "cluster":
            summary["warning"] = "대상 Redis가 Cluster 모드입니다. Cluster 모드로 연결해야 모든 shard에 기록됩니다."
        if summary.get("role") == "slave":
            summary["warning"] = "대상 노드가 Replica입니다. 쓰기가 거부될 수 있습니다."
        return summary

    def scan_keys(self, pattern: str, count: int) -> AsyncIterator[list[str]]:
        return scan_single(self._client, pattern, count)
