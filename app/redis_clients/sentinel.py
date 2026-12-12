from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

from redis.asyncio import Redis
from redis.asyncio.sentinel import Sentinel

from app.models.connection import SentinelConfig
from app.redis_clients.base import RedisTarget, common_connection_kwargs, info_summary, tls_kwargs
from app.redis_clients.standalone import scan_single


class SentinelTarget(RedisTarget):
    """Sentinel이 알려주는 현재 Master에 연결한다.

    redis-py의 SentinelConnectionPool은 새 연결을 맺을 때마다 Master 주소를 다시 조회하고,
    Failover로 이전 Master가 READONLY를 반환하면 연결을 끊어 새 Master로 재연결한다.
    """

    mode = "sentinel"

    def __init__(self, cfg: SentinelConfig) -> None:
        super().__init__()
        self._cfg = cfg
        sentinel_kwargs: dict[str, Any] = {
            "socket_timeout": cfg.socket_timeout,
            "socket_connect_timeout": cfg.connect_timeout,
            "decode_responses": True,
            **tls_kwargs(cfg),
        }
        if cfg.sentinel_username:
            sentinel_kwargs["username"] = cfg.sentinel_username
        if cfg.sentinel_password:
            sentinel_kwargs["password"] = cfg.sentinel_password.get_secret_value()
        self._sentinel = Sentinel(
            [(n.host, n.port) for n in cfg.sentinels],
            sentinel_kwargs=sentinel_kwargs,
            **common_connection_kwargs(cfg),
        )
        self._client: Redis = self._sentinel.master_for(cfg.master_name, db=cfg.db)

    @property
    def client(self) -> Redis:
        return self._client

    async def connect(self) -> None:
        await self._sentinel.discover_master(self._cfg.master_name)
        await self._client.ping()

    async def describe(self) -> dict[str, Any]:
        host, port = await self._sentinel.discover_master(self._cfg.master_name)
        summary = await info_summary(self._client)
        summary["master_address"] = f"{host}:{port}"
        try:
            replicas = await self._sentinel.discover_slaves(self._cfg.master_name)
            summary["replicas"] = [f"{h}:{p}" for h, p in replicas]
        except Exception:  # noqa: BLE001 - 부가 정보
            pass
        return summary

    def scan_keys(self, pattern: str, count: int) -> AsyncIterator[list[str]]:
        return scan_single(self._client, pattern, count)

    async def close(self) -> None:
        await super().close()
        for s in self._sentinel.sentinels:
            try:
                await s.aclose()
            except Exception:  # noqa: BLE001
                pass
