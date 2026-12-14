"""Redis 접근 추상화.

서비스 계층(입력/검증/삭제)은 이 인터페이스만 사용한다. 이 애플리케이션이 실행하는
Redis 명령은 PING/INFO/SET/GET/TTL/SCAN/UNLINK(DEL)/CLUSTER INFO/DBSIZE와, 사용자가 명시적으로
확인한 경우의 FLUSHDB ASYNC로 제한되며,
사용자 입력을 명령 문자열로 조합하지 않는다(모든 인자는 개별 파라미터로 전달).
"""

from __future__ import annotations

import abc
import logging
from collections.abc import AsyncIterator, Sequence
from typing import Any

from redis import exceptions as rex
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff

from app.models.connection import _CommonOptions

logger = logging.getLogger(__name__)

# 개별 명령 결과: 성공 값 또는 예외 객체
Result = Any

# 입력 엔진은 응답을 기다리지 않고 여러 파이프라인을 동시에 보내므로 연결 풀 상한을 넉넉히 둔다
# (redis-py 기본 100). 연결은 필요할 때만 열린다.
MAX_POOL_CONNECTIONS = 25_000


def common_connection_kwargs(cfg: _CommonOptions) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "username": cfg.username,
        "password": cfg.password.get_secret_value() if cfg.password else None,
        "socket_timeout": cfg.socket_timeout,
        "socket_connect_timeout": cfg.connect_timeout,
        "decode_responses": True,
        "client_name": "redis-tester",
        # redis-py 내부 재시도(기본 10회)를 끈다: 각 명령은 한 번만 보내고 결과를 그대로 집계한다.
        # 재시도 여부는 애플리케이션 설정(max_retries)으로만 결정한다.
        "retry": Retry(NoBackoff(), 0),
        "max_connections": MAX_POOL_CONNECTIONS,
    }
    kwargs.update(tls_kwargs(cfg))
    return kwargs


def tls_kwargs(cfg: _CommonOptions) -> dict[str, Any]:
    tls = cfg.tls
    if not tls.enabled:
        return {}
    kwargs: dict[str, Any] = {
        "ssl": True,
        "ssl_cert_reqs": "required" if tls.verify_cert else "none",
        "ssl_check_hostname": tls.verify_cert and tls.check_hostname,
    }
    if tls.ca_cert_pem:
        kwargs["ssl_ca_data"] = tls.ca_cert_pem
    return kwargs


def _is_unknown_command(value: object) -> bool:
    return isinstance(value, rex.ResponseError) and "unknown command" in str(value).lower()


class RedisTarget(abc.ABC):
    """모드별 Redis 클라이언트를 감싼 공통 작업 인터페이스."""

    mode: str

    def __init__(self) -> None:
        self._use_del = False

    @property
    @abc.abstractmethod
    def client(self) -> Any: ...

    @abc.abstractmethod
    async def connect(self) -> None:
        """연결/토폴로지 초기화. 실패 시 예외를 그대로 전파한다."""

    @abc.abstractmethod
    async def describe(self) -> dict[str, Any]:
        """연결 테스트 화면에 보여줄 정보(버전, 역할, 노드 수 등)."""

    @abc.abstractmethod
    def scan_keys(self, pattern: str, count: int) -> AsyncIterator[list[str]]:
        """모든 primary를 대상으로 SCAN MATCH 결과를 batch 단위로 반환한다."""

    async def close(self) -> None:
        try:
            await self.client.aclose()
        except Exception:  # noqa: BLE001 - 종료 시 오류는 무시
            logger.debug("close failed", exc_info=True)

    async def ping(self) -> None:
        await self.client.ping()

    async def _execute(self, commands: Sequence[tuple[Any, ...]]) -> list[Result]:
        """명령 목록(각 항목은 단일 키 명령 인자 튜플)을 실행하고 명령별 결과/예외를 순서대로 반환한다."""
        return await self._pipeline(commands)

    async def _pipeline(self, commands: Sequence[tuple[Any, ...]]) -> list[Result]:
        """비트랜잭션 파이프라인 1회 실행. 파이프라인 전체가 실패하면 모든 항목에 같은 예외를 채운다."""
        size = len(commands)
        if size == 0:
            return []
        pipe = self.client.pipeline(transaction=False) if self.mode != "cluster" else self.client.pipeline()
        for args in commands:
            pipe.execute_command(*args)
        try:
            results = await pipe.execute(raise_on_error=False)
        except Exception as exc:  # noqa: BLE001 - 호출자가 항목별로 집계
            return [exc] * size
        finally:
            reset = getattr(pipe, "reset", None)
            if reset is not None:
                try:
                    res = reset()
                    if hasattr(res, "__await__"):
                        await res
                except Exception:  # noqa: BLE001
                    pass
        if len(results) != size:
            err = rex.RedisError(f"pipeline returned {len(results)} results for {size} commands")
            return [err] * size
        return list(results)

    async def set_many(self, items: Sequence[tuple[str, str]], ttl_seconds: int | None) -> list[Result]:
        """SET은 같은 key/value로 반복해도 결과가 같으므로 재시도에 대해 멱등적이다."""
        extra: tuple[Any, ...] = ("EX", ttl_seconds) if ttl_seconds else ()
        return await self._execute([("SET", key, value, *extra) for key, value in items])

    async def get_many(self, keys: Sequence[str]) -> list[Result]:
        return await self._execute([("GET", key) for key in keys])

    async def ttl_many(self, keys: Sequence[str]) -> list[Result]:
        return await self._execute([("TTL", key) for key in keys])

    def scan_node_names(self) -> list[str]:
        """페이지 단위 SCAN에서 순회할 노드 이름 목록(Standalone/Sentinel은 접속 대상 하나)."""
        return ["main"]

    async def scan_once(self, node: str, cursor: int, pattern: str, count: int) -> tuple[int, list[str]]:
        """지정 노드에 SCAN 1회를 실행해 (다음 cursor, keys)를 반환한다."""
        next_cursor, keys = await self.client.scan(cursor=cursor, match=pattern, count=count)
        return int(next_cursor), list(keys)

    async def dbsize(self, node: str) -> int:
        """지정 노드(scan_node_names의 항목)의 키 수."""
        return int(await self.client.dbsize())

    async def flushdb(self, node: str) -> None:
        """지정 노드의 현재 DB를 비운다. ASYNC라 메모리 해제는 백그라운드에서 일어나 서버를 막지 않는다."""
        await self.client.flushdb(asynchronous=True)

    async def delete_many(self, keys: Sequence[str]) -> list[Result]:
        """UNLINK 우선, 미지원(unknown command)이면 DEL로 전환한다.

        Cluster에서 여러 키 명령은 CROSSSLOT 오류가 나므로 키마다 개별 명령으로 보낸다.
        """
        if not self._use_del:
            results = await self._execute([("UNLINK", k) for k in keys])
            if not any(_is_unknown_command(r) for r in results):
                return results
            logger.info("UNLINK not supported, falling back to DEL", extra={"mode": self.mode})
            self._use_del = True
        return await self._execute([("DEL", k) for k in keys])

    @property
    def delete_command(self) -> str:
        return "DEL" if self._use_del else "UNLINK"


async def info_summary(client: Any, **kwargs: Any) -> dict[str, Any]:
    info = await client.info("server", **kwargs)
    repl = await client.info("replication", **kwargs)
    return {
        "redis_version": info.get("redis_version"),
        "redis_mode": info.get("redis_mode"),
        "role": repl.get("role"),
        "connected_slaves": repl.get("connected_slaves"),
    }
