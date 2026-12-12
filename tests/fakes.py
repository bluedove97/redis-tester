"""테스트용 인메모리 RedisTarget."""

from __future__ import annotations

import fnmatch
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

from redis import exceptions as rex

from app.redis_clients.base import RedisTarget


class FakeStore:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        # key -> 남은 실패 횟수 (set_many 시 ConnectionError 반환)
        self.fail_writes: dict[str, int] = {}
        # 쓰기는 성공 응답을 주지만 저장하지 않을 key (Failover로 인한 유실 흉내)
        self.drop_after_ack: set[str] = set()
        self.unlink_supported = True
        self.set_calls = 0
        self.connect_error: Exception | None = None


class FakeTarget(RedisTarget):
    mode = "standalone"

    def __init__(self, store: FakeStore) -> None:
        super().__init__()
        self.store = store

    @property
    def client(self) -> Any:
        return None

    async def connect(self) -> None:
        if self.store.connect_error:
            raise self.store.connect_error

    async def ping(self) -> None:
        return None

    async def describe(self) -> dict[str, Any]:
        return {"redis_version": "fake"}

    async def close(self) -> None:
        return None

    async def set_many(self, items: Sequence[tuple[str, str]], ttl_seconds: int | None) -> list[Any]:
        self.store.set_calls += 1
        out: list[Any] = []
        for key, value in items:
            remaining = self.store.fail_writes.get(key, 0)
            if remaining > 0:
                self.store.fail_writes[key] = remaining - 1
                out.append(rex.ConnectionError("fake connection lost"))
                continue
            if key not in self.store.drop_after_ack:
                self.store.data[key] = value
            out.append(True)
        return out

    async def get_many(self, keys: Sequence[str]) -> list[Any]:
        return [self.store.data.get(k) for k in keys]

    async def delete_many(self, keys: Sequence[str]) -> list[Any]:
        if not self.store.unlink_supported and not self._use_del:
            self._use_del = True
        return [1 if self.store.data.pop(k, None) is not None else 0 for k in keys]

    async def scan_keys(self, pattern: str, count: int) -> AsyncIterator[list[str]]:  # type: ignore[override]
        matched = [k for k in list(self.store.data) if fnmatch.fnmatchcase(k, pattern)]
        for i in range(0, len(matched), count):
            yield matched[i : i + count]


def factory_for(store: FakeStore) -> Callable[[Any], FakeTarget]:
    return lambda cfg: FakeTarget(store)
