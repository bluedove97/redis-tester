"""속도 제어 유틸리티.

고정 sleep 대신 monotonic clock 기준 누적 목표 시각(start + count / rate)을 사용해
시간 오차가 누적되지 않게 한다.
"""

from __future__ import annotations

import asyncio
import time


async def sleep_or_stop(stop: asyncio.Event, seconds: float) -> bool:
    """seconds 동안 대기한다. 그 사이 stop이 설정되면 즉시 깨어나 True를 반환한다."""
    if stop.is_set():
        return True
    if seconds <= 0:
        await asyncio.sleep(0)
        return stop.is_set()
    try:
        await asyncio.wait_for(stop.wait(), timeout=seconds)
        return True
    except TimeoutError:
        return False


class Pacer:
    """처리량 상한(rate/s)을 지키기 위한 누적 기준 시각 기반 limiter. rate<=0이면 제한 없음."""

    def __init__(self, rate_per_sec: int) -> None:
        self.rate = rate_per_sec
        self._start: float | None = None
        self._count = 0

    async def consume(self, n: int, stop: asyncio.Event) -> None:
        if self.rate <= 0:
            await asyncio.sleep(0)
            return
        now = time.monotonic()
        if self._start is None:
            self._start = now
        self._count += n
        target = self._start + self._count / self.rate
        # 오래 멈췄다가 재개한 경우 몰아서 처리하지 않도록 기준 시각을 당긴다.
        if now - target > 1.0:
            self._start = now - self._count / self.rate
            return
        await sleep_or_stop(stop, target - now)
