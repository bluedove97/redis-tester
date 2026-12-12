"""정수 sequence 집합을 연속 구간 목록으로 압축 저장한다.

Failover 중 실패/누락 sequence는 대부분 연속 구간으로 나타나므로,
수십만 건이 누락되어도 구간 몇 개로 표현되어 메모리를 적게 쓴다.
"""

from __future__ import annotations

import bisect
from collections.abc import Iterator


class RangeSet:
    __slots__ = ("_starts", "_ends", "_count")

    def __init__(self) -> None:
        self._starts: list[int] = []
        self._ends: list[int] = []  # inclusive
        self._count = 0

    def __len__(self) -> int:
        return self._count

    def __bool__(self) -> bool:
        return self._count > 0

    def add(self, value: int) -> None:
        self.add_range(value, value)

    def add_range(self, start: int, end: int) -> None:
        if end < start:
            return
        starts, ends = self._starts, self._ends
        # 가장 흔한 경우: 마지막 구간 뒤에 이어 붙이기
        if starts and start > ends[-1]:
            if start == ends[-1] + 1:
                ends[-1] = end
            else:
                starts.append(start)
                ends.append(end)
            self._count += end - start + 1
            return
        if not starts:
            starts.append(start)
            ends.append(end)
            self._count += end - start + 1
            return
        # 일반적인 경우: 겹치거나 인접한 구간을 병합
        lo = bisect.bisect_left(ends, start - 1)
        hi = bisect.bisect_right(starts, end + 1)
        if lo < hi:
            new_start = min(start, starts[lo])
            new_end = max(end, ends[hi - 1])
            removed = sum(ends[i] - starts[i] + 1 for i in range(lo, hi))
            starts[lo:hi] = [new_start]
            ends[lo:hi] = [new_end]
            self._count += (new_end - new_start + 1) - removed
        else:
            starts.insert(lo, start)
            ends.insert(lo, end)
            self._count += end - start + 1

    def __contains__(self, value: int) -> bool:
        i = bisect.bisect_right(self._starts, value) - 1
        return i >= 0 and value <= self._ends[i]

    def ranges(self) -> list[tuple[int, int]]:
        return list(zip(self._starts, self._ends, strict=True))

    @property
    def range_count(self) -> int:
        return len(self._starts)

    def __iter__(self) -> Iterator[int]:
        for s, e in zip(self._starts, self._ends, strict=True):
            yield from range(s, e + 1)

    def slice(self, offset: int, limit: int) -> list[int]:
        """정렬된 값 중 offset번째부터 limit개를 반환한다(페이지네이션)."""
        out: list[int] = []
        skip = offset
        for s, e in zip(self._starts, self._ends, strict=True):
            size = e - s + 1
            if skip >= size:
                skip -= size
                continue
            first = s + skip
            skip = 0
            take = min(e - first + 1, limit - len(out))
            out.extend(range(first, first + take))
            if len(out) >= limit:
                break
        return out
