from __future__ import annotations

import fnmatch

import pytest

from app.services import keys
from app.services.rangeset import RangeSet


def test_key_format_and_patterns() -> None:
    rid = keys.new_run_id()
    assert keys.is_valid_run_id(rid)
    key = keys.make_key("redis-test", rid, 1, 12)
    assert key == f"redis-test:{rid}:000000000001"
    assert fnmatch.fnmatchcase(key, keys.run_scan_pattern("redis-test", rid))
    assert keys.key_matcher("redis-test", rid).match(key)
    assert keys.key_matcher("redis-test").match(key)


def test_matcher_rejects_foreign_keys() -> None:
    rid = keys.new_run_id()
    m = keys.key_matcher("redis-test")
    for foreign in (
        "redis-test:session:abc",
        "redis-test:user:1234567",
        f"redis-test:{rid}:12ab",
        f"redis-test-x:{rid}:000001",
        f"redis-test:{rid}:000001:extra",
    ):
        assert not m.match(foreign), foreign


@pytest.mark.parametrize("bad", ["", "a*b", "a?b", "a[b]", "a:b", "-abc", "a b", "x" * 65])
def test_invalid_prefix(bad: str) -> None:
    assert not keys.is_valid_prefix(bad)
    with pytest.raises(ValueError):
        keys.prefix_scan_pattern(bad)


def test_rangeset_merge_and_slice() -> None:
    rs = RangeSet()
    for v in [1, 2, 3, 7, 8, 10]:
        rs.add(v)
    assert rs.ranges() == [(1, 3), (7, 8), (10, 10)]
    rs.add(9)  # 7-8과 10을 이어줌
    assert rs.ranges() == [(1, 3), (7, 10)]
    rs.add(5)  # 중간 삽입
    assert rs.ranges() == [(1, 3), (5, 5), (7, 10)]
    rs.add_range(2, 6)
    assert rs.ranges() == [(1, 10)]
    assert len(rs) == 10
    assert 10 in rs and 11 not in rs
    assert rs.slice(3, 4) == [4, 5, 6, 7]
    assert rs.slice(8, 100) == [9, 10]
    assert list(rs) == list(range(1, 11))
