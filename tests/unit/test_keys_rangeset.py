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


def test_run_id_format() -> None:
    import re

    rid = keys.new_run_id()
    assert re.fullmatch(r"\d{8}-[0-9a-f]{6}", rid)
    # 이전 형식(YYYYMMDDTHHMMSS-xxxxxx, YYYYMMDDT-xxxxxx)은 받지 않는다
    legacy = "20261212T205901-a1b2c3"
    assert not keys.key_matcher("redis-test").match(f"redis-test:{legacy}:000000000001")
    for bad in (legacy, "20261212-a1b2c", "20261212T-a1b2c3", "202612121-a1b2c3", "20261212-A1B2C3", "x*"):
        assert not keys.is_valid_run_id(bad), bad


def test_new_run_id_avoids_existing(monkeypatch: pytest.MonkeyPatch) -> None:
    values = iter(["aaaaaa", "aaaaaa", "bbbbbb"])
    monkeypatch.setattr(keys.secrets, "token_hex", lambda n: next(values))
    first = keys.new_run_id()
    assert keys.new_run_id({first}).endswith("-bbbbbb")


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


def test_clock_follows_local_timezone_and_run_id_uses_it() -> None:
    from app.core import clock

    now = clock.now()
    assert now.tzinfo is not None and now.utcoffset() is not None  # offset 포함(aware)
    assert keys.new_run_id().startswith(now.strftime("%Y%m%d"))
