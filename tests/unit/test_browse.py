"""데이터 조회(browse) 서비스/API 테스트."""

from __future__ import annotations

import json
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from app.main import create_app
from app.models.browse import BrowseRequest
from app.services.browse_service import BrowseError, browse, scan_pattern
from app.services.keys import make_key
from tests.fakes import FakeStore, factory_for

CONN = {"mode": "standalone", "host": "127.0.0.1", "port": 6379, "password": "pw"}
RUN_A = "20261212-aaaaaa"
RUN_B = "20261212-bbbbbb"


def _fill(store: FakeStore, run_id: str, n: int, prefix: str = "redis-test", width: int = 12) -> None:
    for s in range(1, n + 1):
        store.data[make_key(prefix, run_id, s, width)] = json.dumps({"sequence": s, "run_id": run_id, "created_at": "t"})


@pytest.fixture
def store() -> FakeStore:
    s = FakeStore()
    _fill(s, RUN_A, 120)
    _fill(s, RUN_B, 30)
    s.data["redis-test:not-ours"] = "x"  # 패턴(prefix:*:*)에는 안 걸리는 다른 키
    s.data["redis-test:foo:bar"] = "x"  # 패턴에는 걸리지만 키 형식이 아닌 다른 앱의 키
    s.data["other:" + RUN_A + ":000000000001"] = "x"
    return s


def req(**kw: object) -> BrowseRequest:
    return BrowseRequest.model_validate({"connection": CONN, "key_prefix": "redis-test", **kw})


async def _all_pages(store: FakeStore, **kw: object) -> list[str]:
    seen: list[str] = []
    cursor = None
    for _ in range(100):
        page = await browse(req(cursor=cursor, **kw), factory_for(store))
        assert len(page.items) <= int(kw.get("page_size", 50))  # type: ignore[arg-type]
        seen += [it.key for it in page.items]
        if not page.has_more:
            return seen
        cursor = page.next_cursor
    raise AssertionError("too many pages")


async def test_scan_pages_cover_all_keys_exactly_once(store: FakeStore) -> None:
    keys = await _all_pages(store, page_size=7)
    assert len(keys) == len(set(keys)) == 150
    assert all(k.startswith("redis-test:2026") for k in keys)


async def test_scan_filters_by_run_and_sequence(store: FakeStore) -> None:
    keys = await _all_pages(store, run_id=RUN_B, page_size=50)
    assert len(keys) == 30 and all(RUN_B in k for k in keys)
    # 패턴 *11 은 111 등도 걸리지만 정확히 sequence 11만 남긴다(두 run 모두)
    keys = await _all_pages(store, sequence=11)
    assert sorted(keys) == [make_key("redis-test", RUN_A, 11, 12), make_key("redis-test", RUN_B, 11, 12)]


async def test_run_and_sequence_uses_direct_lookup(store: FakeStore) -> None:
    store.scan_calls = 0
    page = await browse(req(run_id=RUN_A, sequence=42), factory_for(store))
    assert [it.key for it in page.items] == [make_key("redis-test", RUN_A, 42, 12)]
    assert store.scan_calls == 0 and not page.has_more
    page = await browse(req(run_id=RUN_A, sequence=999), factory_for(store))
    assert page.items == []


async def test_scan_skips_foreign_keys_and_checks_values(store: FakeStore) -> None:
    store.data[make_key("redis-test", RUN_A, 5, 12)] = json.dumps({"sequence": 6, "run_id": RUN_A})
    store.ttl[make_key("redis-test", RUN_A, 1, 12)] = 99
    page = await browse(req(run_id=RUN_A, page_size=500), factory_for(store))
    by_seq = {it.sequence: it for it in page.items}
    assert by_seq[1].ttl == 99 and by_seq[1].check == "ok" and by_seq[1].created_at == "t"
    assert by_seq[2].ttl == -1
    assert by_seq[5].check == "mismatch"
    page = await browse(req(page_size=500), factory_for(store))
    assert page.skipped_foreign == 1
    assert "redis-test:foo:bar" not in {it.key for it in page.items}


async def test_sequence_mode_shows_missing(store: FakeStore) -> None:
    del store.data[make_key("redis-test", RUN_A, 3, 12)]
    page = await browse(req(mode="sequence", run_id=RUN_A, seq_from=1, page_size=5), factory_for(store))
    assert [it.sequence for it in page.items] == [1, 2, 3, 4, 5]
    assert [it.exists for it in page.items] == [True, True, False, True, True]
    assert page.items[2].check == "missing" and (page.present, page.missing) == (4, 1)
    page = await browse(req(mode="sequence", run_id=RUN_A, seq_from=118, page_size=5), factory_for(store))
    assert page.missing == 2 and page.seq_to == 122


async def test_cursor_tampering_rejected(store: FakeStore) -> None:
    page = await browse(req(page_size=10), factory_for(store))
    assert page.next_cursor
    with pytest.raises(BrowseError):
        await browse(req(page_size=10, run_id=RUN_A, cursor=page.next_cursor), factory_for(store))
    with pytest.raises(BrowseError):
        await browse(req(cursor="!!notbase64"), factory_for(store))


def test_request_validation() -> None:
    with pytest.raises(ValidationError):
        req(key_prefix="bad*prefix")
    with pytest.raises(ValidationError):
        req(run_id="x*")
    with pytest.raises(ValidationError):
        req(mode="sequence")  # run_id 필요
    with pytest.raises(ValidationError):
        req(page_size=501)
    assert scan_pattern("p", None, None) == "p:*:*"
    assert scan_pattern("p", RUN_A, 7) == f"p:{RUN_A}:*7"


@pytest.fixture
def client(store: FakeStore) -> Iterator[TestClient]:
    with TestClient(create_app(factory_for(store))) as c:
        yield c


def test_browse_api(client: TestClient, store: FakeStore) -> None:
    r = client.post("/api/browse", json={"connection": CONN, "key_prefix": "redis-test", "run_id": RUN_B, "page_size": 10})
    assert r.status_code == 200
    body = r.json()
    assert len(body["items"]) == 10 and body["has_more"]
    store.connect_error = ConnectionRefusedError("refused")
    r = client.post("/api/browse", json={"connection": CONN, "key_prefix": "redis-test"})
    assert r.status_code == 502 and "pw" not in r.text
