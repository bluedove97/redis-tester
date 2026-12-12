"""API 흐름 테스트(인메모리 FakeTarget 사용)."""

from __future__ import annotations

import time
from collections.abc import Iterator

import pytest
from fastapi.testclient import TestClient

from app.main import create_app
from tests.fakes import FakeStore, factory_for

CONN = {"mode": "standalone", "host": "127.0.0.1", "port": 6379, "password": "pw"}


@pytest.fixture
def store() -> FakeStore:
    return FakeStore()


@pytest.fixture
def client(store: FakeStore) -> Iterator[TestClient]:
    with TestClient(create_app(factory_for(store))) as c:
        yield c


def wait_status(client: TestClient, url: str, timeout: float = 5.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = client.get(url).json()
        if data["status"] in ("completed", "stopped", "failed"):
            return data
        time.sleep(0.05)
    raise AssertionError(f"timeout waiting {url}")


def test_full_flow(client: TestClient, store: FakeStore) -> None:
    assert client.post("/api/connections/test", json={"connection": CONN}).json()["ok"] is True

    run = client.post("/api/runs", json={"connection": CONN, "settings": {"tps": 5000, "total_count": 500, "key_prefix": "api"}})
    assert run.status_code == 201
    rid = run.json()["run_id"]
    assert "pw" not in run.text
    done = wait_status(client, f"/api/runs/{rid}")
    assert done["succeeded"] == 500

    assert client.post(f"/api/runs/{rid}/verify", json={"max_keys_per_sec": 0}).status_code == 202
    v = wait_status(client, f"/api/runs/{rid}/verification")
    assert v["missing"] == 0 and v["present"] == 500

    # 확인용 run_id가 다르면 거부
    assert client.post(f"/api/runs/{rid}/delete", json={"confirm_run_id": "nope"}).status_code == 409
    d = client.post(f"/api/runs/{rid}/delete", json={"confirm_run_id": rid, "max_keys_per_sec": 0})
    assert d.status_code == 202
    d = wait_status(client, f"/api/deletions/{d.json()['job_id']}")
    assert d["deleted"] == 500 and not store.data

    client.post(f"/api/runs/{rid}/verify", json={"max_keys_per_sec": 0})
    v = wait_status(client, f"/api/runs/{rid}/verification")
    assert v["missing"] == 500 and v["loss_rate_pct"] == 100
    page = client.get(f"/api/runs/{rid}/verification/missing?offset=490&limit=50").json()
    assert page["total"] == 500 and page["sequences"] == list(range(491, 501))
    csv = client.get(f"/api/runs/{rid}/verification/missing.csv")
    assert csv.text.count("\n") == 501


def test_verify_rejected_while_running(client: TestClient) -> None:
    rid = client.post(
        "/api/runs", json={"connection": CONN, "settings": {"tps": 100, "total_count": 100000}}
    ).json()["run_id"]
    assert client.post(f"/api/runs/{rid}/verify", json={}).status_code == 409
    assert client.post(f"/api/runs/{rid}/stop").status_code == 200
    assert wait_status(client, f"/api/runs/{rid}")["status"] == "stopped"


def test_prefix_delete_requires_confirmation(client: TestClient) -> None:
    body = {"connection": CONN, "key_prefix": "redis-test", "confirm_text": "wrong"}
    assert client.post("/api/deletions/prefix", json=body).status_code == 409
    assert client.post("/api/deletions/prefix/preview", json={"key_prefix": "a*"}).status_code == 422


def test_unknown_run_404(client: TestClient) -> None:
    assert client.get("/api/runs/nope").status_code == 404
    assert client.get("/api/runs/nope/events").status_code == 404
