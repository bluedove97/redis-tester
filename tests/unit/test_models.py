from __future__ import annotations

import pytest
from pydantic import TypeAdapter, ValidationError

from app.models.connection import ClusterConfig, ConnectionConfig, SentinelConfig, StandaloneConfig
from app.models.run import RunSettings

ta = TypeAdapter(ConnectionConfig)


def test_discriminated_modes() -> None:
    assert isinstance(ta.validate_python({"mode": "standalone", "host": "127.0.0.1"}), StandaloneConfig)
    s = ta.validate_python(
        {"mode": "sentinel", "sentinels": [{"host": "s1", "port": 26379}], "master_name": "mymaster", "sentinel_password": ""}
    )
    assert isinstance(s, SentinelConfig) and s.sentinel_password is None
    assert isinstance(ta.validate_python({"mode": "cluster", "nodes": [{"host": "n1", "port": 7000}]}), ClusterConfig)


def test_cluster_rejects_db_and_other_mode_fields() -> None:
    with pytest.raises(ValidationError):
        ta.validate_python({"mode": "cluster", "nodes": [{"host": "n1"}], "db": 1})
    with pytest.raises(ValidationError):
        ta.validate_python({"mode": "standalone", "host": "h", "master_name": "x"})


def test_sentinel_requires_node() -> None:
    with pytest.raises(ValidationError):
        ta.validate_python({"mode": "sentinel", "sentinels": [], "master_name": "m"})


@pytest.mark.parametrize("host", ["", "a b", "evil;rm", "x" * 300, "http://h"])
def test_host_validation(host: str) -> None:
    with pytest.raises(ValidationError):
        ta.validate_python({"mode": "standalone", "host": host})


@pytest.mark.parametrize("port", [0, 70000, -1])
def test_port_validation(port: int) -> None:
    with pytest.raises(ValidationError):
        ta.validate_python({"mode": "standalone", "host": "h", "port": port})


def test_password_hidden_in_summary_and_repr() -> None:
    cfg = ta.validate_python({"mode": "standalone", "host": "h", "password": "s3cret!"})
    assert "s3cret" not in repr(cfg)
    assert "s3cret" not in str(cfg.summary())
    assert cfg.summary()["auth"] is True


def test_run_settings_validation() -> None:
    RunSettings(tps=100, total_count=1000)
    with pytest.raises(ValidationError):
        RunSettings(tps=100, total_count=1000, key_prefix="bad*prefix")
    with pytest.raises(ValidationError):
        RunSettings(tps=100, total_count=10_000_000, sequence_width=6)  # 8자리 > 6
    with pytest.raises(ValidationError):
        RunSettings(tps=0, total_count=10)
