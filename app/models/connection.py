"""Redis 연결 설정 모델.

모드별 설정 모델을 분리하고 `mode` 필드로 구분한다(discriminated union).
`extra="forbid"`로 다른 모드의 필드(예: Cluster에 db)가 섞여 들어오면 거부한다.
"""

from __future__ import annotations

import ipaddress
import re
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator

_HOSTNAME_RE = re.compile(
    r"^(?=.{1,253}$)([A-Za-z0-9]([A-Za-z0-9\-_]{0,61}[A-Za-z0-9])?)(\.[A-Za-z0-9]([A-Za-z0-9\-_]{0,61}[A-Za-z0-9])?)*\.?$"
)


def validate_host(value: str) -> str:
    value = value.strip()
    if not value:
        raise ValueError("Host를 입력하세요.")
    try:
        ipaddress.ip_address(value.strip("[]"))
        return value.strip("[]")
    except ValueError:
        pass
    if not _HOSTNAME_RE.match(value):
        raise ValueError("올바른 Host(IP 또는 호스트명)가 아닙니다.")
    return value


def _empty_to_none(value: Any) -> Any:
    if isinstance(value, str) and value.strip() == "":
        return None
    if isinstance(value, SecretStr) and value.get_secret_value() == "":
        return None
    return value


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class NodeAddress(_Strict):
    host: str
    port: int = Field(default=6379, ge=1, le=65535)

    @field_validator("host")
    @classmethod
    def _check_host(cls, v: str) -> str:
        return validate_host(v)

    def __str__(self) -> str:
        return f"{self.host}:{self.port}"


class TLSOptions(_Strict):
    enabled: bool = False
    # 서버 인증서 검증 여부. 사내 사설 인증서 테스트용으로 끌 수 있지만 기본은 검증.
    verify_cert: bool = True
    check_hostname: bool = True
    # PEM 형식 CA 인증서 내용(선택). 서버 메모리에만 유지하며 로그에 남기지 않는다.
    ca_cert_pem: str | None = Field(default=None, max_length=65536)

    @field_validator("ca_cert_pem", mode="before")
    @classmethod
    def _empty(cls, v: Any) -> Any:
        return _empty_to_none(v)


class _CommonOptions(_Strict):
    username: str | None = Field(default=None, max_length=256)
    password: SecretStr | None = Field(default=None)
    tls: TLSOptions = Field(default_factory=TLSOptions)
    socket_timeout: float = Field(default=3.0, gt=0, le=60, description="명령 응답 timeout(초)")
    connect_timeout: float = Field(default=3.0, gt=0, le=60, description="연결 timeout(초)")

    @field_validator("username", "password", mode="before")
    @classmethod
    def _empty(cls, v: Any) -> Any:
        return _empty_to_none(v)


class StandaloneConfig(_CommonOptions):
    mode: Literal["standalone"]
    host: str
    port: int = Field(default=6379, ge=1, le=65535)
    db: int = Field(default=0, ge=0, le=1023)

    @field_validator("host")
    @classmethod
    def _check_host(cls, v: str) -> str:
        return validate_host(v)

    def summary(self) -> dict[str, Any]:
        return {"mode": self.mode, "endpoint": f"{self.host}:{self.port}", "db": self.db, **_common_summary(self)}


class SentinelConfig(_CommonOptions):
    mode: Literal["sentinel"]
    sentinels: list[NodeAddress] = Field(min_length=1, max_length=16)
    master_name: str = Field(min_length=1, max_length=256)
    db: int = Field(default=0, ge=0, le=1023)
    # Sentinel 자체 인증정보(Redis 서비스 인증정보와 다를 수 있음)
    sentinel_username: str | None = Field(default=None, max_length=256)
    sentinel_password: SecretStr | None = None

    @field_validator("sentinel_username", "sentinel_password", mode="before")
    @classmethod
    def _empty_sentinel(cls, v: Any) -> Any:
        return _empty_to_none(v)

    @field_validator("master_name")
    @classmethod
    def _master_name(cls, v: str) -> str:
        v = v.strip()
        if not re.fullmatch(r"[A-Za-z0-9_.\-]+", v):
            raise ValueError("Master name은 영문/숫자/._- 만 사용할 수 있습니다.")
        return v

    def summary(self) -> dict[str, Any]:
        return {
            "mode": self.mode,
            "sentinels": [str(n) for n in self.sentinels],
            "master_name": self.master_name,
            "db": self.db,
            "sentinel_auth": self.sentinel_password is not None,
            **_common_summary(self),
        }


class ClusterConfig(_CommonOptions):
    mode: Literal["cluster"]
    nodes: list[NodeAddress] = Field(min_length=1, max_length=64)

    def summary(self) -> dict[str, Any]:
        return {"mode": self.mode, "nodes": [str(n) for n in self.nodes], **_common_summary(self)}


def _common_summary(cfg: _CommonOptions) -> dict[str, Any]:
    """화면/로그에 노출해도 되는 정보만 담는다(비밀번호 제외)."""
    return {
        "username": cfg.username,
        "auth": cfg.password is not None,
        "tls": cfg.tls.enabled,
    }


ConnectionConfig = Annotated[StandaloneConfig | SentinelConfig | ClusterConfig, Field(discriminator="mode")]


class ConnectionTestRequest(BaseModel):
    connection: ConnectionConfig


class ConnectionTestResult(BaseModel):
    ok: bool
    mode: str
    message: str
    error_code: str | None = None
    latency_ms: float | None = None
    server_version: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)
