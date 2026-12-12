"""연결 설정 모드에 따라 RedisTarget을 생성하는 factory."""

from __future__ import annotations

from collections.abc import Callable

from app.models.connection import ClusterConfig, SentinelConfig, StandaloneConfig
from app.redis_clients.base import RedisTarget
from app.redis_clients.cluster import ClusterTarget
from app.redis_clients.sentinel import SentinelTarget
from app.redis_clients.standalone import StandaloneTarget

AnyConfig = StandaloneConfig | SentinelConfig | ClusterConfig
TargetFactory = Callable[[AnyConfig], RedisTarget]


def create_target(cfg: AnyConfig) -> RedisTarget:
    """클라이언트 객체만 만든다. 실제 연결은 ``await target.connect()``에서 수행한다."""
    match cfg:
        case StandaloneConfig():
            return StandaloneTarget(cfg)
        case SentinelConfig():
            return SentinelTarget(cfg)
        case ClusterConfig():
            return ClusterTarget(cfg)
    raise ValueError(f"unsupported connection mode: {type(cfg).__name__}")
