"""Redis 예외를 사용자에게 이해 가능한 오류 코드/메시지로 분류한다.

예외 메시지에 비밀번호가 포함되지는 않지만, 길이를 제한하고 원문은 그대로 덧붙여
원인 파악을 돕는다.
"""

from __future__ import annotations

import asyncio
import ssl
from dataclasses import dataclass

from redis import exceptions as rex
from redis import sentinel as _sync_sentinel
from redis.asyncio import sentinel as _async_sentinel

# 동기/비동기 Sentinel 모듈이 서로 다른 예외 클래스를 정의하므로 둘 다 잡는다.
_MASTER_NOT_FOUND = (_sync_sentinel.MasterNotFoundError, _async_sentinel.MasterNotFoundError)
_REPLICA_NOT_FOUND = (_sync_sentinel.SlaveNotFoundError, _async_sentinel.SlaveNotFoundError)

_MAX_DETAIL = 300


@dataclass(frozen=True, slots=True)
class ClassifiedError:
    code: str
    message: str
    detail: str

    def text(self) -> str:
        return f"{self.message} ({self.detail})" if self.detail else self.message


def _chain(exc: BaseException) -> list[BaseException]:
    seen: list[BaseException] = []
    cur: BaseException | None = exc
    while cur is not None and cur not in seen and len(seen) < 8:
        seen.append(cur)
        cur = cur.__cause__ or cur.__context__
    return seen


def classify(exc: BaseException) -> ClassifiedError:
    detail = f"{type(exc).__name__}: {exc}"[:_MAX_DETAIL]
    chain = _chain(exc)
    texts = " | ".join(str(e) for e in chain).lower()

    def make(code: str, message: str) -> ClassifiedError:
        return ClassifiedError(code, message, detail)

    if any(isinstance(e, rex.AuthenticationError) for e in chain) or any(
        token in texts for token in ("wrongpass", "noauth", "invalid username-password", "invalid password", "auth <password> called without any password")
    ):
        return make("auth_failed", "인증에 실패했습니다. Username/Password를 확인하세요.")
    if any(isinstance(e, _MASTER_NOT_FOUND) for e in chain) or "no master found" in texts:
        return make("sentinel_master_not_found", "Sentinel에서 Master를 찾지 못했습니다. Failover 진행 중이거나, Master name/Sentinel 노드/인증정보가 잘못되었을 수 있습니다.")
    if any(isinstance(e, _REPLICA_NOT_FOUND) for e in chain):
        return make("sentinel_replica_not_found", "Sentinel에서 Replica를 찾지 못했습니다.")
    if any(isinstance(e, ssl.SSLError) for e in chain) or ("ssl" in texts and "certificate" in texts):
        return make("tls_error", "TLS 연결 오류입니다. TLS 사용 여부, CA 인증서, 호스트명 검증 설정을 확인하세요.")
    if any(isinstance(e, rex.ClusterDownError) for e in chain) or "clusterdown" in texts:
        return make("cluster_down", "Cluster가 정상 상태가 아닙니다(CLUSTERDOWN). Failover 진행 중일 수 있습니다.")
    if "cluster mode is not enabled" in texts or "cluster support disabled" in texts:
        return make("not_cluster", "대상 Redis가 Cluster 모드가 아닙니다. 연결 모드를 확인하세요.")
    if any(isinstance(e, rex.ReadOnlyError) for e in chain) or "readonly" in texts:
        return make("readonly", "Replica(읽기 전용) 노드에 쓰기를 시도했습니다. Failover 직후 일시적일 수 있습니다.")
    if "oom command not allowed" in texts:
        return make("oom", "Redis 메모리가 부족해 쓰기가 거부되었습니다(maxmemory).")
    if any(isinstance(e, (rex.TimeoutError, asyncio.TimeoutError, TimeoutError)) for e in chain) or "timeout" in texts or "timed out" in texts:
        return make("timeout", "응답 시간이 초과되었습니다. 네트워크 상태 또는 timeout 설정을 확인하세요.")
    if any(token in texts for token in ("nodename nor servname", "name or service not known", "temporary failure in name resolution", "getaddrinfo")):
        return make("dns_error", "Host 이름을 해석할 수 없습니다. Host 값을 확인하세요.")
    if "refused" in texts:
        return make("connection_refused", "연결이 거부되었습니다. Host/Port와 Redis 기동 여부를 확인하세요.")
    if isinstance(exc, rex.RedisClusterException) or any(isinstance(e, rex.RedisClusterException) for e in chain):
        return make("cluster_topology", "Cluster topology 탐색에 실패했습니다. 시작 노드 주소와 Cluster 상태를 확인하세요.")
    if any(isinstance(e, (rex.ConnectionError, ConnectionError, OSError)) for e in chain):
        return make("connection_lost", "Redis 연결이 끊겼거나 연결할 수 없습니다.")
    if "noperm" in texts or "no permissions" in texts:
        return make("permission_denied", "이 계정에 해당 명령을 실행할 권한이 없습니다(ACL). Redis 관리자에게 확인하세요.")
    if "unknown command" in texts:
        return make("command_disabled", "서버에서 이 명령을 지원하지 않거나 비활성화/이름 변경(rename-command)되어 있습니다.")
    if any(isinstance(e, rex.ResponseError) for e in chain):
        return make("response_error", "Redis가 오류 응답을 반환했습니다.")
    return make("unknown", "알 수 없는 오류가 발생했습니다.")
