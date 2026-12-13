"""테스트 데이터 키 네임스페이스.

키 형식: ``<key_prefix>:<run_id>:<zero-padded sequence>``
예: ``redis-test:20261212-a1b2c3:000000000001``

run_id 형식: ``YYYYMMDD-<6 hex>`` (실행 환경 time zone 기준 날짜 + 임의 6자리 hex).

- run_id를 키에 포함해 같은 prefix를 쓰는 다른 실행과 데이터를 구분한다.
- prefix와 run_id에는 glob 특수문자(``* ? [ ] \\``)가 들어갈 수 없으므로
  SCAN MATCH 패턴이 의도하지 않은 키로 확장되지 않는다.
- 삭제 시에는 SCAN 결과를 ``parse_key``의 엄격한 정규식으로 한 번 더 걸러
  다른 애플리케이션의 키를 지우지 않도록 한다.
"""

from __future__ import annotations

import re
import secrets
from collections.abc import Container

from app.core import clock

PREFIX_PATTERN = r"[A-Za-z0-9][A-Za-z0-9_.\-]{0,63}"
RUN_ID_PATTERN = r"\d{8}-[0-9a-f]{6}"

_PREFIX_RE = re.compile(rf"^{PREFIX_PATTERN}$")
_RUN_ID_RE = re.compile(rf"^{RUN_ID_PATTERN}$")

MIN_WIDTH = 6
MAX_WIDTH = 20


def is_valid_prefix(prefix: str) -> bool:
    return bool(_PREFIX_RE.match(prefix))


def is_valid_run_id(run_id: str) -> bool:
    return bool(_RUN_ID_RE.match(run_id))


def new_run_id(existing: Container[str] = ()) -> str:
    """``YYYYMMDD-<6 hex>``. 같은 날짜에는 hex로만 구분되므로 ``existing``과 겹치면 다시 만든다."""
    day = clock.now().strftime("%Y%m%d")
    for _ in range(100):
        run_id = f"{day}-{secrets.token_hex(3)}"
        if run_id not in existing:
            return run_id
    raise RuntimeError("could not generate a unique run_id")


def make_key(prefix: str, run_id: str, seq: int, width: int) -> str:
    return f"{prefix}:{run_id}:{seq:0{width}d}"


def run_scan_pattern(prefix: str, run_id: str) -> str:
    _require(prefix, run_id)
    return f"{prefix}:{run_id}:*"


def prefix_scan_pattern(prefix: str) -> str:
    _require(prefix, None)
    return f"{prefix}:*:*"


def key_matcher(prefix: str, run_id: str | None = None) -> re.Pattern[str]:
    """이 애플리케이션이 만든 키만 일치하는 정규식."""
    _require(prefix, run_id)
    rid = re.escape(run_id) if run_id else RUN_ID_PATTERN
    return re.compile(rf"^{re.escape(prefix)}:{rid}:\d{{{MIN_WIDTH},{MAX_WIDTH}}}$")


def _require(prefix: str, run_id: str | None) -> None:
    if not is_valid_prefix(prefix):
        raise ValueError(f"invalid key prefix: {prefix!r}")
    if run_id is not None and not is_valid_run_id(run_id):
        raise ValueError(f"invalid run_id: {run_id!r}")
