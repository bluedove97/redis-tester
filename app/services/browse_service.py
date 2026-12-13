"""Redis에 들어 있는 테스트 데이터 조회(읽기 전용).

- SCAN 조회는 페이지마다 SCAN 호출 수와 소요 시간에 상한을 두어 Redis 부하를 제한한다.
  ``KEYS``는 사용하지 않는다. Cluster는 모든 primary를 노드 이름 순서로 차례대로 순회한다.
- 다음 페이지 위치는 (노드, SCAN cursor, 해당 batch에서 건너뛸 개수)를 담은 불투명 토큰으로
  돌려준다. 페이지 크기를 정확히 지키기 위해 batch 중간에서 끊으면 다음 요청에서 같은
  cursor로 SCAN을 다시 실행하고 앞부분을 건너뛴다(SCAN 특성상 리해시 중에는 중복/누락이
  있을 수 있다).
- SCAN 결과는 이 앱의 키 형식 정규식으로 다시 걸러 다른 애플리케이션의 키는 보여주지 않는다.
- 실행하는 명령은 SCAN/GET/TTL 뿐이다.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import time
from collections.abc import Sequence
from typing import Any

from app.models.browse import BrowseItem, BrowsePage, BrowseRequest
from app.redis_clients.base import RedisTarget
from app.redis_clients.errors import classify
from app.redis_clients.factory import TargetFactory
from app.services import keys
from app.services.connection_service import overall_timeout

logger = logging.getLogger(__name__)

MAX_VALUE_CHARS = 4096
MAX_SCAN_CALLS_PER_PAGE = 200
SCAN_TIME_BUDGET_S = 8.0
MIN_SCAN_COUNT = 100
SPARSE_SCAN_COUNT = 1000


class BrowseError(Exception):
    """사용자에게 그대로 보여줄 조회 오류."""


async def browse(req: BrowseRequest, factory: TargetFactory) -> BrowsePage:
    started = time.perf_counter()
    target = factory(req.connection)
    timeout = overall_timeout(req.connection)
    try:
        await asyncio.wait_for(target.connect(), timeout=timeout)
        if req.mode == "sequence":
            page = await asyncio.wait_for(_by_sequence(target, req), timeout=timeout + 10)
        else:
            page = await asyncio.wait_for(_by_scan(target, req), timeout=timeout + SCAN_TIME_BUDGET_S + 10)
    except BrowseError:
        raise
    except Exception as exc:  # noqa: BLE001 - 사용자 메시지로 변환
        err = classify(exc)
        logger.warning("browse failed", extra={"connection": req.connection.summary(), "error_code": err.code, "detail": err.detail})
        raise BrowseError(f"[{err.code}] {err.text()}") from exc
    finally:
        await target.close()
    page.elapsed_ms = round((time.perf_counter() - started) * 1000, 1)
    logger.info(
        "browse",
        extra={"mode": req.mode, "key_prefix": req.key_prefix, "run_id": req.run_id, "items": len(page.items), "elapsed_ms": page.elapsed_ms},
    )
    return page


# ------------------------------------------------------------------ sequence 범위 조회
async def _by_sequence(target: RedisTarget, req: BrowseRequest) -> BrowsePage:
    assert req.run_id is not None
    last = min(req.seq_from + req.page_size - 1, 10**req.sequence_width - 1)
    seqs = list(range(req.seq_from, last + 1))
    key_list = [keys.make_key(req.key_prefix, req.run_id, s, req.sequence_width) for s in seqs]
    items = await _fetch(target, key_list, [(req.run_id, s) for s in seqs], req.include_ttl)
    present = sum(1 for it in items if it.exists)
    return BrowsePage(
        mode="sequence",
        key_prefix=req.key_prefix,
        run_id=req.run_id,
        items=items,
        has_more=last < 10**req.sequence_width - 1,
        seq_from=req.seq_from,
        seq_to=last,
        present=present,
        missing=len(items) - present,
        elapsed_ms=0,
    )


# ------------------------------------------------------------------ SCAN 조회
def scan_pattern(prefix: str, run_id: str | None, sequence: int | None) -> str:
    """prefix/run_id는 검증된 값(glob 특수문자 없음), sequence는 정수만 들어간다."""
    head = keys.run_scan_pattern(prefix, run_id)[:-1] if run_id else keys.prefix_scan_pattern(prefix)[:-1]
    return f"{head}*{sequence}" if sequence is not None else f"{head}*"


def _encode_cursor(pattern: str, node: str, cursor: int, skip: int) -> str:
    raw = json.dumps({"p": pattern, "n": node, "c": cursor, "s": skip}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(token: str, pattern: str) -> tuple[str, int, int]:
    try:
        raw = base64.urlsafe_b64decode(token + "=" * (-len(token) % 4))
        data = json.loads(raw)
        node, cursor, skip = data["n"], data["c"], data["s"]
        if not (isinstance(node, str) and isinstance(cursor, int) and isinstance(skip, int)) or cursor < 0 or skip < 0:
            raise ValueError
    except (ValueError, KeyError, TypeError, binascii.Error) as exc:
        raise BrowseError("페이지 위치 정보가 올바르지 않습니다. 처음부터 다시 조회하세요.") from exc
    if data.get("p") != pattern:
        raise BrowseError("검색 조건이 바뀌었습니다. 처음부터 다시 조회하세요.")
    return node, cursor, skip


async def _exact_lookup(target: RedisTarget, req: BrowseRequest) -> BrowsePage:
    """run_id와 sequence가 모두 주어지면 SCAN 없이 가능한 자릿수의 키를 직접 GET한다."""
    assert req.run_id is not None and req.sequence is not None
    widths = [w for w in range(keys.MIN_WIDTH, keys.MAX_WIDTH + 1) if req.sequence < 10**w]
    candidates = [keys.make_key(req.key_prefix, req.run_id, req.sequence, w) for w in widths]
    candidates = list(dict.fromkeys(candidates))
    values = await target.get_many(candidates)
    found = [k for k, v in zip(candidates, values, strict=True) if v is not None and not isinstance(v, BaseException)]
    items = await _fetch(target, found, [(req.run_id, req.sequence)] * len(found), req.include_ttl)
    return BrowsePage(
        mode="scan",
        key_prefix=req.key_prefix,
        run_id=req.run_id,
        pattern=f"(직접 조회) {keys.make_key(req.key_prefix, req.run_id, req.sequence, keys.MIN_WIDTH)}",
        items=items,
        has_more=False,
        present=len(items),
        missing=0,
        elapsed_ms=0,
    )


async def _by_scan(target: RedisTarget, req: BrowseRequest) -> BrowsePage:
    if req.run_id is not None and req.sequence is not None and not req.cursor:
        return await _exact_lookup(target, req)
    pattern = scan_pattern(req.key_prefix, req.run_id, req.sequence)
    matcher = keys.key_matcher(req.key_prefix, req.run_id)
    nodes = target.scan_node_names()
    if not nodes:
        raise BrowseError("SCAN할 primary 노드를 찾지 못했습니다.")
    if req.cursor:
        node, cursor, skip = _decode_cursor(req.cursor, pattern)
        if node not in nodes:
            raise BrowseError("Cluster 구성이 바뀌어 이어서 조회할 수 없습니다. 처음부터 다시 조회하세요.")
        node_idx = nodes.index(node)
    else:
        node_idx, cursor, skip = 0, 0, 0

    # 특정 sequence 검색은 일치 키가 드물어 한 번에 더 많이 훑는다(COUNT는 Redis 작업량 힌트).
    count = SPARSE_SCAN_COUNT if req.sequence is not None else max(MIN_SCAN_COUNT, req.page_size * 2)
    deadline = time.monotonic() + SCAN_TIME_BUDGET_S
    collected: list[str] = []
    calls = scanned = foreign = 0
    next_token: str | None = None

    while True:
        if len(collected) >= req.page_size or calls >= MAX_SCAN_CALLS_PER_PAGE or time.monotonic() > deadline:
            next_token = _encode_cursor(pattern, nodes[node_idx], cursor, skip)
            break
        next_cursor, batch = await target.scan_once(nodes[node_idx], cursor, pattern, count)
        calls += 1
        stop_at: int | None = None
        for i in range(skip, len(batch)):
            if len(collected) >= req.page_size:
                stop_at = i
                break
            key = batch[i]
            scanned += 1
            if not matcher.match(key):
                foreign += 1
                continue
            if req.sequence is not None and int(key.rsplit(":", 1)[1]) != req.sequence:
                continue
            collected.append(key)
        if stop_at is not None:
            # 같은 cursor를 다시 SCAN하고 stop_at개를 건너뛰어 이어간다.
            next_token = _encode_cursor(pattern, nodes[node_idx], cursor, stop_at)
            break
        skip = 0
        if next_cursor == 0:
            node_idx += 1
            if node_idx >= len(nodes):
                break
            cursor = 0
        else:
            cursor = next_cursor

    collected.sort()
    parsed = [_split_key(k) for k in collected]
    items = await _fetch(target, collected, parsed, req.include_ttl)
    present = sum(1 for it in items if it.exists)
    return BrowsePage(
        mode="scan",
        key_prefix=req.key_prefix,
        run_id=req.run_id,
        pattern=pattern,
        items=items,
        next_cursor=next_token,
        has_more=next_token is not None,
        scan_calls=calls,
        scanned_keys=scanned,
        skipped_foreign=foreign,
        present=present,
        missing=len(items) - present,
        elapsed_ms=0,
    )


def _split_key(key: str) -> tuple[str, int]:
    _, run_id, seq = key.rsplit(":", 2)
    return run_id, int(seq)


# ------------------------------------------------------------------ 값 조회/확인
async def _fetch(
    target: RedisTarget, key_list: Sequence[str], parsed: Sequence[tuple[str, int]], include_ttl: bool
) -> list[BrowseItem]:
    if not key_list:
        return []
    if include_ttl:
        values, ttls = await asyncio.gather(target.get_many(key_list), target.ttl_many(key_list))
    else:
        values, ttls = await target.get_many(key_list), [None] * len(key_list)
    return [
        _item(key, run_id, seq, value, ttl)
        for key, (run_id, seq), value, ttl in zip(key_list, parsed, values, ttls, strict=True)
    ]


def _item(key: str, run_id: str, seq: int, value: Any, ttl: Any) -> BrowseItem:
    ttl_val = ttl if isinstance(ttl, int) and ttl >= -1 else None
    if isinstance(value, BaseException):
        return BrowseItem(key=key, run_id=run_id, sequence=seq, exists=False, check="error", check_detail=classify(value).text())
    if value is None:
        # SCAN 직후 만료/삭제됐거나(scan 모드), 아직/전혀 기록되지 않은 sequence(sequence 모드)
        return BrowseItem(key=key, run_id=run_id, sequence=seq, exists=False, check="missing")
    text = value if isinstance(value, str) else str(value)
    check, detail, created_at = _check_value(text, run_id, seq)
    return BrowseItem(
        key=key,
        run_id=run_id,
        sequence=seq,
        exists=True,
        value=text[:MAX_VALUE_CHARS],
        value_truncated=len(text) > MAX_VALUE_CHARS,
        value_bytes=len(text.encode()),
        ttl=ttl_val,
        created_at=created_at,
        check=check,
        check_detail=detail,
    )


def _check_value(text: str, run_id: str, seq: int) -> tuple[Any, str | None, str | None]:
    try:
        data = json.loads(text)
    except ValueError:
        return "invalid", "JSON이 아닙니다.", None
    if not isinstance(data, dict):
        return "invalid", "JSON 객체가 아닙니다.", None
    created_at = data.get("created_at") if isinstance(data.get("created_at"), str) else None
    problems = []
    if data.get("sequence") != seq:
        problems.append(f"sequence {data.get('sequence')!r} ≠ {seq}")
    if data.get("run_id") != run_id:
        problems.append(f"run_id {data.get('run_id')!r} ≠ {run_id}")
    if problems:
        return "mismatch", ", ".join(problems), created_at
    return "ok", None, created_at
