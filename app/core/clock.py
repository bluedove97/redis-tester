"""애플리케이션 시각 기준.

모든 시각은 실행 환경(OS/컨테이너)의 time zone을 따른다. 예: 컨테이너에 ``TZ=Asia/Seoul``을 주면
run_id 날짜, value의 ``created_at``, 작업 시작/종료 시각, 로그 ``ts``가 모두 KST(+09:00)로 기록된다.
반환값은 offset이 포함된 aware datetime이므로 다른 time zone에서 읽어도 시점이 모호하지 않다.

주의: time zone은 OS의 zoneinfo(tzdata)로 해석된다. slim 계열 이미지에는 tzdata가 없어
``TZ``를 줘도 UTC로 동작할 수 있으므로 이미지에 tzdata를 설치한다.
"""

from __future__ import annotations

from datetime import datetime


def now() -> datetime:
    return datetime.now().astimezone()


def from_timestamp(ts: float) -> datetime:
    return datetime.fromtimestamp(ts).astimezone()
