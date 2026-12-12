# Redis Failover 데이터 무결성 테스터

Redis **Standalone / Sentinel / Cluster**에 지정한 TPS로 순차 sequence 데이터를 기록하고,
Failover 후 누락 sequence와 유실률을 검증하는 웹 애플리케이션입니다.

## 실행

```bash
uv sync
uv run uvicorn app.main:app --host 127.0.0.1 --port 8000
# 브라우저: http://127.0.0.1:8000  /  API 문서: http://127.0.0.1:8000/docs
```

> 작업 상태가 프로세스 메모리에 있으므로 **worker는 1개**로 실행해야 합니다(`--workers` 지정 금지).

환경변수(선택): `LOG_LEVEL`(INFO), `PROGRESS_INTERVAL_MS`(300, 200~500), `MAX_RUNS_KEPT`(50),
`MAX_TPS`(100000), `MAX_TOTAL_COUNT`(100000000), `MAX_MISMATCH_SAMPLES`(10000).

## 테스트

```bash
uv run pytest            # 단위 테스트 + 통합 테스트
```

통합 테스트는 프로젝트 루트 `.env`(또는 환경변수)의 `TEST_REDIS_IP`, `TEST_REDIS_PORT`,
`TEST_REDIS_PASSWORD`로 Standalone Redis에 접속하며, 접속할 수 없으면 건너뜁니다.
`KEY: value`와 `KEY=value` 형식을 모두 읽습니다. 테스트 데이터는 테스트가 끝나면 삭제됩니다.

## 사용 흐름

1. **연결**: 모드 선택 → 연결 정보 입력 → *연결 테스트*. 성공해야 입력 설정이 활성화되며,
   연결 설정을 바꾸면 다시 테스트해야 합니다.
2. **입력 설정**: 목표 TPS, 총 건수, Key prefix 등 → *데이터 입력 시작*.
3. **실행 현황**: SSE로 실시간 표시(진행률, 성공/실패, 실제 TPS, 경과/예상 잔여 시간,
   마지막 시도/성공 sequence, 최근 오류). *입력 중단* 가능. 브라우저를 닫아도 서버 작업은
   계속되며, 다시 열면 실행 목록에서 선택해 이어서 볼 수 있습니다.
4. **검증**: 입력이 끝난 실행에 대해 실행. 대기 시간, 범위, batch, 초당 키 수 상한을 지정.
5. **삭제**: 선택한 실행 데이터 삭제(run_id 재입력 확인) 또는 Prefix 전체 삭제(prefix 재입력 확인).

## 데이터 형식

| 항목 | 내용 |
| --- | --- |
| Key | `<prefix>:<run_id>:<sequence>` 예: `redis-test:20261212T205901-a1b2c3:000000000001` |
| Value | `{"sequence":1,"run_id":"…","created_at":"…"}` (+ 선택 시 `payload` 더미 데이터) |
| run_id | `YYYYMMDDTHHMMSS-<6 hex>` (UTC) |

run_id를 키에 넣어 같은 prefix를 쓰는 여러 실행을 구분합니다. prefix는 영문/숫자/`._-`만 허용하므로
SCAN 패턴에 glob 문자가 섞이지 않습니다. Sequence는 1부터, 자릿수(기본 12)만큼 0으로 채웁니다.

## 설계 요점

**입력 엔진**: 단일 생산자. k번째 항목의 목표 시각을 `start + (k-1)/TPS`(monotonic clock)로 두고,
매 반복마다 목표 시각이 지난 항목을 최대 `batch_max`개씩 비트랜잭션 파이프라인으로 전송합니다.
Redis가 1초 이상 밀리면 기본적으로 기준 시각을 재설정합니다(`catch_up` 옵션으로 몰아서 전송 가능).
같은 sequence의 재시도는 동일 key/value로 `SET`하므로 멱등적이며, 재시도는 `max_retries`회로 제한됩니다.
재시도 후에도 실패한 sequence는 구간 목록(RangeSet)으로 보존됩니다.

**실제 TPS**: 최근 3초 구간의 성공 쓰기 속도. 목표의 90% 미만이면 경고를 표시합니다.

**중단**: stop 이벤트를 확인한 뒤 새 쓰기를 시작하지 않고, 이미 보낸 파이프라인의 응답은 끝까지 받아
집계합니다(남은 재시도는 하지 않고 실패로 집계). 상태는 `stopping` → `stopped`로 바뀝니다.

**검증**: SCAN으로 키를 모으지 않고, 예상 sequence 범위의 키를 batch로 `GET`해 존재 여부와 Value의
`sequence`/`run_id`를 확인합니다. Cluster에서는 파이프라인이 slot별로 각 primary에 나눠 보내므로 모든
shard가 검사됩니다. 누락은 다음처럼 나눠 집계합니다.

| 분류 | 의미 |
| --- | --- |
| 성공 응답 후 누락 | 쓰기 성공 응답을 받았는데 없는 키 → **실제 데이터 유실** |
| 쓰기 실패로 인한 누락 | Failover 중 쓰기 실패로 집계된 키 → 예상된 누락 |
| 미시도 범위 누락 | 중단된 실행에서 `target` 범위로 검사할 때 시도하지 않은 구간 |
| 실패 집계됐지만 존재 | 응답 timeout 등으로 실패로 집계됐지만 실제로는 기록된 키 |

유실률은 `누락 / 검사 대상 * 100`이고, 실제 유실률은 `성공 응답 후 누락 / 성공 건수 * 100`입니다.
오류로 확인하지 못한 키는 누락으로 단정하지 않고 `확인 불가`로 따로 셉니다. 누락 목록은 100건 단위
페이지네이션과 CSV 다운로드로 제공합니다.

**삭제**: `SCAN MATCH`로 찾고(`KEYS` 사용 안 함, Cluster는 모든 primary 순회), 결과를 이 앱의 키 형식
정규식으로 한 번 더 걸러 형식이 다른 키는 지우지 않습니다. `UNLINK`를 쓰고, 지원하지 않으면 `DEL`로
바꿉니다. batch와 초당 키 수 상한을 적용하며, 순회 중 오류가 있었으면 최대 3회까지 다시 순회합니다.

**보안**: 비밀번호는 Pydantic `SecretStr`로 다루며 로그, API 응답, 브라우저 저장소에 남기지 않습니다.
화면의 입력값은 페이지 메모리에만 있고, 실행 중인 작업용 연결 정보는 서버 메모리에만 보관합니다.
Host/Port를 검증하고, Redis 명령은 PING/INFO/SET/GET/SCAN/UNLINK(DEL)/CLUSTER INFO로 제한합니다.

## 검증 결과 (로컬 Docker, Redis 7.0.15)

| 시나리오 | 결과 |
| --- | --- |
| Cluster 6노드, 1000 TPS × 20,000건 중 slot 0 Master 강제 종료 | 재시도로 실패 0건, 검증 누락 0건, 삭제 시 3개 primary 모두 순회 |
| Sentinel(Master+Replica, Sentinel 3), 1000 TPS × 20,000건 중 Master 강제 종료 | 쓰기 실패 178건(연속 구간), 검증 결과 178건 모두 "쓰기 실패로 인한 누락", 실제 유실 0건 |

## 한계와 주의사항

- **단일 프로세스**: 실행/검증/삭제 상태와 취소 신호는 프로세스 메모리에만 있습니다. 다중 worker나
  여러 인스턴스로 배포하면 상태가 공유되지 않습니다. 서버를 재시작하면 실행 기록이 사라집니다.
  복구가 필요하면 `app/services/run_manager.py`의 `RunStore` 인터페이스를 SQLite/PostgreSQL로 구현하세요.
- **단일 생산자**: 쓰기 순서를 보장하는 대신, Cluster에서 한 shard가 Failover 중이면 그 shard 키의
  재시도 동안 다른 shard 쓰기도 함께 기다립니다(전체 TPS가 일시적으로 떨어짐).
- **검증 시점**: 결과는 검사 시점에 Redis가 응답한 상태입니다. 비동기 복제 특성상 Failover 직후에는
  일시적인 누락처럼 보일 수 있으니 대기 시간을 두거나 재검증하세요.
- **TLS**: 서버 인증서 검증과 CA(PEM)를 지원합니다. 클라이언트 인증서(mTLS)는 지원하지 않습니다.
- **접근 제어 없음**: 임의의 Redis에 접속할 수 있는 도구입니다. 공개 인터넷에 노출하지 말고
  `127.0.0.1` 바인딩이나 사내망 + 인증 프록시 뒤에서 사용하세요.

## 구조

```text
app/
  main.py                 FastAPI 앱, lifespan, 정적 파일
  api/                    connections, runs(+SSE), verification, deletion 라우터
  core/                   설정, JSON 구조화 로깅
  models/                 Pydantic 모델(연결: 모드별 분리, run, verification, deletion)
  redis_clients/          factory, standalone/sentinel/cluster 타깃, 오류 분류
  services/               ingestion, verification, deletion, run_manager, keys, rangeset, pacing
  static/                 index.html, app.js, style.css (프레임워크 없음)
tests/unit, tests/integration
```
