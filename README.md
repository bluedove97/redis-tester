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

**Time zone**: 모든 시각(run_id 날짜, value의 `created_at`, 작업 시작/종료 시각, 로그 `ts`)은 실행 환경(OS/컨테이너)의
time zone을 따르며 `+09:00` 같은 offset을 함께 기록합니다. 컨테이너에서는 `TZ=Asia/Seoul`처럼 지정하세요.
time zone은 OS의 tzdata로 해석되므로, slim 계열 이미지처럼 tzdata가 없으면 `TZ`를 줘도 UTC로 동작합니다
(예: Debian 계열은 `apt-get install -y tzdata`). 화면의 시각은 브라우저 PC의 time zone으로 표시됩니다.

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
   *데이터 조회* 버튼은 현재 연결로 Redis에 들어 있는 테스트 데이터를 팝업에서 보여줍니다(읽기 전용).
   - **키 목록 (SCAN)**: `<prefix>:<run_id|*>:*`를 SCAN해 페이지 단위로 표시합니다. Cluster는 모든 primary를
     차례로 순회합니다. sequence 번호로 검색할 수 있으며, run_id와 sequence를 함께 주면 SCAN 없이 키를 직접 조회합니다.
   - **Sequence 범위**: run_id의 sequence 구간을 직접 GET해 존재/없음을 함께 보여줍니다. 페이지 번호로 이동할 수 있습니다.
   - 각 키의 Value(sequence/run_id 일치 여부), TTL, created_at을 표시하고, 행을 누르면 Value 전체를 볼 수 있습니다.
3. **실행 현황**: SSE로 실시간 표시(진행률, 성공/실패, 실제 TPS, 경과/예상 잔여 시간,
   마지막 시도/성공 sequence, 최근 오류). *입력 중단* 가능. 브라우저를 닫아도 서버 작업은
   계속되며, 다시 열면 실행 목록에서 선택해 이어서 볼 수 있습니다.
4. **검증**: 입력이 끝난 실행에 대해 실행. 대기 시간, 범위, batch, 초당 키 수 상한을 지정.
5. **삭제**: 선택한 실행 데이터 삭제(run_id 재입력 확인) 또는 Prefix 스캔 삭제(prefix 재입력 확인).
   SCAN 없이 DB를 통째로 비우는 **DB 전체 삭제(FLUSHDB)** 도 있습니다(`FLUSHDB` 입력 확인).

## 데이터 형식

| 항목 | 내용 |
| --- | --- |
| Key | `<prefix>:<run_id>:<sequence>` 예: `redis-test:20261212-a1b2c3:000000000001` |
| Value | `{"sequence":1,"run_id":"…","created_at":"…"}` (+ 선택 시 `payload` 더미 데이터) |
| run_id | `YYYYMMDD-<6 hex>` (실행 환경 time zone 기준 날짜 + 임의 6자리 hex, 예: `20261212-a1b2c3`). |

run_id를 키에 넣어 같은 prefix를 쓰는 여러 실행을 구분합니다. prefix는 영문/숫자/`._-`만 허용하므로
SCAN 패턴에 glob 문자가 섞이지 않습니다. Sequence는 1부터, 자릿수(기본 12)만큼 0으로 채웁니다.

## 설계 요점

**입력 엔진**: 단일 생산자(스케줄러)가 sequence를 1부터 순서대로 만들고, k번째 항목의 목표 시각을
`start + (k-1)/TPS`(monotonic clock)로 둡니다. 5ms tick마다 목표 시각이 지난 항목을 최대 `batch_max`개씩
비트랜잭션 파이프라인으로 묶어 보냅니다.

- **응답을 기다리지 않습니다.** 파이프라인은 백그라운드 task로 전송되고 스케줄러는 바로 다음 sequence로
  넘어갑니다. Redis가 내려가 있어도 sequence는 목표 TPS대로 계속 전송되고, 각 sequence의 성공/실패는
  응답(또는 timeout)이 도착할 때 따로 집계됩니다. 장애 구간 데이터는 '실패'로 남아 최종 검증의 유실률에
  그대로 반영됩니다.
- 재시도는 기본 **0회**(한 번만 전송)이고 redis-py 내부 재시도(기본 10회)도 끕니다. `max_retries`를 주면
  백그라운드 task 안에서만 재시도하므로 전송 스케줄은 막히지 않습니다. 같은 sequence의 재시도는 같은
  key/value로 `SET`하므로 멱등적입니다.
- 예외: Cluster는 redis-py 내부 재시도를 **1회** 둡니다. redis-py는 재시도 기회가 있을 때만 topology 갱신을
  예약하므로, 0회면 Failover 후에도 죽은 노드로 계속 보냅니다. 이 1회는 갱신된 topology로 실패한 명령만
  다시 라우팅합니다. 또 Cluster 파이프라인은 노드별로 나눠 동시에 보내, 한 노드 장애가 다른 노드로 간
  명령의 성공/실패를 오염시키지 않게 합니다.
- 응답을 기다리는 파이프라인 수는 `max_in_flight`(기본 1000)로 제한합니다. 한도에 닿으면 해당 sequence는
  보내지 않고 즉시 실패(`dropped`)로 집계해 스케줄을 유지합니다. 응답 없이 멈춘 Redis에는
  `timeout × 초당 파이프라인 수`만큼 파이프라인이 쌓이므로 Failover 테스트에서는 timeout을 1~2초로 두길 권합니다.
- 이벤트 루프가 1초 이상 멈췄을 때만 기준 시각을 재설정합니다(`catch_up` 옵션으로 몰아서 전송 가능).

**TPS 표시**: 전송 TPS(응답과 무관하게 보낸 속도)와 성공 응답 TPS를 최근 3초 구간으로 따로 보여 줍니다.
전송 TPS가 목표의 90% 미만이면 경고를 표시합니다. 응답 대기 중 건수와 미전송(dropped) 건수도 표시합니다.

**중단**: stop 이벤트를 확인한 뒤 새 전송을 시작하지 않고, 이미 보낸 파이프라인의 응답은 끝까지 받아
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

**DB 전체 삭제(FLUSHDB)**: 위 삭제와 달리 키 형식을 가리지 않고 연결한 DB의 **모든 키**를 지웁니다
(다른 애플리케이션의 키 포함). `FLUSHDB ASYNC`를 Standalone은 연결한 DB 번호에, Sentinel은 현재 Master에,
Cluster는 모든 primary에 실행합니다. 실행 전 노드별 키 수(`DBSIZE`)를 보여주고 `FLUSHDB`를 직접 입력해야
실행되며, 진행 중인 입력/검증/삭제 작업이 있으면 거부합니다. ACL(`-@dangerous`)이나 `rename-command`로
막혀 있으면 노드별 오류로 표시되니 그때는 Prefix 삭제를 사용하세요. API: `POST /api/flushdb/preview`, `POST /api/flushdb`.

**보안**: 비밀번호는 Pydantic `SecretStr`로 다루며 로그, API 응답, 브라우저 저장소에 남기지 않습니다.
화면의 입력값은 페이지 메모리에만 있고, 실행 중인 작업용 연결 정보는 서버 메모리에만 보관합니다.
Host/Port를 검증하고, Redis 명령은 PING/INFO/SET/GET/TTL/SCAN/UNLINK(DEL)/CLUSTER INFO/DBSIZE와, 확인 문구를 입력한 경우의
FLUSHDB ASYNC로 제한합니다.

## 검증 결과 (로컬 Docker, Redis 7.0.15, 1000 TPS × 15,000건, timeout 1초)

모든 시나리오에서 15,000건이 목표대로 15.0초에 전송을 마쳤고(장애 중에도 전송 TPS 약 1000 유지),
성공 응답 후 유실은 0건이었습니다.

| 시나리오 | 결과 |
| --- | --- |
| Standalone `docker stop` → 5초 뒤 `start` | 장애 구간 5,272건 실패(연속 구간 1개), 유실률 35.1% |
| Standalone `docker pause`(응답 없음) 5초 | 장애 구간 실패, 응답 대기 최대 약 1,000건, 미전송 0 |
| Cluster 6노드, slot 0 Master 강제 종료 | 죽은 shard의 키(약 1/3)만 실패, 승격 후 회복, 유실률 18.9% |
| Sentinel(Master+Replica, Sentinel 3), Master 강제 종료 | 승격까지 3,461건 실패(연속 구간), 유실률 23.1% |

## 한계와 주의사항

- **단일 프로세스**: 실행/검증/삭제 상태와 취소 신호는 프로세스 메모리에만 있습니다. 다중 worker나
  여러 인스턴스로 배포하면 상태가 공유되지 않습니다. 서버를 재시작하면 실행 기록이 사라집니다.
  복구가 필요하면 `app/services/run_manager.py`의 `RunStore` 인터페이스를 SQLite/PostgreSQL로 구현하세요.
- **도착 순서**: sequence는 순서대로 생성·전송하지만, 파이프라인을 응답 대기 없이 동시에 보내므로
  Redis에 도착·적용되는 순서는 batch 사이에서 뒤바뀔 수 있습니다(같은 batch 안은 순서 유지).
- **실패로 집계됐지만 존재**: timeout으로 실패 처리된 명령이 실제로는 Redis에 적용됐을 수 있습니다.
  검증 결과의 '실패 집계됐지만 존재' 항목으로 따로 보여 줍니다.
- **검증 시점**: 결과는 검사 시점에 Redis가 응답한 상태입니다. 비동기 복제 특성상 Failover 직후에는
  일시적인 누락처럼 보일 수 있으니 대기 시간을 두거나 재검증하세요.
- **TLS**: 서버 인증서 검증과 CA(PEM)를 지원합니다. 클라이언트 인증서(mTLS)는 지원하지 않습니다.
- **접근 제어 없음**: 임의의 Redis에 접속할 수 있는 도구입니다. 공개 인터넷에 노출하지 말고
  `127.0.0.1` 바인딩이나 사내망 + 인증 프록시 뒤에서 사용하세요.

**데이터 조회**: 페이지마다 SCAN 호출 수(200회)와 시간(8초)에 상한을 둡니다. 상한에 닿으면 그때까지 찾은 키만
보여주고 *다음*으로 이어서 찾습니다. 다음 페이지 위치는 (노드, SCAN cursor, batch 내 건너뛸 개수)를 담은
토큰으로 주고받으며, 검색 조건이 바뀐 토큰은 거부합니다. SCAN 결과도 이 앱의 키 형식 정규식으로 다시 거릅니다.
SCAN 특성상 조회 도중 키가 추가/삭제되면 페이지 사이에 중복이나 누락이 있을 수 있으므로, 정확한 누락 집계는
4번 검증을 사용하세요.

## 구조

```text
app/
  main.py                 FastAPI 앱, lifespan, 정적 파일
  api/                    connections, runs(+SSE), verification, deletion, browse 라우터
  core/                   설정, JSON 구조화 로깅
  models/                 Pydantic 모델(연결: 모드별 분리, run, verification, deletion)
  redis_clients/          factory, standalone/sentinel/cluster 타깃, 오류 분류
  services/               ingestion, verification, deletion, browse, run_manager, keys, rangeset, pacing
  static/                 index.html, app.js, style.css (프레임워크 없음)
    fonts/                Pretendard(본문), IBM Plex Mono 400/500/600(코드·표, 한글은 Pretendard) woff2
                          + 라이선스(*-LICENSE.txt, SIL OFL 1.1). 외부 CDN 없이 동작
tests/unit, tests/integration
```
