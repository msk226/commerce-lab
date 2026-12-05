# 이벤트 발행과 중복 제거: 유실 4,861건 → 0건, 가격 변경 API 오류율 79.5% → 29.0%

상품 가격을 바꾸며 Kafka로 변경 이벤트를 발행하는 도중 브로커를 10초간 멈추고 애플리케이션을 강제 종료(`SIGKILL`)하자, 커밋 뒤 메모리에서 발행하던 기준 코드는 변경된 상품 10,358건 중 4,861건(47%)의 이벤트를 잃었다. 아웃박스 패턴과 변경 데이터 캡처(CDC, Debezium)에 소비자의 이벤트 ID 중복 제거를 결합하자 유실·유령 이벤트·중복 반영이 모두 0건이 됐다. 나아가 기본 아웃박스 릴레이가 브로커 장애 시 데이터베이스(DB) 간격 잠금(Gap Lock)을 타고 가격 변경 API 오류율을 79.5%까지 끌어올리는 현상을 찾아냈고, DB 변경 로그(binlog)를 별도로 읽는 CDC로 전환해 같은 장애 조건에서 API 오류율을 29.0%(앱 종료 구간 포함)로 낮췄다.

## 상황

세일이 시작되면 상품 수만 개의 가격이 연속으로 변경(로컬 초당 150건 100초, 클라우드 초당 250건 100초)되고, 바뀐 가격 이벤트는 Kafka `product.changed` 토픽을 통해 캐시 갱신([상품 조회 캐시 사례](../01-product-read-cache/README.md))과 하위 집계 서비스로 전달된다. 실험에서는 부하 시작 뒤 20·50·80초 지점마다 앱을 `docker kill`로 강제 종료해 재기동하고, 각 종료 10초 전(10·40·70초)에 Kafka 브로커를 `docker pause`로 10초간 멈춰 네트워크 단절·브로커 지연을 함께 주입했다.

## 문제

관계형 DB 커밋과 메시지 브로커 발행은 단일 트랜잭션으로 묶이지 않으며, 단순 구현과 초기 아웃박스 구현에서 각각 다른 장애가 발생했다.

- 커밋 뒤 발행의 대량 유실: `AfterCommitProductEventPublisher`는 DB 커밋 직후 비동기로 Kafka 프로듀서 버퍼에 적재한다. 앱만 죽이면 커밋과 전송 사이 수 ms 틈에 걸린 2~3건만 사라지지만, 브로커가 10초 멈춰 메모리 버퍼에 미전송 레코드가 쌓인 상태로 앱이 죽자 로컬에서 10,358건 중 4,861건(47%), Azure에서 13,585건 중 8,689건(64%)이 증발했다.
- 커밋 전 발행의 유령 이벤트: `InTransactionProductEventPublisher`는 트랜잭션 안에서 브로커 응답을 최대 10초 기다린 뒤 커밋한다. 전송 직후 커밋 전에 앱이 죽으면서 DB에는 반영되지 않은 유령 이벤트가 18건 발생했고, 요청마다 브로커를 기다리느라 처리 건수도 절반(5,409건)으로 줄었다.
- 아웃박스 릴레이의 간격 잠금 전파: 아웃박스 테이블 도입으로 유실은 0건이 됐지만, 브로커가 멈추자 가격 변경 API 오류율이 79.5%(API P50(중앙값 응답 지연) 2,026ms)까지 치솟았다. MySQL 잠금 상태를 조회한 결과, 릴레이가 `REPEATABLE READ` 격리 수준에서 `SELECT ... FOR UPDATE SKIP LOCKED`로 미발행 행을 잡은 채 브로커 응답을 최대 30초 기다리는 동안 `idx_outbox_sent_at_id` 인덱스의 끝 구간에 간격 잠금(`X,GAP`)이 걸려 새 아웃박스 `INSERT`까지 전부 대기(`X,GAP,INSERT_INTENTION`)하고 있었다.
- 재전송에 따른 중복 수신: 아웃박스 릴레이나 Debezium 커넥터가 전송 뒤 위치(또는 `sent_at`)를 기록하기 전에 죽으면 재기동 후 같은 이벤트를 다시 보내 회당 225~983건(Azure 재측정 최대 11,007건)의 중복 수신이 발생했다.

## 고민한 선택지

이벤트 유실 방지와 브로커 장애 격리를 위해 네 가지 발행·소비 구성을 비교했다.

| 선택지 | 장점 | 한계 | 결정과 이유 |
| --- | --- | --- | --- |
| 커밋 뒤 비동기 발행 (`after-commit`) | API가 브로커 응답을 기다리지 않아 평시 지연이 가장 짧다 | 브로커 지연 중 프로세스 종료 시 메모리 버퍼의 이벤트를 대량 유실(47%)한다 | 기각. 가격·주문처럼 정합성이 필요한 이벤트에는 쓸 수 없다 |
| 트랜잭션 안 동기 발행 (`in-transaction`) | 브로커 응답 확인 후 커밋해 유실이 0건이다 | 커밋 직전 종료 시 유령 이벤트(18건)가 나가고, 브로커 지연이 곧바로 DB 커넥션 고갈로 이어진다 | 기각. 정합성과 가용성 양쪽 모두 취약하다 |
| 아웃박스 폴링 릴레이 + 소비자 중복 제거 (`outbox` + `consumer-dedupe`) | 별도 인프라 없이 유실·유령·중복 반영 0건을 달성한다 | 기본 잠금 방식(`locked`)에서는 브로커 멈춤이 간격 잠금을 타고 API 쓰기를 막는다(`claim`이나 `READ COMMITTED` 분리가 추가로 필요) | 조건부 채택. 인프라를 늘릴 수 없을 때 쓰되 릴레이 트랜잭션과 브로커 전송을 분리해야 한다 |
| Debezium CDC + 소비자 중복 제거 (`cdc` + `consumer-dedupe`) | 앱은 DB에 아웃박스 행만 적고 끝내므로 브로커가 멈춰도 API 응답(P50 2.5ms, 오류율 29.0%)이 흔들리지 않는다 | Kafka Connect 운영 부담이 생기고, 기본 설정 그대로 두면 힙 메모리 초과·플러그인 탐색 지연·오프셋 미저장 건너뜀을 겪는다 | 최종 채택. 유실·중복 반영 0건과 브로커 장애 격리를 함께 만족했다 |

## 해결

애플리케이션은 상품 `UPDATE`와 같은 로컬 DB 트랜잭션 안에서 `outbox` 테이블에 변경 이벤트(`event_id`, `aggregate_id`, `payload`)를 `INSERT`한다. `cdc` 구성에서는 앱 내부 릴레이를 띄우지 않고, 별도 컨테이너인 Debezium MySQL 커넥터가 binlog에서 아웃박스 `INSERT`만 읽어 Outbox Event Router로 `product.changed` 토픽(키 = 상품 ID)에 발행한다.

```mermaid
sequenceDiagram
  participant A as 상품 API
  participant D as MySQL
  participant R as 아웃박스 릴레이 (기본 locked)
  participant Z as Debezium Connect (CDC)
  participant K as Kafka
  participant C as 이벤트 소비자
  Note over A,K: 아웃박스 기본 릴레이의 장애 전파
  R->>D: 트랜잭션 시작 + 미발행 행 FOR UPDATE SKIP LOCKED (간격 잠금 발생)
  R->>K: 발행 후 응답 대기 (브로커 10초 정지)
  A->>D: 상품 UPDATE + 아웃박스 INSERT 시도
  Note over A,D: 간격 잠금에 막혀 API 타임아웃 급증 (오류율 79.5%)
  Note over A,C: 해결: CDC 발행 + 소비자 멱등 반영
  A->>D: 상품 UPDATE + 아웃박스 INSERT 즉시 커밋 (API P50 2.5ms)
  Z->>D: binlog 스트림 읽기
  Z->>K: product.changed 발행 (최소 1회 전달)
  K->>C: 이벤트 수신 (중복 포함)
  C->>C: applied_event 유니크 INSERT + 더 높은 버전만 상태 반영
```

소비자(`event-consumer`)는 수신한 모든 메시지를 감사 테이블(`received_event`)에 남긴 뒤, `EventApplier`에서 단일 트랜잭션으로 `applied_event(event_id)` 유니크 `INSERT`와 `product_state` 버전 비교 갱신을 수행한다. 이미 처리한 `event_id`가 다시 들어오면 유니크 예외를 잡아 건너뛰고, 일시적 오류는 재시도 토픽(`.retry`, 1초 간격 3회)을 거친 뒤 실패 메시지 격리 토픽(DLT, `.dlt`)으로 격리해 본 파티션 소비가 막히지 않게 했다.

추가로 아웃박스 릴레이의 간격 잠금 원인을 검증하기 위해, 짧은 트랜잭션으로 `claimed_at`만 찍고 트랜잭션 밖에서 브로커로 보내는 `claim` 모드와 릴레이 격리 수준만 낮추는 `read-committed` 모드를 구현해 브로커 대기 중에도 새 아웃박스 `INSERT`가 막히지 않음을 통합 테스트로 확인했다.

## 결과

### 1. 로컬: 앱만 강제 종료할 때 (20·50·80초 `SIGKILL`)

환경: 로컬(맥북, Docker), 상품 15,000개를 초당 150건으로 100초간 가격 변경, 3회 반복 중앙값(괄호 안은 최소-최대).

| 구성 | 실제 변경된 상품 | 유실 | 유령 | 중복 수신 | 중복 반영 | 소비 지연 P50 | 소비 지연 P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 커밋 뒤 발행 (`after-commit`) | 10,461 (10,023-10,731) | 3 (2-3) | 0 | 0 | - | 14ms | 197ms |
| 커밋 전 발행 (`in-transaction`) | 10,376 (10,003-10,536) | 0 | 1 (0-1) | 0 | - | 7ms | 96ms |
| 아웃박스 (`outbox`) | 10,177 (10,095-10,200) | 0 | 0 | 0 | - | 152ms | 2,899ms |
| 아웃박스 + 중복 제거 | 10,152 (9,939-10,202) | 0 | 0 | 0 | 0 | 134ms | 3,046ms |
| CDC + 중복 제거 | 10,952 (10,806-11,172) | 0 | 0 | 905 (528-983) | 0 | 322ms | 10,903ms |

### 2. 로컬: 브로커 10초 정지 후 앱(및 Connect) 강제 종료

환경: 위와 같은 부하에서 각 종료 10초 전에 Kafka를 `docker pause`로 멈춘 뒤 앱 재기동 후 해제, 3회 반복 중앙값(괄호 안은 최소-최대). API 오류율에는 앱이 종료돼 떠 있지 않던 구간의 실패가 포함된다.

| 구성 | 실제 변경된 상품 | 유실 | 유령 | 중복 수신 | 중복 반영 | 가격 변경 API 오류율 | API P50 | 소비 지연 P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 커밋 뒤 발행 (`after-commit`) | 10,358 (10,296-10,373) | 4,861 (4,817-4,868) | 0 | 0 | - | 39.3% | 2.7ms | 995ms |
| 커밋 전 발행 (`in-transaction`) | 5,409 (5,387-5,584) | 0 | 18 (15-32) | 0 | - | 72.4% | 1,534ms | 721ms |
| 아웃박스 (`outbox`) | 5,217 (4,748-5,226) | 0 | 0 | 480 (467-668) | - | 79.5% | 2,026ms | 11,414ms |
| 아웃박스 + 중복 제거 | 5,841 (5,523-7,341) | 0 | 0 | 449 (201-544) | 0 | 71.5% | 1,403ms | 10,781ms |
| CDC + 중복 제거 | 11,037 (10,679-11,057) | 0 | 0 | 225 (158-225) | 0 | 29.0% | 2.5ms | 22,035ms |

### 3. Azure 클라우드 확인 (부하 VM 분리)

환경: 부하 VM(`Standard_D2as_v6`)과 앱 VM(`Standard_D4as_v6`), 초당 250건 100초(상품 25,000개), 브로커 10초 정지 + 앱 종료.

- 초기 1회 확인에서 커밋 뒤 발행은 변경된 상품 13,585건 중 8,689건(64%)을 잃었고, 아웃박스와 CDC + 중복 제거는 모두 유실 0건(CDC 중복 반영 0건)이었다. 당시 관측된 API 오류율은 커밋 뒤 발행 59.91%, 아웃박스 91.20%, CDC 59.01%였다.
- 이후 릴레이 잠금 분리(`locked`, `claim`, `read-committed`)까지 포함해 총 25회를 재측정한 결과, 아웃박스·CDC 계열 23회 모두 유실·유령 0건, 중복 제거를 켠 22회 모두 중복 반영 0건(중복 수신 최대 11,007건 모두 차단), 대조군 커밋 뒤 발행 1회는 11,027건 중 6,923건(63%) 유실로 정합성 결론이 동일하게 재현됐다. 다만 초당 250건이 앱 1대 처리 한계(약 280건)에 가까워 클라우드 API 오류율은 앱 종료 없이도 회차마다 0.54%~75.17%로 흔들렸으므로 방식 간 오류율 비교는 로컬 3회 측정과 잠금 재현 테스트를 근거로 삼았다.

## 핵심 코드

- [`AfterCommitProductEventPublisher.java`](code/AfterCommitProductEventPublisher.java): `@TransactionalEventListener(AFTER_COMMIT)`에서 비동기로 Kafka 전송만 호출해 브로커 정지 후 종료 시 버퍼 유실이 발생하는 코드다.
- [`InTransactionProductEventPublisher.java`](code/InTransactionProductEventPublisher.java): DB 트랜잭션 안에서 `kafka.send(...).get(10초)`을 동기 대기해 커밋 직전 종료 시 유령 이벤트를 남기는 코드다.
- [`OutboxProductEventPublisher.java`](code/OutboxProductEventPublisher.java): 상품 수정과 같은 트랜잭션으로 `outbox` 테이블에 변경 이벤트를 기록한다.
- [`OutboxRelay.java`](code/OutboxRelay.java): 미발행 아웃박스 행을 주기적으로 읽어 Kafka로 보내며, 기본 `locked` 방식과 잠금 전파를 끊은 `claim`·`read-committed` 방식을 함께 담고 있다.
- [`t4-outbox.json`](code/t4-outbox.json): `product_meta.outbox` 테이블의 binlog를 읽어 Debezium Outbox Event Router로 `product.changed` 토픽에 라우팅하는 Kafka Connect 설정이다.
- [`EventApplier.java`](code/EventApplier.java): 소비자에서 `applied_event` 유니크 제약으로 중복 수신을 걸러내고 더 높은 버전일 때만 `product_state`를 갱신한다.

`OutboxRelay.java`의 `relayLocked`와 `relayClaimed`를 나란히 보면, 브로커 응답 대기(`awaitAcks`)가 DB 트랜잭션 안에 있는지 밖에 있는지가 잠금 전파 여부를 가른다.

```java
private int relayClaimed() {
    long started = System.nanoTime();
    List<OutboxRepository.Row> rows = transaction.execute(status -> {
        List<OutboxRepository.Row> claimed = outbox.lockClaimable(BATCH_SIZE, LocalDateTime.now().minus(CLAIM_TIMEOUT));
        if (!claimed.isEmpty()) { outbox.markClaimed(claimed.stream().map(OutboxRepository.Row::id).toList()); }
        return claimed;
    });
    if (rows == null || rows.isEmpty()) { return 0; }
    // 트랜잭션 밖에서 보낸다. 실패하면 claimed_at이 오래될 때까지 기다렸다가 다음 릴레이가 다시 잡는다.
    awaitAcks(rows);
    outbox.markSent(rows.stream().map(OutboxRepository.Row::id).toList());
    metrics.relayed(rows.size(), Duration.ofNanos(System.nanoTime() - started));
    return rows.size();
}
```

`EventApplier.java`는 `applied_event` 기본 키 충돌을 잡아 중복 메시지를 건너뛰고, 순서가 뒤바뀌어 도착한 낮은 버전 이벤트가 최신 가격을 덮어쓰지 못하게 막는다.

```java
Boolean applied = transaction.execute(status -> {
    hook.ifAvailable(h -> h.beforeApply(event));
    LocalDateTime now = LocalDateTime.now();
    try {
        jdbc.update("INSERT INTO applied_event (event_id, applied_at) VALUES (?, ?)", event.eventId(), Timestamp.valueOf(now));
    } catch (DuplicateKeyException e) {
        return false;
    }
    jdbc.update("INSERT INTO product_state (product_id, version, price, updated_at) VALUES (?, ?, ?, ?) AS incoming "
                    + "ON DUPLICATE KEY UPDATE "
                    + "price = IF(incoming.version > product_state.version, incoming.price, product_state.price), "
                    + "updated_at = IF(incoming.version > product_state.version, incoming.updated_at, product_state.updated_at), "
                    + "version = GREATEST(product_state.version, incoming.version)",
            event.productId(), event.version(), event.price(), Timestamp.valueOf(now));
    return true;
});
```

## 테스트 시나리오

| 시나리오 이름 (`@DisplayName`) | 검증 내용 | 파일 링크 |
| --- | --- | --- |
| `0022 아웃박스는 상품 변경과 함께 커밋된다` | 가격 변경 시 같은 트랜잭션으로 `outbox` 행이 버전 2·새 가격 페이로드로 저장되는지 확인 | [`OutboxScenariosTest.java`](tests/OutboxScenariosTest.java) |
| `0022 롤백된 트랜잭션은 아웃박스 행도 남기지 않는다` | 수정 트랜잭션을 강제 롤백했을 때 `outbox` 행이 0개인지 확인해 유령 이벤트 원천 차단 검증 | [`OutboxScenariosTest.java`](tests/OutboxScenariosTest.java) |
| `locked: 브로커 응답을 기다리는 동안 새 아웃박스 INSERT가 간격 잠금에 막힌다 (지금까지의 문제 재현)` | 가짜 브로커 응답을 붙잡아 둔 상태에서 `locked` 릴레이 실행 중 새 아웃박스 `INSERT`가 잠금 대기 타임아웃으로 막히는 현상 재현 | [`OutboxRelayModesTest.java`](tests/OutboxRelayModesTest.java) |
| `claim: 브로커 응답을 기다리는 동안 새 INSERT가 들어가고, 보낸 행은 claimed_at·sent_at이 남는다` | `claim` 모드에서는 브로커 대기 중에도 새 아웃박스 `INSERT`가 즉시 성공하는지 확인 | [`OutboxRelayModesTest.java`](tests/OutboxRelayModesTest.java) |
| `0022 cdc면 아웃박스에 적기만 하고 릴레이는 돌지 않는다` | `cdc` 설정 시 `KafkaTemplate`과 `OutboxRelay` 빈이 등록되지 않고 `outbox` 행만 기록되는지 확인 | [`CdcPublishTest.java`](tests/CdcPublishTest.java) |
| `0023 중복 거르기를 켜면 같은 이벤트는 한 번만 반영한다` | 같은 이벤트를 두 번 발행했을 때 수신 기록은 2행이지만 `applied_event` 반영은 1행뿐인지 확인 | [`DedupeConsumerTest.java`](tests/DedupeConsumerTest.java) |
| `0023 더 낮은 버전은 반영하지 않는다` | 버전 3 반영 뒤 버전 2 이벤트가 늦게 도착해도 `product_state`의 버전(3)과 가격이 유지되는지 확인 | [`DedupeConsumerTest.java`](tests/DedupeConsumerTest.java) |
| `0023 계속 실패하는 이벤트는 처음 한 번과 재시도 세 번 시도한 뒤 DLT로 간다` | 실패 상품 이벤트가 총 4회 시도 후 `.dlt` 토픽으로 이동하고 다른 상품 이벤트 소비를 막지 않는지 확인 | [`DedupeConsumerTest.java`](tests/DedupeConsumerTest.java) |

핵심 명세 시나리오(Gherkin)는 다음과 같다.

```gherkin
# language: ko
기능: 상품 가격 변경 이벤트 발행과 멱등 소비

  시나리오: 아웃박스는 상품 변경과 함께 커밋되고 실패하면 남지 않는다
    조건 앱이 outbox 발행으로 떠 있고 릴레이가 멈춰 있다
    만약 상품 42번의 가격을 8000원으로 바꾼다
    그러면 아웃박스에 상품 42번, 버전 2의 안 보낸 행이 하나 있다
    만약 없는 상품 999번의 가격을 바꾼다
    그러면 응답 코드는 404이고 아웃박스에 새 행이 없다

  시나리오: 중복 거르기를 켜면 같은 이벤트는 한 번만 반영하고 낮은 버전은 무시한다
    조건 소비자의 중복 거르기가 켜져 있다
    만약 상품 42번 버전 3 이벤트가 도착한 뒤 같은 이벤트와 버전 2 이벤트가 도착한다
    그러면 같은 이벤트의 applied_event 기록은 한 행뿐이고 상품 42번의 반영 버전은 3이다
```

## 한계와 남은 문제

- Debezium Connect 컨테이너까지 강제 종료한 조건에서는 커넥터 재기동과 binlog 재연결 시간이 더해져 소비 지연 P99가 로컬 22,035ms, Azure 35,234ms로 길어졌다(목표 1초 초과). 무중단 전파를 위해서는 Connect 워커를 다중 태스크·다중 노드로 구성해야 한다.
- Kafka Connect는 기본 설정 그대로 운영할 수 없었다. MySQL 8.4 호환 버전(Debezium 3.5.2) 선택, 컨테이너 메모리 한도 안의 힙 고정(512MB), 재기동 시간을 60초에서 4초로 줄인 `plugin.discovery=service_load`, 강제 종료 시 이벤트 건너뜀을 막기 위한 오프셋 저장 주기 단축(60초 → 5초)과 `heartbeat.interval.ms=1000` 조정이 모두 필요했다.
- `cdc` 모드에서는 릴레이가 `sent_at`을 갱신하지 않으므로, 운영 환경에서는 발행이 끝난 과거 아웃박스 행을 주기적으로 파티션 드롭하거나 배치 삭제하는 정리 작업이 별도로 필요하다.
