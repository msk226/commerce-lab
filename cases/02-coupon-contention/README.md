# 선착순 쿠폰과 한정 재고 동시성 제어: 쿠폰 1만 장에 48,069장 발급 → 10,000장

선착순 쿠폰 1만 장에 1분 동안 약 10만 건의 요청이 몰릴 때, 락 없는 기준 코드는 48,069장을 발급해 38,069장(할인액 기준 3억 8,069만 원)의 초과 발급을 냈다. 비관적 락과 조건부 `UPDATE`는 3회 반복 모두 정확히 10,000장을 지켰고, 중복 발급은 모든 단계에서 0명이었다. 한정 재고 주문에서는 동시성 제어가 초과 판매(775개 → 0개)는 막았지만, 재고 행 락을 쥔 채 외부 결제 응답을 기다리면서 결제는 완료됐는데 클라이언트에는 타임아웃 실패로 응답한 불일치가 회당 약 490건 드러났다.

## 상황

대형 세일 오픈과 함께 1만 원 할인 선착순 쿠폰 1만 장에 사용자 10만 명이 1분 동안(초당 1,700건, 이미 요청한 사용자의 재요청 10% 포함) 몰린다. 동시에 재고가 1,000개인 인기 특가 상품에는 초당 500건씩 10초 동안 주문 요청이 들어오며, 주문 생성 안에서는 재고를 차감하고 결제 대행사(PG) 승인(고정 지연 50ms)을 호출한다.

## 문제

수량 확인과 차감 사이에 동시 요청이 끼어들고, 트랜잭션 범위가 외부 네트워크 호출까지 묶이면서 두 가지 문제가 발생했다.

- 쿠폰·재고 초과 발급 및 초과 판매: `NaiveCouponIssuer`는 잔여 수량을 읽고(`issuedCount < totalQuantity`) 발급 행을 넣은 뒤 커밋 시점에 `issuedCount`를 증가시킨다. 동시에 들어온 요청 수만 건이 같은 잔여 수량을 읽어 쿠폰 1만 장에 48,069장(수량의 4.8배)이 발급됐다. 같은 구조의 한정 재고 1,000개 실험에서도 1,775개(초과 775개)가 결제됐다.
- 재고 락 점유 중 PG 대기로 인한 응답 불일치: 비관적 락이나 조건부 `UPDATE`로 재고를 정확히 차감해도, 같은 DB 트랜잭션 안에서 50ms 걸리는 PG 호출을 기다리면 뒤에 줄 선 주문들이 같은 상품 행 락에서 직렬 대기한다. 그 결과 10초 동안 실제 결제는 643~645건 완료됐지만 클라이언트 성공 응답은 152~154건에 그쳐, 회당 약 490건이 "결제는 됐는데 타임아웃 실패로 보인 주문"으로 남았다.

## 고민한 선택지

`(coupon_id, user_id)` 유니크 제약은 모든 방식에 기본으로 두고, 수량 경합을 제어하는 네 가지 대안을 락 없는 기준 방식과 비교했다.

| 선택지 | 장점 | 한계 | 결정과 이유 |
| --- | --- | --- | --- |
| 비관적 락 (`SELECT ... FOR UPDATE`) | 읽는 순간부터 커밋까지 행을 잠가 초과와 부족이 모두 0건이다 | 같은 쿠폰·재고 행에서 모든 요청이 직렬 대기한다 | 채택 가능. 정합성이 확실하지만 트랜잭션 안 작업이 길어질수록 대기 시간이 그대로 누적된다 |
| 낙관적 락 (버전 조건 `UPDATE` + 최대 10회 재시도) | DB 행 락을 미리 잡지 않는다 | 인기 자원 하나에 요청이 몰리면 패배한 트랜잭션의 재시도가 폭주한다 | 기각. 로컬에서는 재시도 폭주로 측정을 중단했고, Azure에서도 재시도 54,037회가 쌓여 1만 장 중 6,388장만 발급되고 성공 응답은 367건에 그쳤다 |
| 조건부 `UPDATE` (`WHERE issued_count < total_quantity`) | 조회 없이 `UPDATE` 한 문장으로 수량 확인과 차감을 원자적으로 처리해 코드가 단순하고 락 보유 구간이 짧다 | 같은 행에 동기로 커밋하므로 디스크 동기 쓰기(`fsync`) 한계는 비관적 락과 공유한다 | 기본 채택. 초과·부족 0건이며 구현이 가장 단순해 다음 결제 분리 사례의 기본 차감 방식으로 이어 썼다 |
| Redis Lua 원자 차감 (`EVALSHA`) | 중복 사용자 확인과 잔여 수량 차감을 메모리 안 스크립트 하나로 끝내 P50(중앙값 응답 지연)이 0.4ms로 가장 빠르다 | Redis 차감 뒤 앱의 Redis 응답 타임아웃(100ms)이나 프로세스 종료가 나면 DB 기록 전에 끊겨 부족 발급이 생긴다 | 동기 DB 저장 구조에서는 보류. 초과는 0건이었지만 타임아웃 요청 때문에 9,848장만 발급돼 152장이 남았다 |

## 해결

쿠폰 발급은 `(coupon_id, user_id)` 유니크 인덱스로 동일 사용자의 중복 수령을 막고, 조건부 `UPDATE`로 잔여 수량이 있을 때만 `issued_count`를 1 올린다. 변경된 행 수가 0이면 매진(`409 COUPON_SOLD_OUT`)으로 즉시 거절한다.

```mermaid
sequenceDiagram
  participant A as 요청 A
  participant B as 요청 B
  participant D as MySQL
  Note over A,D: 락 없음 (기준)
  A->>D: 발급 수 조회 → 9,999
  B->>D: 발급 수 조회 → 9,999
  A->>D: 발급 행 INSERT + 커밋 시 +1
  B->>D: 발급 행 INSERT + 커밋 시 +1
  Note over D: 1만 장 한도를 넘어 48,069장 발급
  Note over A,D: 조건부 UPDATE (해결)
  A->>D: UPDATE coupon SET issued_count = issued_count + 1 WHERE id = ? AND issued_count < total_quantity
  D-->>A: 변경 1행 → 발급 행 INSERT 후 201 응답
  B->>D: 같은 조건부 UPDATE 실행
  D-->>B: 변경 0행 → 409 COUPON_SOLD_OUT 응답
```

한정 재고 실험에서는 동시성 제어를 적용한 뒤에도 트랜잭션 안에서 외부 PG를 호출하면 행 락 대기열이 길어져 타임아웃 불일치가 생긴다는 사실을 확인했다. 이 구조적 원인은 다음 사례인 [주문·결제 보상](../03-payment-compensation/README.md)에서 트랜잭션 분리로 해결한다.

```mermaid
sequenceDiagram
  participant C as 주문 요청
  participant O as 주문 API
  participant D as MySQL
  participant P as 가짜 PG
  C->>O: POST /orders
  O->>D: 트랜잭션 시작 및 재고 행 잠금(차감)
  O->>P: 결제 승인 요청 (50ms 지연)
  Note over D: 앞선 PG 응답을 기다리는 동안 뒤 주문들이 같은 재고 행에서 대기
  P-->>O: 승인 응답
  O->>D: 트랜잭션 커밋
  O--xC: 클라이언트 타임아웃(10초) 초과로 실패 처리 (실제 결제는 완료)
```

## 결과

### 1. 선착순 쿠폰 1만 장 정확성 비교

환경: 로컬(맥북, Docker), 수량 10,000장, 초당 1,700건 60초(재요청 10%), 3회 반복 중앙값. 낙관적 락은 로컬 재시도 폭주로 중단되어 같은 부하를 Azure(`Standard_D2as_v6` 3대 분리, 3회 중앙값)에서 측정했다.

| 방식 | 성공 응답 (201) | 실제 DB 발급 행 | 초과 / 부족 | 초과 손실액 | P50 | P99 |
| --- | ---: | ---: | --- | ---: | ---: | ---: |
| 락 없음 (`naive`) | 48,069 | 48,069 | 초과 38,069장 | 380,690,000원 | 1,489.7ms | 6,016.1ms |
| 비관적 락 (`pessimistic`) | 10,000 | 10,000 | 0 | 0원 | 0.8ms | 4,675.5ms |
| 낙관적 락 (`optimistic`, Azure) | 367 | 6,388 | 초과 0 (미소진 3,612, 응답 불일치) | 0원 | 9,999.2ms | 10,000.8ms |
| 조건부 `UPDATE` (`conditional`) | 10,000 | 10,000 | 0 | 0원 | 0.9ms | 4,284.1ms |
| Redis Lua 차감 (`redis`) | 9,848 | 9,848 | 부족 152장 | 0원 | 0.4ms | 4,816.0ms |

### 2. 한정 재고 1,000개 동시 주문 비교

환경: 로컬(맥북, Docker), 초기 재고 1,000개, 초당 500건 10초(총 5,000건 시도), 가짜 PG 지연 50ms, 3회 반복 중앙값.

| 방식 | 클라이언트 성공 응답 | 실제 결제 완료 (`PAID`) | 초과 판매 | 실패 응답 (타임아웃 등) | P99 | 재시도 횟수 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 락 없음 (`naive`) | 1,775 | 1,775 | 775개 | 0 | 3,806.5ms | 0 |
| 비관적 락 (`pessimistic`) | 152 | 643 | 0개 | 491 | 10,002.2ms | 0 |
| 낙관적 락 (`optimistic`) | 152 | 398 | 0개 | 493 | 10,002.1ms | 3,321 |
| 조건부 `UPDATE` (`conditional`) | 154 | 645 | 0개 | 491 | 10,002.2ms | 0 |
| Redis Lua 차감 (`redis`) | 152 | 642 | 0개 | 491 | 10,002.1ms | 0 |

### 3. 클라우드 동기 커밋 처리량 원인 확인

환경: Azure VM 3대 분리(`Standard_D2as_v6`), 조건부 `UPDATE` 쿠폰 발급 처리량 모드(단계당 60초, 각 1회, `sync_binlog=0`은 3회 추가 확인).

- 비관적 락·낙관적 락·조건부 `UPDATE` 모두 기본 내구성 설정(`innodb_flush_log_at_trx_commit=1`, `sync_binlog=1`)에서는 실제 발급 처리량이 초당 76~127건 수준에서 막혔다.
- `fio`로 측정한 Azure DB 디스크의 4KB 동기 쓰기(`fsync`) P50은 4.29ms(초당 221회)였고, 한 커밋마다 InnoDB 리두 로그와 binlog 두 번의 동기 쓰기가 발생했다.
- 내구성 옵션을 실험용으로 하나씩 완화하자 최대 실제 처리량이 초당 127건(기본) → 172건(`flush=2`) → 261건(`sync_binlog=0`, 3회 재측정 시 288~313건)으로 올랐고, 데이터 디렉터리를 메모리 파일시스템(`tmpfs`)에 두자 초당 500건까지 모든 단계를 P99 33.3ms 이하로 통과했다. 락 종류보다 단일 행에 대한 디스크 동기 커밋이 처리량 상한을 결정하고 있었다.

## 핵심 코드

- [`NaiveCouponIssuer.java`](code/NaiveCouponIssuer.java): 락 없이 조회한 `issuedCount`로 수량을 비교한 뒤 커밋 시점에 반영해 동시 요청에서 초과 발급이 발생하는 기준 구현이다.
- [`PessimisticCouponIssuer.java`](code/PessimisticCouponIssuer.java): `SELECT ... FOR UPDATE`로 쿠폰 행을 먼저 잠근 뒤 중복과 잔여 수량을 검사한다.
- [`OptimisticCouponIssuer.java`](code/OptimisticCouponIssuer.java): `version` 열이 읽은 값과 같을 때만 `UPDATE`하고, 0행이면 트랜잭션 바깥에서 재시도한다.
- [`ConditionalCouponIssuer.java`](code/ConditionalCouponIssuer.java): `issued_count < total_quantity` 조건을 `UPDATE` 문 안에 넣어 한 문장으로 수량 확인과 차감을 끝낸다.
- [`RedisCouponIssuer.java`](code/RedisCouponIssuer.java): 트랜잭션 밖에서 Redis Lua 스크립트로 선착순 관문을 통과시킨 뒤 DB에 기록하고, DB 예외 시 보상 스크립트를 호출한다.
- [`coupon-issue.lua`](code/coupon-issue.lua): 남은 수량 확인, 사용자 중복 집합(`SISMEMBER`) 검사, 차감(`DECR`)과 등록(`SADD`)을 Redis 안에서 원자적으로 처리하는 스크립트다.

`ConditionalCouponIssuer.java`는 별도 조회 없이 조건부 증가 쿼리의 변경 행 수만으로 매진 여부를 판별한다.

```java
@Override
public CouponIssue issue(Long couponId, Long userId) {
    return transaction.execute(status -> {
        CouponIssues.requireNotIssued(issues, couponId, userId);
        if (coupons.incrementIfAvailable(couponId) == 0) {
            // 바뀐 행이 0이면 매진이거나 쿠폰이 없다.
            throw coupons.existsById(couponId) ? new ApiException(409, "COUPON_SOLD_OUT") : new ApiException(404, "COUPON_NOT_FOUND");
        }
        return CouponIssues.insert(issues, couponId, userId);
    });
}
```

`coupon-issue.lua`는 중간에 다른 명령이 끼어들지 못하도록 확인과 차감을 단일 스크립트로 묶는다.

```lua
local remaining = redis.call('GET', KEYS[1])
if not remaining then return -2 end
if redis.call('SISMEMBER', KEYS[2], ARGV[1]) == 1 then return -1 end
if tonumber(remaining) <= 0 then return 0 end
redis.call('DECR', KEYS[1])
redis.call('SADD', KEYS[2], ARGV[1])
return 1
```

## 테스트 시나리오

| 시나리오 이름 (`@DisplayName`) | 검증 내용 | 파일 링크 |
| --- | --- | --- |
| `0017 수량보다 많은 사용자가 동시에 요청한다` | 쿠폰 100장에 200명이 동시 요청할 때 정확한 단계들에서 201 응답 100건·409 매진 100건·DB 발급 행 100개가 일치하는지 확인 | [`OrderScenariosTest.java`](tests/OrderScenariosTest.java), [`PessimisticOrderScenariosTest.java`](tests/PessimisticOrderScenariosTest.java) |
| `0017 같은 사용자가 동시에 여러 번 요청한다` | 한 사용자가 10번 동시 요청할 때 201 응답 1건과 `COUPON_ALREADY_ISSUED` 9건으로 중복 발급이 0건인지 확인 | [`OrderScenariosTest.java`](tests/OrderScenariosTest.java) |
| `0018 재고보다 많은 주문이 동시에 들어온다` | 재고 20개에 50명이 동시 주문할 때 남은 재고 0개 이상과 `초기 재고 - 남은 재고 = PAID 수량` 불변식을 확인 | [`OrderScenariosTest.java`](tests/OrderScenariosTest.java) |
| `0017 낙관적 락 재시도를 다 쓰면 503으로 응답한다` | Hibernate `StatementInspector`로 매 시도마다 버전을 올려 충돌을 강제하고, 재시도 소진 시 `503 CONFLICT_RETRY_EXHAUSTED`와 발급 0건을 확인 | [`OptimisticConflictTest.java`](tests/OptimisticConflictTest.java) |
| `0017 Redis를 통과했지만 DB 쓰기가 실패하면 Redis를 되돌린다` | `coupon_issue` `INSERT` 실패를 주입했을 때 보상 스크립트가 실행돼 Redis 잔여 수량(100)과 사용자 집합이 원복되는지 확인 | [`RedisOrderScenariosTest.java`](tests/RedisOrderScenariosTest.java) |
| `0017 Redis가 응답하지 않으면 DB로 넘어가지 않고 거절한다` | Redis 컨테이너 일시 정지 중 요청이 DB로 우회하지 않고 `503 CONTENTION_BACKEND_UNAVAILABLE`로 거절되는지 확인 | [`RedisOrderScenariosTest.java`](tests/RedisOrderScenariosTest.java) |

핵심 명세 시나리오(Gherkin)는 다음과 같다.

```gherkin
# language: ko
기능: 동시 요청에서의 쿠폰 발급과 재고 차감

  시나리오: 수량보다 많은 사용자가 동시에 쿠폰을 요청한다
    조건 총 수량 100장인 쿠폰 1번이 있고 앱이 conditional 방식으로 떠 있다
    만약 서로 다른 사용자 200명이 쿠폰 1번 발급을 동시에 요청한다
    그러면 201 응답은 100건이고 409 COUPON_SOLD_OUT 응답은 100건이다
    그리고 쿠폰 1번의 발급 행과 발급 수는 모두 100이다

  시나리오: Redis를 통과했지만 DB 쓰기가 실패하면 Redis를 되돌린다
    조건 앱이 redis 방식으로 떠 있고 Redis의 쿠폰 1번 남은 수량은 100이다
    그리고 발급 행 INSERT가 실패하도록 해 두었다
    만약 사용자 7번이 쿠폰 1번 발급을 요청한다
    그러면 응답 코드는 500이고 Redis의 남은 수량은 100으로 돌아온다
```

## 한계와 남은 문제

- 쿠폰 정확성 본 측정은 로컬 한 머신에서 부하 발생기와 서버를 함께 실행했고, Azure 처리량 측정은 같은 단계에서도 회차 편차(초당 64~136건)가 커서 동시성 제어 방식 간 미세한 속도 순위는 매기지 않았다.
- 단일 쿠폰 행의 디스크 동기 쓰기 한계(초당 약 127건)를 넘기려면 수량을 여러 행으로 쪼개는 행 샤딩이나, Redis Lua 통과분을 메시지 큐로 넘겨 비동기 저장하는 구조가 필요하다.
- Redis 차감 방식에서 앱 프로세스가 강제 종료되거나 네트워크 타임아웃이 날 때 생기는 Redis-DB 수량 불일치(부족 152장)를 자동으로 대사·보정하는 배치는 구현하지 않았다.
