# 주문과 결제 보상: 응답 유실 불일치 34건 방치 → 173건 57초 만에 0건, 처리량 초당 64건 → 128건

데이터베이스(DB) 트랜잭션 안에서 외부 결제 대행사(PG)를 호출하던 주문 코드는 PG 승인 응답이 사라질 때 주문만 롤백되어 돈만 빠져나간 결제 34건을 120초 뒤에도 그대로 방치했다. 재고 확보(`PENDING`)와 결과 반영을 별도 트랜잭션으로 분리해 PG를 트랜잭션 밖에서 부르고, 결과를 모르는 주문을 복구 배치가 PG `void` 호출로 대조해 확정하게 바꿨다. 그 결과 부하 직후 발생한 불일치 173건이 57초 만에 모두 0건으로 정리됐고, PG 응답을 기다리며 DB 행 락을 쥐지 않게 되면서 주문 처리량도 초당 64건에서 128건으로 두 배 늘었다. 중복 결제와 재고 불일치는 모든 단계에서 0건이었다.

## 상황

한정 재고 1,000개인 세일 상품에 초당 500건씩 10초 동안 주문 요청이 몰린다. 주문 API는 상품 가격을 확인하고 재고와 쿠폰을 차감한 뒤 가짜 PG에 결제 승인을 요청한다. 가짜 PG에는 승인 처리 지연 50ms와 함께 승인은 저장됐으나 응답만 끊기는 응답 유실 5%, 아무것도 저장하지 못하고 끊기는 승인 전 실패 2%가 주입된다.

## 문제

주문 DB와 외부 PG는 서로 다른 시스템이라 하나의 트랜잭션으로 묶이지 않으며, 동기 트랜잭션 안에 PG 호출을 넣으면 세 가지 문제가 함께 터진다.

- 주문 없는 결제 방치: PG가 결제를 `APPROVED`로 커밋한 직후 네트워크 타임아웃이나 연결 끊김으로 응답만 사라지면, 주문 API는 예외로 받아 주문 트랜잭션을 롤백한다. 로컬 3회 중앙값 기준 부하 직후 주문 없는 결제 34건이 생겼고, 복구 주체가 없어 120초가 지나도 34건이 그대로 남았다.
- 재고 행 락 장기 점유로 인한 처리량 반토막: 앞선 [선착순 쿠폰·한정 재고 사례](../02-coupon-contention/README.md)에서 확인했듯, 조건부 `UPDATE`로 재고를 줄여도 커밋 전에 PG(50ms)를 기다리면 같은 상품 행 락이 풀리지 않는다. 처리량이 초당 64건에 묶였고 클라이언트 대부분이 10초 타임아웃에 걸렸다.
- 트랜잭션 분리만 적용할 때 미확정 주문 누적: 락 점유를 없애려고 주문을 `PENDING`으로 먼저 커밋한 뒤 트랜잭션 밖에서 PG를 부르기만 하면(`split`), 처리량은 초당 132건으로 두 배가 되지만 PG 쪽으로 요청이 한꺼번에 몰리면서 읽기 타임아웃(3초)까지 겹쳐 부하 직후 주문 없는 결제가 216건, 미확정 `PENDING` 주문이 230건으로 불어난다.

## 고민한 선택지

외부 결제 연동의 트랜잭션 경계와 미확정 주문 정리 방식을 네 가지 선택지로 검토했다.

| 선택지 | 장점 | 한계 | 결정과 이유 |
| --- | --- | --- | --- |
| DB 트랜잭션 안에서 PG 호출 (`inline`) | 주문 생성 흐름이 메서드 하나로 단순하다 | 응답 유실 시 주문 없는 결제가 남고, PG 대기 시간 내내 DB 커넥션과 재고 행 락을 점유한다 | 기각. 기준선으로만 두고 정합성과 처리량 문제를 측정했다 |
| 2단계 커밋 (XA 분산 트랜잭션) | 프로토콜 수준에서 원자성을 제공한다 | 외부 결제사는 내부 DB와의 XA 트랜잭션에 참여하지 않는다 | 기각. 실제 외부 연동 환경에서 사용할 수 없다 |
| 트랜잭션 분리 + 단순 결제 조회 후 취소 | 락 점유 시간이 짧아지고 호출 흐름이 직관적이다 | 복구 배치가 "결제 없음"을 조회한 직후와 `FAILED` 확정 사이에 지연 도착한 승인 요청이 처리되면 주문 없는 결제가 다시 생긴다 | 기각. 조회와 차단이 분리돼 경합 틈이 남는다 |
| 트랜잭션 분리 + 주문 ID 멱등 키 + 원자적 `void` 복구 배치 (`split-recover`) | 재고 락을 짧게 끊고, `void` 한 번으로 기존 승인 확인과 향후 승인 차단을 원자적으로 결정한다 | 확정까지 수십 초 지연이 생기고, 복구 전까지 `PENDING` 주문이 재고를 점유한다 | 채택. 중복 결제 0건과 불일치 0건 수렴, 처리량 회복을 동시에 달성했다 |

## 해결

주문 생성은 세 단계로 나눈다. 먼저 트랜잭션 1에서 조건부 `UPDATE`로 재고를 확보하고 주문을 `PENDING` 상태로 커밋한다. 이어 트랜잭션 밖에서 주문 ID를 멱등 키(`uk_payment_order`)로 삼아 PG 승인을 호출한다. 응답이 오면 트랜잭션 2에서 `PAID` 확정 또는 `FAILED` 전환(재고·쿠폰 복구)을 커밋하고, 타임아웃이나 5xx로 결과를 모르면 상태를 `PENDING`으로 둔 채 `202 Accepted`를 반환한다.

```mermaid
sequenceDiagram
  participant C as 클라이언트
  participant O as 주문 API
  participant D as 주문 DB
  participant P as 가짜 PG
  participant R as 복구 배치
  C->>O: POST /orders
  O->>D: 트랜잭션 1: 재고·쿠폰 차감, 주문 PENDING 커밋
  O->>P: 승인 요청 (멱등 키 = 주문 ID)
  alt 승인 응답 (201 또는 200 재응답)
    O->>D: 트랜잭션 2: 주문 PAID 확정
    O-->>C: 201 PAID
  else 거절 응답 (402)
    O->>D: 트랜잭션 2: 주문 FAILED, 재고·쿠폰 복구
    O-->>C: 409 PAYMENT_DECLINED
  else 응답 유실·타임아웃·5xx
    O-->>C: 202 PENDING
    loop 10초마다 (생성 후 30초 지난 PENDING)
      R->>D: 가장 오래된 PENDING 1건 잠금 (SKIP LOCKED)
      R->>P: POST /payments/void (주문 ID)
      alt 이미 승인된 결제 존재 (409)
        R->>D: 주문 PAID 확정
      else 결제 없음 → VOIDED 기록으로 향후 승인 차단 (200)
        R->>D: 주문 FAILED 확정, 재고·쿠폰 복구
      end
    end
  end
```

복구 배치는 10초마다 생성된 지 30초가 지난 `PENDING` 주문을 `FOR UPDATE SKIP LOCKED`로 한 건씩 잡아 PG에 `/payments/void`를 호출한다. PG의 `voidOrder`는 같은 `order_id` 유니크 제약을 공유하는 `payment` 테이블에 `VOIDED` 행을 넣으려 시도하므로, 이미 `APPROVED` 행이 있으면 그 결제 ID를 돌려주고 없으면 `VOIDED`를 남겨 뒤늦게 도착하는 승인 요청을 `409 PAYMENT_VOIDED`로 막는다.

## 결과

### 1. 로컬 장애 주입 비교

환경: 로컬(맥북, Docker), 재고 1,000개, 초당 500건 10초, 가짜 PG 지연 50ms·응답 유실 5%·승인 전 실패 2% 조건이다. 부하 종료 뒤 120초 동안 10초 간격으로 검증 SQL을 실행해 3회 반복 중앙값(괄호 안은 최소-최대)을 구했다.

| 흐름 | 실제 처리량 | P99 | `201 PAID` | `202 PENDING` | 부하 직후 주문 없는 결제 | 120초 뒤 남은 불일치 | 불일치 0건 도달 시각 |
| --- | --- | ---: | ---: | ---: | ---: | --- | --- |
| 트랜잭션 안 호출 (`inline`) | 초당 64건 | 10,002.3ms | 143 (142-144) | 0 | 34 | 주문 없는 결제 34 | 해소 안 됨 |
| 트랜잭션 분리 (`split`) | 초당 132건 (125-136) | 6,445.8ms | 770 (753-859) | 230 (141-247) | 216 (121-226) | 주문 없는 결제 216, `PENDING` 230 | 해소 안 됨 |
| 트랜잭션 분리 + 복구 배치 (`split-recover`) | 초당 128건 (125-128) | 6,498.2ms | 808 (771-873) | 192 (127-229) | 173 (110-207) | 0 | 57초 (47-67초) |

- 중복 결제(`double_payment`), 결제 없는 주문(`order_without_payment`), 재고 불일치(`stock_gap`), 음수 재고(`negative_stock`)는 9회 실행 모두 0건이었다.
- `split-recover`의 복구 배치는 회당 `PAID` 110~207건, `FAILED` 17~22건을 확정했다.

### 2. Azure 클라우드 측정

환경: Azure VM 3대 분리(`Standard_D2as_v6`), 부하 조건 동일(단, 가짜 PG 컨테이너 CPU 상한을 로컬 1코어 대신 0.5코어로 배정), 3회 반복 중앙값(괄호 안은 최소-최대).

| 흐름 | 실제 처리량 | `201 PAID` | `202 PENDING` | 부하 직후 주문 없는 결제 | 대기 뒤 남은 불일치 | 불일치 0건 도달 시각 |
| --- | --- | ---: | ---: | ---: | --- | --- |
| 트랜잭션 안 호출 (`inline`) | 초당 59건 (59-60) | 89 (88-92) | 0 | 29 | 주문 없는 결제 29 | 해소 안 됨 |
| 트랜잭션 분리 (`split`) | 초당 90건 (88-90) | 8 (8-65) | 622 (475-713) | 611 (493-695) | 주문 없는 결제 611, `PENDING` 626 | 해소 안 됨 |
| 트랜잭션 분리 + 복구 배치 (`split-recover`) | 초당 90건 | 101 (55-102) | 651 (494-802) | 636 (391-789) | 2회 0건, 1회 주문 없는 결제 111·`PENDING` 114 | 105초, 127초, 미도달(1회) |

- 클라우드에서도 9회 모두 중복 결제·결제 없는 주문·재고 불일치는 0건이었다.
- 가짜 PG에 할당한 CPU(0.5코어)가 병목이 되면서 읽기 타임아웃(3초)에 걸린 `PENDING`이 회당 최대 802건까지 쌓였고, 단건 순차 호출하는 복구 배치가 120초 관찰 창 안에 다 비우지 못한 회차가 1번 있었다.

## 핵심 코드

- [`SplitOrderPlacement.java`](code/SplitOrderPlacement.java): 상품 조회, 재고·주문 예약(`reserve`), 트랜잭션 밖 PG 호출(`tryApprove`), 결과 반영(`markPaid`·`markFailed`)을 순서대로 조율한다.
- [`OrderSettlement.java`](code/OrderSettlement.java): 트랜잭션 1(`reserve`)과 트랜잭션 2(`markPaid`, `markFailed`)를 각각 독립된 `@Transactional` 메서드로 분리하고 실패 시 재고와 쿠폰 사용 시각을 복구한다.
- [`PendingOrderRecovery.java`](code/PendingOrderRecovery.java): 10초마다 생성된 지 30초 넘은 `PENDING` 주문을 잠가 PG `void` 결과에 따라 `PAID` 또는 `FAILED`로 확정한다.
- [`PaymentService.java`](code/PaymentService.java): 주문 ID 기준 멱등 승인(`approve`)과 원자적 조회·차단(`voidOrder`), 장애 주입 지점을 구현한 가짜 PG 핵심 서비스다.
- [`Payment.java`](code/Payment.java): `order_id` 컬럼에 유니크 제약(`uk_payment_order`)을 걸어 동일 주문의 중복 결제와 승인을 DB 수준에서 차단한다.
- [`t3-payment.sql`](code/t3-payment.sql): 주문 스키마와 결제 스키마를 조인해 주문 없는 결제, 결제 없는 주문, 중복 결제, 장기 미확정 주문, 재고 오차를 집계하는 검증 SQL이다.

`PendingOrderRecovery.java`는 가장 오래된 미확정 주문 하나를 잠근 뒤 `voidOrder` 응답 하나로 `FAILED` 보상과 `PAID` 확정을 갈라 처리한다.

```java
private Step recoverNext() {
    LocalDateTime now = LocalDateTime.now(clock);
    Optional<Long> id = orders.lockOldestPending(now.minus(MIN_AGE));
    if (id.isEmpty()) { return Step.NONE; }
    Order order = orders.findById(id.get()).orElseThrow();
    CommerceClient.Voiding voiding;
    try {
        voiding = client.voidOrder(order.id);
    } catch (ApiException e) {
        // PG가 응답하지 않으면 주기를 끝낸다. 100건을 모두 시간 초과로 기다리지 않기 위해서다.
        metrics.recovery("error");
        return Step.STOP;
    }
    if (voiding.voided()) {
        settlement.markFailed(order.id);
        metrics.recovery("failed");
    } else {
        settlement.markPaid(order.id, voiding.paymentId());
        metrics.recovery("paid");
    }
    metrics.recoveryLag(Duration.between(order.createdAt, now));
    return Step.DONE;
}
```

`PaymentService.java`의 `voidOrder`는 기존 결제가 없으면 `VOIDED` 행을 즉시 저장하고, 동시 승인이 먼저 들어와 유니크 예외가 나면 그 행을 다시 읽어 상태를 돌려준다.

```java
public Voiding voidOrder(Long orderId) {
    Payment existing = payments.findByOrderId(orderId).orElse(null);
    if (existing != null) { return alreadyThere(existing); }
    try {
        return new Voiding(payments.saveAndFlush(newPayment(orderId, 0L, "VOIDED")), true);
    } catch (DataIntegrityViolationException exception) {
        return alreadyThere(payments.findByOrderId(orderId).orElseThrow(() -> exception));
    }
}
```

## 테스트 시나리오

| 시나리오 이름 (`@DisplayName`) | 검증 내용 | 파일 링크 |
| --- | --- | --- |
| `0019 결제가 거절되면 FAILED이고 재고와 쿠폰이 돌아온다` | PG 거절(402) 시 주문이 롤백돼 사라지지 않고 `FAILED`로 남으며 차감한 재고·쿠폰이 복구되는지 확인 | [`SplitOrderScenariosTest.java`](tests/SplitOrderScenariosTest.java) |
| `0019 결제 응답이 사라지면 PENDING으로 두고 202로 응답한다` | PG가 `503 RESPONSE_LOST`를 반환할 때 재고를 유지한 채 `202`와 `PENDING` 상태를 돌려주는지 확인 | [`SplitOrderScenariosTest.java`](tests/SplitOrderScenariosTest.java) |
| `0020 PG가 승인했던 주문은 PAID가 된다` | 생성 후 31초 지난 `PENDING` 주문에 대해 PG가 기존 승인(`409 PAYMENT_ALREADY_APPROVED`)을 알리면 `PAID`와 결제 ID가 기록되는지 확인 | [`RecoveryScenariosTest.java`](tests/RecoveryScenariosTest.java) |
| `0020 PG에 결제가 없는 주문은 FAILED가 되고 재고가 돌아온다` | PG가 `VOIDED`로 응답하면 주문이 `FAILED`로 바뀌고 확보했던 재고(+1)와 쿠폰이 반환되는지 확인 | [`RecoveryScenariosTest.java`](tests/RecoveryScenariosTest.java) |
| `0020 만든 지 30초가 안 된 주문은 건드리지 않는다` | 진행 중인 정상 결제와 부딪치지 않도록 생성 10초 된 `PENDING` 주문은 복구 대상에서 제외되는지 확인 | [`RecoveryScenariosTest.java`](tests/RecoveryScenariosTest.java) |
| `0021 같은 주문 ID로 동시에 승인해도 결제는 하나다` | 10개 스레드가 같은 주문 ID로 동시에 승인을 요청해도 결제 행이 1개만 생성되고 동일한 결제 ID가 반환되는지 확인 | [`IdempotencyScenariosTest.java`](tests/IdempotencyScenariosTest.java) |
| `0021 승인과 막기가 동시에 와도 결제 행은 하나다` | 승인과 `void` 요청 10건을 동시에 보낼 때 유니크 제약으로 결제 행이 1개(`APPROVED` 또는 `VOIDED`)로만 수렴하는지 확인 | [`IdempotencyScenariosTest.java`](tests/IdempotencyScenariosTest.java) |
| `0021 응답 유실은 승인을 남긴다` | 유실률 100% 설정에서 첫 요청은 `503 RESPONSE_LOST`를 받지만 DB에는 `APPROVED`가 남고 재요청 시 `200`으로 기존 결제를 돌려주는지 확인 | [`LostResponsePaymentTest.java`](tests/LostResponsePaymentTest.java) |

핵심 명세 시나리오(Gherkin)는 다음과 같다.

```gherkin
# language: ko
기능: 트랜잭션 밖 결제 호출과 미확정 주문 복구

  시나리오: 결제 응답이 사라지면 PENDING으로 두고 202로 응답한다
    조건 상품 42번의 재고가 20개이고 PG가 승인을 저장한 뒤 503으로 응답한다
    만약 사용자 7번이 상품 42번을 1개 주문한다
    그러면 응답 코드는 202이고 주문 상태는 "PENDING"이다
    그리고 상품 42번의 남은 재고는 19개다

  시나리오: PG에 결제가 없는 주문은 FAILED가 되고 재고가 돌아온다
    조건 주문 100번이 상품 42번 1개로 PENDING이고 만든 지 31초가 지났으며 PG에 결제가 없다
    만약 복구 작업이 한 번 돈다
    그러면 PG에 주문 100번은 VOIDED로 남고 주문 100번의 상태는 "FAILED"다
    그리고 상품 42번의 재고는 1개 늘어난다

  시나리오: 막아 둔 주문은 나중에 승인 요청이 와도 결제되지 않는다
    조건 PG에 주문 100번이 VOIDED로 남아 있다
    만약 주문 100번의 승인 요청이 PG에 늦게 도착한다
    그러면 PG는 409 PAYMENT_VOIDED로 거절하고 승인된 결제는 없다
```

## 한계와 남은 문제

- 복구 배치가 주문을 한 건씩 직렬로 잠그고 PG 응답을 기다리므로, Azure 3회차처럼 미확정 주문이 수백 건씩 한꺼번에 쌓이고 PG 응답이 느려지면 복구 처리 속도가 유입 속도를 따라잡지 못한다. 병렬 워커나 일괄 조회 API가 필요하다.
- 응답 유실 5%와 승인 전 실패 2%는 복구 경로 양쪽(`PAID`, `FAILED`)을 검증하기 위해 높게 잡은 합성 비율이며 실제 결제망의 장애 분포와는 다르다.
- 실제 외부 PG는 이 실험처럼 조회와 향후 승인 차단을 하나로 합친 `void(orderId)` 엔드포인트를 제공하지 않는 경우가 많아, PG사별 멱등 키 유효 시간과 거래 조회·망취소 규격에 맞춘 상태 전이 설계가 별도로 필요하다.
