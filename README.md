# Commerce Lab

선착순 쿠폰을 1만 장 준비했는데 발급 내역을 세어 보니 48,069장이었다. 여러 요청이 동시에 같은 잔여 수량을 읽고 저마다 쿠폰을 발급했기 때문이다.

Commerce Lab은 이런 일이 어떻게 생기는지 작은 쇼핑몰 백엔드에서 재현한 실험 기록이다. 세일 첫날처럼 요청을 한꺼번에 보내고, 결제 응답을 끊거나 서버를 중간에 껐다. 구현을 바꾼 뒤에는 같은 부하를 다시 걸고 주문·결제·발급 내역을 SQL로 대조했다.

전체 실험 8개 중 4개는 구현과 테스트를 곁들여 아래에 정리했다. 이 저장소에는 사례를 읽는 데 필요한 코드만 담겨 있어 이 저장소만으로 앱 전체를 빌드할 수는 없다.

## 네 가지 실험

### [상품 조회를 빠르게 만들면, 바뀐 가격도 제때 보일까?](cases/01-product-read-cache/README.md)

상품 상세를 한 번 읽을 때마다 MySQL에 SQL 문장 6개를 보냈다. 읽기 경로를 단순화하고 앱에 로컬 캐시를 두자, Azure에서 요청의 99%를 50ms 안에 처리하는 조회량이 초당 1,000건에서 4,000건으로 늘었다. 그런데 조회가 빨라져도 서버마다 옛 가격이 남았다. DB 변경 로그를 읽어 각 서버의 캐시를 갱신하고, 로그를 확인하는 주기를 50ms로 줄이자, Azure에서 모든 서버에 새 가격이 보이기까지 걸린 시간(P99)이 28,642ms에서 267ms로 줄었다.

### [쿠폰 1만 장이 어떻게 48,069장이 됐을까?](cases/02-coupon-contention/README.md)

사용자 한 명에게 한 장씩만 줘도 총발급량은 한도를 넘을 수 있다. 같은 쿠폰에 요청을 몰아 락과 조건부 갱신, Redis 차감을 비교했다. 남은 수량이 있을 때만 갱신하는 SQL은 세 번 모두 정확히 1만 장에서 멈췄다.

### [결제는 됐는데 주문이 없다](cases/03-payment-compensation/README.md)

결제 대행사가 승인을 마친 직후 응답을 끊었다. 주문 서버는 실패로 판단해 주문을 되돌렸고, 120초 뒤에도 결제 34건에 해당하는 주문이 없었다. 이번에는 승인 요청을 보내기 전에 주문부터 저장했다. 결과를 모르는 주문을 다시 확인하는 배치를 돌리자 부하 직후의 불일치 173건이 57초 만에 모두 정리됐다.

### [가격은 바뀌었는데 변경 알림은 어디로 갔을까?](cases/04-event-publishing/README.md)

가격을 저장한 앱이 Kafka에 알림을 보내기 전에 종료되면 어떻게 될까? 브로커를 멈추고 앱을 강제 종료한 실험에서 변경 이벤트 4,861건이 사라졌다. 가격과 발행할 이벤트를 DB에 함께 저장하자 유실은 0건이었다. 그래도 브로커 지연이 가격 변경 API까지 막을 수 있었다. 마지막 실험은 그때 어느 쿼리가 잠금을 쥐고 있었는지 추적한다.

[그 밖의 실험](others.md)에서는 인기 순위 집계기를 재시작했을 때 점수가 부푸는 이유, 중단된 정산을 이어 가는 방법, 특가 입장 대기열, 판매자 주문 목록의 페이지 조회를 다룬다.

## 실험에 사용한 시스템

상품 API와 주문 API는 HTTP로 통신한다. 주문 API는 가짜 결제 대행사(PG)에 승인을 요청한다. 상품 가격이 바뀌면 Kafka 이벤트를 받은 서버가 캐시를 갱신한다. 실험할 때는 같은 앱 이미지에서 설정만 바꿔 비교할 구현을 골랐다.

```mermaid
flowchart LR
  user["사용자 · k6"]
  user --> product["상품 API"]
  user --> order["주문 API"]
  order -->|HTTP| pg["가짜 PG"]
  order -->|HTTP| product
  product --> mysql[("MySQL")]
  order --> mysql
  pg --> mysql
  product --> redis[("Redis")]
  order -.->|"쿠폰·재고 차감"| redis
  mysql -->|binlog| dbz["Debezium"]
  dbz --> kafka[["Kafka"]]
  product -.->|"아웃박스 릴레이"| kafka
  kafka --> consumer["이벤트 소비자"]
  kafka -.->|"캐시 교체"| product
```

## 측정값을 읽을 때

별도 표기가 없으면 맥북 한 대에서 잰 값이다. 로컬에서는 k6와 서버가 자원을 나눠 쓰므로 주로 초과 발급, 유실, 불일치 건수를 비교했다. 처리량과 응답 시간은 부하 발생기·앱·DB를 별도 가상 머신에 둔 Azure 결과를 기준으로 삼았다. 세 번 반복한 측정의 대표값은 중앙값이다.

| 환경 | 구성 |
| --- | --- |
| 로컬 | Apple Silicon 10코어, RAM 16GB. Docker Desktop에 CPU 10개와 메모리 10GiB를 할당했다. 앱은 인스턴스당 1코어·1GB, MySQL은 2코어·2GB(버퍼 풀 1GB), Redis는 1코어·1GB로 제한했다. |
| Azure | Korea Central에서 기본 VM으로 `Standard_D2as_v6`(2 vCPU, 8GB)를 썼다. 인스턴스 3개로 가격 전파와 장애를 측정한 일부 실험에서는 앱 VM을 `Standard_D4as_v6`(4 vCPU)로 키웠다. |

데이터와 트래픽은 실험용으로 생성했다. 가짜 PG에는 지연·응답 유실·승인 실패를 설정했고, 인증에는 요청 헤더를 썼다.

<details>
<summary>기술 스택과 버전</summary>

- 언어 및 프레임워크: Java 21, Spring Boot 4.1.1, Spring Data JPA, Spring Data Redis(Lettuce), Spring for Apache Kafka
- 데이터 저장소 및 캐시: MySQL 8.4, Redis 7.4, Caffeine(로컬 캐시)
- 메시징 및 변경 감지: Apache Kafka 3.9.1, Debezium 3.5.2(Kafka Connect, Outbox Event Router)
- 장애 격리: Resilience4j 2.4.0(서킷 브레이커)
- 부하 및 통합 검증: k6 v1.4.2, JUnit 5, Testcontainers(MySQL, Kafka, Redis), MockWebServer, Micrometer·Prometheus

</details>

[MIT 라이선스](LICENSE)

<p align="right"><a href="https://hits.sh/github.com/msk226/commerce-lab/"><img alt="방문자 수" src="https://hits.sh/github.com/msk226/commerce-lab.svg?label=%EB%B0%A9%EB%AC%B8%EC%9E%90&amp;color=FF6B6B&amp;labelColor=555555&amp;style=flat-square"></a></p>
