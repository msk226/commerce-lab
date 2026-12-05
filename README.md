# Commerce Lab

세일 트래픽 폭주와 인프라 장애 상황에서 이커머스 백엔드가 겪는 분산 시스템 문제를 직접 재현하고 해결한 실험 기록이다. 문제마다 기준 방식과 해결 방식을 같은 부하 조건에서 실행했다. 결과는 API 응답 코드만 믿지 않고 데이터베이스(DB)를 검증 SQL로 직접 집계해 정합성과 지연 시간을 숫자로 확인했다.

이 저장소는 전체 8개 실험 가운데 대표 사례 4개와 핵심 소스·테스트만 추린 공개용 정리본이다. 실행 모듈 전체가 들어 있지 않아 단독으로 빌드되지 않는다. 나머지 실험 4개는 [others.md](others.md)에 요약했다.

## 대표 사례 요약

| 상황 | 문제 | 해결 | 결과 (전 → 후) |
| --- | --- | --- | --- |
| [세일 상품 상세 조회 폭주와 가격 변경](cases/01-product-read-cache/README.md) | 조회마다 MySQL 문장 6개가 나가 병목이 생기고, 로컬 캐시 도입 시 만료(30초) 전까지 옛 가격이 노출되며 Redis 장애가 전체 지연으로 번짐 | 읽기 트랜잭션 제거, 로컬 캐시 + Redis 2단 구성, 변경 데이터 캡처(CDC)·Kafka 캐시 교체, 서킷 브레이커 | P99(상위 1% 응답 지연) 50ms 이하 처리량 초당 1,000건 → 4,000건 (Azure), 전 서버 가격 반영 P99 28,642ms → 267ms (Azure, 3회 중앙값) |
| [선착순 쿠폰 1만 장과 한정 재고 경합](cases/02-coupon-contention/README.md) | 동시 요청이 같은 잔여 수량을 읽고 차감해 수량을 초과 발급하고, 재고 락을 쥔 채 결제 응답을 기다려 타임아웃 발생 | 비관적 락·낙관적 락·조건부 `UPDATE`·Redis Lua 원자 차감 5단계 비교 검증 | 쿠폰 1만 장에 48,069장 발급 → 10,000장 (비관적 락·조건부 `UPDATE` 초과 0건) |
| [결제 승인 응답 유실](cases/03-payment-compensation/README.md) | 결제 대행사(PG)가 승인한 뒤 응답만 유실되면 주문 트랜잭션이 롤백돼 돈만 빠진 결제가 방치됨 | 결제 호출을 DB 트랜잭션 밖으로 분리하고, 미확정(`PENDING`) 주문을 복구 배치가 PG `void`로 대조해 확정 | 120초 뒤 불일치 34건 방치 → 173건이 57초 만에 0건, 주문 처리량 초당 64건 → 128건 |
| [가격 변경 중 브로커 지연과 앱 강제 종료](cases/04-event-publishing/README.md) | DB 커밋 뒤 앱 메모리에서 Kafka로 발행하다 프로세스가 죽으면 이벤트가 유실되고, 아웃박스 릴레이 잠금이 가격 변경 API까지 막음 | 아웃박스 패턴·Debezium CDC 발행과 소비자 이벤트 ID 중복 제거 비교 | 이벤트 유실 4,861건(47%) → 0건, 중복 반영 0건, 가격 변경 API 오류율 79.5% → 29.0% |

별도 환경 표기가 없는 수치는 로컬 측정값이다. 3회 반복한 측정은 중앙값을 대표값으로 쓴다.

## 시스템 구조

원본 시스템은 실행 애플리케이션끼리 코드를 공유하지 않고 HTTP와 Kafka로만 통신한다. 아래 그림은 대표 사례 4개에 관여하는 구성 요소만 남긴 구조다.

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

비교할 구현 방식은 한 애플리케이션 이미지 안에 함께 두고 기동 시점 설정 플래그로 하나만 활성화해 같은 측정 스크립트로 비교했다.

## 측정 환경과 읽는 기준

- 로컬 환경은 맥북(Apple Silicon 10코어, RAM 16GB) 한 대의 Docker Desktop(할당 CPU 10, 메모리 10GiB)에서 부하 발생기(k6)와 대상 컨테이너를 함께 실행했다. 앱 컨테이너는 인스턴스당 1코어·1GB, MySQL은 2코어·2GB(버퍼 풀 1GB), Redis는 1코어·1GB로 상한을 고정했다.
- 클라우드 환경은 Azure Korea Central 리전에서 부하·앱·DB 가상 머신(VM)을 분리해 측정했다. 기본 사양은 각 `Standard_D2as_v6`(2 vCPU, 8GB)다. 인스턴스 3개를 함께 띄운 전파·장애 일부 실험은 앱 VM에 `Standard_D4as_v6`(4 vCPU)를 사용했다.
- 로컬 수치는 부하 발생기와 서버가 자원을 나눠 쓰므로 초과·유실·불일치 같은 정합성 건수 비교 중심으로 읽는다. 처리량과 응답 지연 시간은 VM을 분리한 Azure 측정값을 기준으로 삼았다.
- 결제는 지연·유실·실패 비율을 주입하는 가짜 PG로, 인증은 요청 헤더로 대체한 합성 데이터·합성 부하 실험이다.

## 기술 스택

- 언어 및 프레임워크: Java 21, Spring Boot 4.1.1, Spring Data JPA, Spring Data Redis(Lettuce), Spring for Apache Kafka
- 데이터 저장소 및 캐시: MySQL 8.4, Redis 7.4, Caffeine(로컬 캐시)
- 메시징 및 변경 감지: Apache Kafka 3.9.1, Debezium 3.5.2(Kafka Connect, Outbox Event Router)
- 장애 격리: Resilience4j 2.4.0(서킷 브레이커)
- 부하 및 통합 검증: k6 v1.4.2, JUnit 5, Testcontainers(MySQL, Kafka, Redis), MockWebServer, Micrometer·Prometheus

## 저장소 구성

- [cases/01-product-read-cache/](cases/01-product-read-cache/README.md): 상품 조회 쿼리 절감, 2단 캐시, CDC 가격 전파, Redis 장애 격리
- [cases/02-coupon-contention/](cases/02-coupon-contention/README.md): 선착순 쿠폰·한정 재고 동시성 제어 5단계 비교
- [cases/03-payment-compensation/](cases/03-payment-compensation/README.md): 결제 트랜잭션 분리와 미확정 주문 복구 배치
- [cases/04-event-publishing/](cases/04-event-publishing/README.md): 아웃박스 잠금 전파 분석, Debezium CDC, 소비자 멱등 처리
- [others.md](others.md): 실시간 인기 순위, 정산 배치, 특가 대기열, 판매자 주문 목록 실험 요약
- [LICENSE](LICENSE): MIT 라이선스
