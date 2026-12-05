# 상품 조회 캐시와 가격 전파: 처리량 초당 1,000건 → 4,000건, 전 서버 반영 P99 28,642ms → 267ms

세일 트래픽이 몰리는 상품 상세 조회에서 읽기 전용 트랜잭션을 제거하고 로컬 캐시(Caffeine)와 Redis 2단 캐시를 두어 P99(상위 1% 응답 지연) 50ms 이하 처리량을 초당 1,000건에서 4,000건 이상으로 높였다. 로컬 캐시 도입으로 생긴 서버 간 옛 가격 노출은 데이터베이스(DB) 변경 로그를 변경 데이터 캡처(CDC)·Kafka로 전파해 로컬(인스턴스 3개) P99 29,330ms에서 144ms, Azure(서버 3대) P99 28,642ms에서 회차 최저 267ms(3회 중앙값)로 줄였다. Redis 정지 장애 시에는 서킷 브레이커로 호출을 차단해 장애 구간 P99를 최대 3,443.8ms에서 서킷 오픈 뒤 최저 6.8ms 수준으로 격리했다.

## 상황

대형 세일이 시작되면 상품 100만 개(테이블 크기 1,785MB, MySQL 버퍼 풀 1GB) 중 상위 인기 상품으로 상세 조회 요청이 집중된다(Zipf 분포, 상위 1만 개가 요청의 약 68%). 동시에 세일 정각과 행사 도중에는 상품 가격이 초당 수십에서 수백 건씩 바뀌며, 여러 대의 상품 API 인스턴스가 바뀐 가격을 일관되게 내려주어야 한다.

## 문제

조회량 증가, 가격 변경, 캐시 장애가 겹치면서 네 가지 문제가 차례로 드러났다.

- DB 단독 조회 병목과 불필요한 트랜잭션 문장: 캐시 없이 DB만 읽으면 초당 2,000건에서 P99가 92.4ms(10-30 측정) 및 97.3ms(11-18 측정)로 목표 기준인 50ms를 넘겼다. 일반 쿼리 로그를 확인한 결과 읽기 전용 트랜잭션 때문에 `SELECT` 앞뒤로 세션 설정과 `COMMIT`을 포함해 요청 1건당 MySQL 문장 6개가 실행되고 있었다. 트랜잭션을 제거해도 초당 4,000건에서는 앱 컨테이너 CPU가 99%에 도달해 P99가 775.3~794.9ms로 무너졌다.
- 서버 간 옛 가격 노출: 앱 CPU 병목을 넘기려고 인스턴스 안 로컬 캐시(기본 만료 시간(TTL, Time To Live) 30초)를 두자, 가격을 수정하지 않은 다른 서버는 캐시가 만료될 때까지 옛 가격을 반환했다. 3인스턴스 기준 전 서버 반영 P99가 로컬 29,330ms, Azure 28,642ms에 달했다.
- 수정과 조회 경합 시 역전: 쓰기 직후 Redis 키를 삭제하는 방식(`evict-on-write`)에서는 삭제 직전 DB에서 옛 버전(v1)을 읽은 느린 조회가 삭제 직후 Redis에 v1을 다시 채워 넣는 경합 창이 남았다. 또한 `Product.version`에 낙관적 락이 없을 때는 동시 수정 두 건이 같은 버전(v2)으로 커밋돼 DB(2,000원)와 Redis(3,000원) 값이 어긋났다.
- Redis 장애 전파: Redis가 멈추면 로컬 캐시에 없는 요청마다 Redis 명령 타임아웃(100ms)을 기다린 뒤 DB로 넘어가면서, 초당 2,800건 부하에서 상품 API P99가 최대 3,443.8ms(10-31 측정은 2,926.2ms)까지 치솟고 처리량이 초당 1,373~1,414건(10-31 측정은 1,616건)으로 떨어졌다.

## 고민한 선택지

캐시 계층, 변경 전파, 경합 차단, 장애 격리 단계마다 대안을 비교해 선택했다.

### 1. 조회 병목과 캐시 계층 구성

| 선택지 | 장점 | 한계 | 결정과 이유 |
| --- | --- | --- | --- |
| 히카리 커넥션 풀 증설 (10개 → 20·30개) | 코드 변경 없이 설정만 바꾼다 | 앱 CPU가 밀려 반납이 늦어진 상태라 초당 2,000건 P99가 81.2~215.7ms로 줄지 않는다 | 기각. 풀 부족이 아니라 요청당 왕복 비용과 앱 CPU가 원인이었다 |
| 읽기 트랜잭션 제거 (`NoTxDbProductReader`) | 요청당 MySQL 문장을 6개에서 1개로 줄인다 | 초당 4,000건에서는 여전히 앱 CPU가 99%로 포화된다 | 채택. 초당 2,000건 P99를 2.8~3.7ms까지 낮춘 뒤 캐시의 기반 경로로 사용했다 |
| Redis 단독 캐시 (`redis`) | 인스턴스 간 같은 캐시를 보며 DB 도달률을 약 16%로 낮춘다 | 네트워크 왕복과 역직렬화 때문에 초당 4,000건에서 앱 CPU 99%, P99 141.0ms(재측정 577.0~900.7ms)로 목표를 넘긴다 | 부분 채택. 로컬 캐시 뒤의 2차 공유 캐시로 두어 DB 부하를 줄였다 |
| 로컬 캐시(Caffeine) + Redis (`local-redis`) | 인기 요청의 53~61%를 힙 메모리에서 즉시 응답하고 동시 조회를 하나로 합친다 | 인스턴스마다 캐시가 따로 있어 변경 전파 경로가 필요하다 | 채택. 초당 4,000건에서도 P99 50ms 이하를 통과했다 |

### 2. 서버 간 가격 변경 전파와 역전 방지

| 선택지 | 장점 | 한계 | 결정과 이유 |
| --- | --- | --- | --- |
| 로컬 캐시 TTL 단축 (30초 → 5초 / 1초) | 별도 메시징 인프라 없이 반영 지연을 줄인다 | TTL 1초는 로컬 적중률이 42.6%로 떨어져 초당 4,000건에서 P99 73.3~74.6ms로 실패한다 | 기본안으로 TTL 5초 채택(반영 P99 4,525ms). 1초 이내 반영이 필요할 때는 이벤트 전파를 쓴다 |
| CDC·Kafka 이벤트로 로컬 교체 (`kafka-replace`) + 버전 비교 Lua | 모든 인스턴스가 변경 이벤트를 받아 즉시 교체하고, Lua 버전 비교로 옛 값 덮어쓰기를 원천 차단한다 | Kafka Connect(Debezium) 운영 부담과 변경당 DB 재조회 비용이 추가된다 | 실시간 전파안으로 채택. Debezium 폴링 주기 50ms 조정 시 전 서버 반영 P99가 로컬 144ms, Azure 192~327ms로 들어왔다 |
| Redis Pub/Sub 무효화 (`redis-pubsub`) | Kafka 소비자 그룹을 인스턴스마다 만들지 않아도 된다 | 연결이 끊긴 동안의 알림을 잃고, 기동 시 구독 연결 실패 처리를 직접 관리해야 한다 | 기각. 평시 지연은 비슷하지만 유실 가능성이 남는다 |

### 3. 동시 수정 정합성과 Redis 장애 격리

| 선택지 | 장점 | 한계 | 결정과 이유 |
| --- | --- | --- | --- |
| 상품 수정 `@Version` 낙관적 락 | 같은 버전 번호로 서로 다른 두 값이 커밋되는 일을 막고 대기 락을 잡지 않는다 | 충돌한 늦은 수정 요청은 409 응답을 받고 재조회해야 한다 | 채택. 비관적 락(`SELECT ... FOR UPDATE`)은 앞선 수정을 모른 채 덮어쓰는 문제를 남긴다 |
| Resilience4j 서킷 브레이커 (`RedisCircuit`) | 최근 100건 중 실패율 50% 이상이면 5초간 Redis 호출을 생략해 타임아웃 누적을 끊는다 | 서킷이 열린 동안 모든 로컬 미스 요청이 DB로 직접 간다 | 채택. 트랜잭션 제거와 로컬 캐시 덕분에 DB가 우회 트래픽을 감당하며 장애 구간 지연을 격리했다 |

## 해결

단건 조회는 로컬 캐시(Caffeine) → Redis → MySQL 순서로 읽는다. 로컬 캐시는 `Cache.get(key, loader)`로 같은 상품에 몰린 동시 요청 중 하나만 하위 계층을 조회하게 합친다. DB 조회는 Spring Data 기본 트랜잭션을 우회해 `EntityManager.find`로 `SELECT` 한 문장만 보낸다.

```mermaid
sequenceDiagram
  participant C as 클라이언트
  participant A as 상품 앱
  participant L as 로컬 캐시 (Caffeine)
  participant R as Redis
  participant D as MySQL
  C->>A: GET /products/42
  A->>L: 키 42 조회
  alt 로컬 적중
    L-->>A: 상품 반환
  else 로컬 미스 (동시 요청 합치기)
    A->>R: 서킷 브레이커 경유 GET
    alt Redis 적중
      R-->>A: 바이트 역직렬화 후 반환
    else Redis 미스 또는 서킷 열림
      A->>D: 트랜잭션 없이 SELECT 1회
      D-->>A: 상품 반환
      A->>R: 버전 비교 Lua로 SET (서킷 닫힘 시)
    end
    A->>L: 로컬 캐시 저장
  end
  A-->>C: 200 상품 응답
```

가격이 바뀌면 상품 `UPDATE`와 아웃박스 `INSERT`를 한 트랜잭션으로 커밋한다. Debezium이 MySQL 변경 로그(binlog)를 50ms 주기로 읽어 Kafka `product.changed` 토픽으로 발행하면, 공유 소비자 그룹(`product-cache`)이 DB 최신 행을 읽어 버전 비교 Lua 스크립트로 Redis를 갱신하고, 인스턴스별 소비자 그룹(`product-local-<인스턴스>`)이 자기 로컬 캐시를 새 버전으로 교체한다.

```mermaid
sequenceDiagram
  participant U as 가격 수정 요청
  participant P as 수정 상품 앱
  participant D as MySQL
  participant Z as Debezium
  participant K as Kafka
  participant S as 전체 상품 앱 인스턴스
  U->>P: PUT /products/{id}
  P->>D: 상품 UPDATE (@Version 증가) + 아웃박스 INSERT
  Z->>D: binlog 폴링 (50ms)
  Z->>K: product.changed 발행 (키 = 상품 ID)
  K->>S: 변경 이벤트 수신 (상품 ID, 버전)
  S->>S: Redis 버전 비교 갱신 및 로컬 캐시 교체
```

## 결과

### 1. 캐시 계층별 처리량과 지연 (읽기 트랜잭션 켠 초기 기준선)

환경: Azure VM 3대 분리(부하·앱·DB 각 `Standard_D2as_v6`, 2 vCPU · 8GB, 앱 컨테이너 1코어), 상품 100만 개, 워밍업 2분 뒤 단계당 3분 측정, 3회 반복 중앙값.

| 구성 | P99 50ms 이하 최대 처리량 | 초당 1,000건 P99 | 초당 2,000건 P99 | 초당 4,000건 실제 처리량 | 초당 4,000건 P50 | 초당 4,000건 P99 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| DB 단독 (`none`) | 초당 1,000건 | 7.4ms | 92.4ms | 초당 2,231건 | 894.1ms | 1,076.7ms |
| Redis 캐시 (`redis`) | 초당 2,000건 | 7.3ms | 7.5ms | 초당 3,992건 | 18.2ms | 141.0ms |
| 로컬 캐시 + Redis (`local-redis`, TTL 30초) | 초당 4,000건 이상 | 7.2ms | 7.4ms | 초당 3,996건 | 0.9ms | 33.1ms |

### 2. 읽기 트랜잭션 제거와 로컬 TTL 5초 보강 측정

환경: Azure VM 3대 분리(각 `Standard_D2as_v6`), 3회 반복 측정. 회차별 실측값과 중앙값을 함께 적는다.

| 비교 항목 | 변경 전 | 변경 후 (회차별 실측값) | 비고 |
| --- | --- | --- | --- |
| 조회 1건당 MySQL 실행 문장 수 | 6.00개 | 1.00개 | 읽기 전용 트랜잭션 제거 |
| DB 단독, 초당 2,000건 P99 | 97.3ms (3회 중앙값) | 3.0 · 2.8 · 3.7ms | 앱 CPU 86% → 47~48% |
| DB 단독, 초당 4,000건 처리량 / P99 | 초당 2,218건 / 1,099.5ms | 초당 3,739 · 3,774 · 3,824건 / 779.3 · 794.9 · 775.3ms | 앱 CPU 99% 포화 |
| 로컬 캐시 + DB (TTL 5초), 초당 4,000건 P99 | 779.3ms (DB 단독 중앙값) | 32.7 · 29.0 · 33.7ms | DB 도달 비율 46.3~46.4%, DB VM CPU 18% |
| 로컬 캐시 + Redis (TTL 5초), 초당 4,000건 P99 | 779.3ms (DB 단독 중앙값) | 51.9 · 41.4 · 53.2ms (GC 로그 재측정: 47.5 · 29.9 · 35.7ms) | DB 도달 비율 11.1%, DB VM CPU 6~7% |

### 3. 가격 변경 전파 지연과 Redis 정지 격리

가격 전파는 상품 앱 3개에 초당 300건 조회와 초당 100건 가격 변경을 60초 동안 함께 걸어 3개 인스턴스 모두에 새 버전이 보이기까지의 시간을 쟀다. 모든 구성에서 새 버전을 본 뒤 옛 버전이 다시 보인 역전 응답은 0건이었다.

| 측정 항목 | 환경 · 횟수 | 기준 방식 | 해결 방식 |
| --- | --- | --- | --- |
| 전 서버 가격 반영 P99 (로컬) | 맥북 3인스턴스, 3회 중앙값 | 29,330ms (만료 30초 의존) | 528ms (Kafka 교체) → 144ms (`poll.interval.ms=50`) |
| 전 서버 가격 반영 P99 (Azure) | 앱 VM `Standard_D4as_v6` 3인스턴스, 3회 | 중앙값 28,642ms (회차별 28,642 · 26,712 · 29,493ms) | TTL 5초: 중앙값 4,525ms / Kafka 교체: 중앙값 636ms / 폴링 50ms: 중앙값 267ms (회차별 327 · 192 · 267ms) |
| Redis 30초 정지 중 P99 · 최저 처리량 (Azure 3회) | 초당 2,800건 부하, 3회 회차별 | 서킷 없음: 구간 최대 P99 3,430.7 · 3,443.8 · 3,106.3ms, 최저 처리량 초당 1,373 · 1,414 · 1,400건 | 서킷 켬: 서킷 오픈 구간(70~90초) P99 18.6·7.2ms, 10.2·6.9ms, 218.6·6.8ms (재기동 구간 포함 최대 630.8~750.8ms), 최저 처리량 초당 2,546 · 2,464 · 2,560건 |
| Redis 30초 정지 중 P99 · 처리량 (Azure 초기 1회) | 초당 2,800건 부하, 각 1회 | 서킷 없음: 구간 최대 P99 2,926.2ms, 최저 처리량 초당 1,616건 | 서킷 켬: 서킷 오픈 두 구간 P99 14.1ms · 8.6ms, 처리량 초당 2,800건 유지 |

### 더 해 본 것: 전시 조회 모델과 캐시 동시 만료

- 전시 조회 모델: 상품·혜택·재고 세 원본을 조회 시점에 합치는 대신, CDC 이벤트로 Redis 해시에 미리 합쳐 두는 전용 조회 모델을 비교했다. 로컬 3회 중앙값 기준 초당 MySQL 문장 수가 6,138개에서 2,419~2,500개로 줄었고(Azure 데우기 후 재측정 4,352~4,353개 → 2,036~2,160개, 조회 P99 20.1~32.4ms → 7.9~11.1ms), 원본 변경 반영 P99는 66ms(Azure 문서 보유분 61~72ms)였다.
- 캐시 동시 만료(Stampede): 기획전 상품 1만 개가 60초 뒤에 한꺼번에 만료되는 조건에서 TTL에 0~50% 무작위 편차(지터)를 더하자, 만료 구간 초당 MySQL 문장 수 최고치가 Redis 단독 구성(트랜잭션 읽기, 3회)에서 1,771~1,810개에서 1,125~1,269개로, 로컬+Redis 구성(트랜잭션 제거, 3회)에서 332~389개에서 200~222개로 낮아졌다. 단건 조회가 1ms 안팎으로 빨라 Redis 미스 락 대기 횟수는 회당 2~15번에 그쳤다.

![캐시 동시 만료 시 로컬+Redis 구성별 초당 MySQL 문장 수](images/stampede-local-redis-mysql-qps-rep1.png)

Redis 단독 구성(트랜잭션 읽기)의 동시 만료 비교 그래프는 [`stampede-mysql-qps-rep1.png`](images/stampede-mysql-qps-rep1.png)에 있다.

## 핵심 코드

- [`NoTxDbProductReader.java`](code/NoTxDbProductReader.java): Spring Data 저장소의 읽기 전용 트랜잭션을 거치지 않고 `EntityManager.find`로 직접 조회해 요청당 MySQL 문장을 6개에서 1개로 줄인다.
- [`LocalRedisProductReader.java`](code/LocalRedisProductReader.java): Caffeine 로컬 캐시에서 먼저 읽고 동시 미스 요청을 하나로 합치며, 변경 이벤트 수신 시 Redis 버전을 확인해 로컬 캐시를 교체(`replaceLocal`)한다.
- [`RedisProductReader.java`](code/RedisProductReader.java): 로컬 캐시 미스 시 서킷 브레이커를 거쳐 Redis를 읽고, 장애 시 DB로 우회하며 버전 비교 쓰기로 캐시를 채운다.
- [`VersionedRedisWriter.java`](code/VersionedRedisWriter.java): Redis에 저장된 JSON의 `version`보다 새 버전이 클 때만 `SET`하는 Lua 스크립트를 실행해 늦은 조회의 옛 값 덮어쓰기를 막는다.
- [`RedisCircuit.java`](code/RedisCircuit.java): 최근 100건 기준 실패율 50% 이상일 때 5초 동안 서킷을 열어 Redis 타임아웃 전파를 차단한다.
- [`ProductRefreshConfiguration.java`](code/ProductRefreshConfiguration.java): 캐시·전파·발행 플래그 조합의 유효성을 검증하고 Kafka 기반 Redis 갱신 소비자와 인스턴스별 로컬 동기화 리스너를 등록한다.

`VersionedRedisWriter.java`의 버전 비교 Lua 스크립트는 기존 캐시 값의 버전을 파싱해 같거나 낮은 버전 쓰기를 원자적으로 거절한다.

```java
static final String SCRIPT = """
        local current = redis.call('GET', KEYS[1])
        if current and current ~= '\\0' then
          local ok, decoded = pcall(cjson.decode, current)
          if ok and type(decoded) == 'table' and tonumber(decoded.version) and tonumber(decoded.version) >= tonumber(ARGV[2]) then
            return 0
          end
        end
        redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
        return 1
        """;
```

`LocalRedisProductReader.java`는 변경 이벤트를 받았을 때 Redis에 이미 새 버전 이상이 올라와 있으면 로컬 캐시를 교체하고, 아직 옛 버전이면 무효화해 역전을 막는다.

```java
@Override
public void replaceLocal(Long id, long version) {
    byte[] value = redis.peekEncoded(id);
    if (value != null) {
        try {
            Optional<ProductResponse> product = codec.decode(value);
            if (product.map(ProductResponse::version).orElse(0L) >= version) {
                local.put(id, product);
                return;
            }
        } catch (RuntimeException e) {
            // 풀 수 없는 값이면 지우는 것으로 대신한다.
        }
    }
    local.invalidate(id);
}
```

## 테스트 시나리오

| 시나리오 이름 (`@DisplayName`) | 검증 내용 | 파일 링크 |
| --- | --- | --- |
| `0016 로컬에 있으면 Redis를 읽지 않는다` | 로컬 캐시 적중 시 Redis 조회와 히카리 커넥션 획득이 0회인지 확인 | [`LocalProductScenariosTest.java`](tests/LocalProductScenariosTest.java) |
| `0016 같은 상품을 동시에 조회하면 아래 단계에는 한 번만 묻는다` | 가상 스레드 50개가 동시에 같은 상품을 조회할 때 Redis 미스가 1회만 증가하는지 확인 | [`LocalProductScenariosTest.java`](tests/LocalProductScenariosTest.java) |
| `0016 30초가 지나면 로컬 값이 만료된다` | 가짜 시계(`FakeTicker`)로 31초를 진행시킨 뒤 새 가격이 반환되는지 확인 | [`LocalProductScenariosTest.java`](tests/LocalProductScenariosTest.java) |
| `0026 이벤트가 오면 Redis에 새 값이 들어간다` | 상품 수정 후 아웃박스 페이로드가 도착하면 Redis 캐시가 버전 2·새 가격으로 갱신되는지 확인 | [`KafkaRefreshScenariosTest.java`](tests/KafkaRefreshScenariosTest.java) |
| `0026 조회 경로도 버전 비교로 채워 옛 값이 새 값을 덮지 않는다` | Redis에 버전 5가 있을 때 버전 1 쓰기가 거절되고 버전 5가 유지되는지 확인 | [`KafkaRefreshScenariosTest.java`](tests/KafkaRefreshScenariosTest.java) |
| `0026 DB에 아직 새 버전이 없으면 다시 하고 끝내 DLT로 보낸다` | DB 버전보다 높은 이벤트 수신 시 재시도 후 실패 메시지 격리 토픽(DLT, Dead Letter Topic)으로 이동하는지 확인 | [`KafkaRefreshScenariosTest.java`](tests/KafkaRefreshScenariosTest.java) |
| `같은 상품에 수정 두 건이 겹쳐도 Redis와 DB 값이 같다` | 프록시로 읽기 직후 스레드를 멈춰 동시 수정 경합을 재현하고, 늦은 수정이 409로 거절돼 DB·Redis가 모두 v2(3,000원)로 일치하는지 확인 | [`ConcurrentUpdateRaceTest.java`](tests/ConcurrentUpdateRaceTest.java) |
| `0027 Redis가 멈추면 서킷이 열려 바로 DB로 가고, 돌아오면 닫힌다` | Redis 컨테이너 일시 정지(`pause`) 시 서킷이 `OPEN`으로 바뀌어 100ms 안에 DB 응답을 주고, 복구 뒤 `CLOSED`로 돌아오는지 확인 | [`RedisCircuitScenariosTest.java`](tests/RedisCircuitScenariosTest.java) |

핵심 명세 시나리오(Gherkin)는 다음과 같다.

```gherkin
# language: ko
기능: 상품 조회 캐시와 변경 반영 및 장애 완화

  시나리오: 같은 상품을 동시에 조회하면 아래 단계에는 한 번만 묻는다
    조건 로컬 캐시와 Redis가 비어 있다
    만약 상품 1번을 동시에 50번 조회한다
    그러면 50개 응답이 모두 200이다
    그리고 Redis 조회 실패(miss) 지표는 1만 늘어난다

  시나리오: 조회 경로가 늦게 채워도 새 값이 남는다
    조건 조회 요청이 DB에서 상품 1번 버전 1을 읽은 뒤 Redis에 쓰기 전에 멈춰 있다
    그리고 소비자가 버전 2를 Redis에 썼다
    만약 멈춰 있던 조회 요청이 버전 1을 Redis에 쓴다
    그러면 Redis의 값은 버전 2 그대로다

  시나리오: Redis가 계속 실패하면 서킷이 열리고 바로 DB로 간다
    조건 플래그 lab.t1.redis-circuit 값이 on이다
    그리고 Redis가 멈춰 있다
    만약 서로 다른 상품을 200번 조회한다
    그러면 응답은 모두 200 또는 404다
    그리고 서킷 상태는 열림이다
    그리고 서킷이 열린 뒤의 조회는 Redis 시간 제한을 기다리지 않는다
```

## 한계와 남은 문제

- 본 측정의 최대 부하 단계를 초당 4,000건까지만 두어 로컬 캐시 + Redis 구성의 정확한 상한은 확정하지 못했다(별도 1회 탐색에서는 초당 4,000~4,500건 사이에서 P99 50ms를 넘겼다).
- 가격 전파 지연과 Redis 정지 실험은 읽기 전용 트랜잭션을 제거하기 전 구성(앱 VM 4 vCPU)에서 측정했으며, 읽기 트랜잭션 제거·로컬 TTL 5초·버전 비교 쓰기를 모두 합친 단일 구성의 전파 지연은 별도로 재측정하지 않았다.
- 컨테이너 CPU 1개 환경에서 JVM 기본값인 Serial 가비지 컬렉션(GC, Garbage Collection)이 선택돼 old GC가 발생하는 초마다 1초 구간 P99가 약 100ms로 튀는 현상이 남았다.
