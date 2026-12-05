package lab.commerce.order;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import lab.commerce.order.contention.ContentionRedis;
import okhttp3.mockwebserver.RecordedRequest;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import static org.assertj.core.api.Assertions.assertThat;

// redis 단계: 기존 시나리오를 그대로 돌리고, Redis 키·되돌림·Redis 장애를 더 확인한다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"lab.t2.contention=redis",
        "spring.jpa.properties.hibernate.session_factory.statement_inspector=lab.commerce.order.RedisOrderScenariosTest$FailingInsertInspector"})
class RedisOrderScenariosTest extends OrderScenariosTest {
    // 발급 행 INSERT를 실패시킨다. DB 트리거는 MySQL 바이너리 로그 설정 때문에 일반 계정이 만들 수 없다.
    public static class FailingInsertInspector implements StatementInspector {
        static volatile boolean failCouponIssueInsert;

        @Override
        public String inspect(String sql) {
            if (failCouponIssueInsert && sql.toLowerCase().startsWith("insert into coupon_issue")) {
                throw new IllegalStateException("테스트: 발급 행 INSERT 실패");
            }
            return sql;
        }
    }

    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) { RedisTestSupport.properties(registry); }

    @Autowired @Qualifier("contentionRedisTemplate") StringRedisTemplate redis;
    @Autowired MeterRegistry metrics;

    @BeforeEach void flushRedis() {
        Set<String> keys = redis.keys("t2:*");
        if (keys != null && !keys.isEmpty()) { redis.delete(keys); }
    }
    @AfterEach void restoreInsert() { FailingInsertInspector.failCouponIssueInsert = false; }

    // 기존 시나리오가 DB 값을 직접 바꾸므로 Redis 남은 수량도 맞춘다.
    @Override
    void issuedCount(long id, int issued) {
        super.issuedCount(id, issued);
        int total = jdbc.queryForObject("SELECT total_quantity FROM coupon WHERE id = ?", Integer.class, id);
        redis.opsForValue().set(ContentionRedis.couponRemainingKey(id), String.valueOf(total - issued));
    }
    String remaining(long couponId) { return redis.opsForValue().get(ContentionRedis.couponRemainingKey(couponId)); }
    String stockInRedis() { return redis.opsForValue().get(ContentionRedis.stockKey(1L)); }
    double compensations(String resource) {
        return metrics.get("lab.t2.redis.compensations").tag("resource", resource).counter().count();
    }
    // Redis 컨테이너를 멈추고 action을 실행한 뒤, 컨테이너와 기존 Lettuce 연결이 복구될 때까지 기다린다.
    void whileRedisPaused(ThrowingRunnable action) throws Exception {
        var container = RedisTestSupport.REDIS;
        var docker = container.getDockerClient();
        docker.pauseContainerCmd(container.getContainerId()).exec();
        try {
            action.run();
        } finally {
            docker.unpauseContainerCmd(container.getContainerId()).exec();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (true) {
                try (var connection = redis.getConnectionFactory().getConnection()) {
                    connection.ping();
                    break;
                } catch (RuntimeException e) {
                    if (System.nanoTime() >= deadline) { throw e; }
                    Thread.sleep(50);
                }
            }
        }
    }
    interface ThrowingRunnable { void run() throws Exception; }

    @Test @DisplayName("0017 쿠폰을 만들면 Redis에 남은 수량이 들어간다")
    void couponSeeded() throws Exception {
        long id = coupon(100, 3000).id();
        assertThat(remaining(id)).isEqualTo("100");
    }
    @Test @DisplayName("0017 발급하면 Redis 남은 수량이 줄고 사용자 집합에 들어간다")
    void issueUpdatesRedis() throws Exception {
        long id = coupon(100, 3000).id();
        assertThat(issue(id, 7L).status()).isEqualTo(201);
        assertThat(remaining(id)).isEqualTo("99");
        assertThat(redis.opsForSet().isMember(ContentionRedis.couponUsersKey(id), "7")).isTrue();
    }
    @Test @DisplayName("0018 재고를 설정하면 Redis 재고가 맞춰진다")
    void stockSeeded() throws Exception {
        stock(20);
        assertThat(stockInRedis()).isEqualTo("20");
        stock(5);
        assertThat(stockInRedis()).isEqualTo("5");
    }
    @Test @DisplayName("0017 Redis를 통과했지만 DB 쓰기가 실패하면 Redis를 되돌린다")
    void couponCompensation() throws Exception {
        long id = coupon(100, 3000).id();
        double before = compensations("coupon");
        FailingInsertInspector.failCouponIssueInsert = true;
        Result result = issue(id, 7L);
        FailingInsertInspector.failCouponIssueInsert = false;
        assertThat(result.status()).isEqualTo(500);
        assertThat(remaining(id)).isEqualTo("100");
        assertThat(redis.opsForSet().isMember(ContentionRedis.couponUsersKey(id), "7")).isFalse();
        assertThat(count("coupon_issue")).isZero();
        assertThat(compensations("coupon") - before).isEqualTo(1);
        assertThat(issue(id, 7L).status()).isEqualTo(201);
    }
    @Test @DisplayName("0018 결제가 거절되면 Redis 재고도 돌아온다")
    void stockCompensation() throws Exception {
        stock(20); product("ON_SALE");
        double before = compensations("stock");
        PG.enqueue(response(402, "{\"code\":\"PAYMENT_DECLINED\"}"));
        error(order(null, 7, 1), 409, "PAYMENT_DECLINED");
        assertThat(stockInRedis()).isEqualTo("20");
        assertThat(quantity()).isEqualTo(20);
        assertThat(compensations("stock") - before).isEqualTo(1);
    }
    @Test @DisplayName("0018 재고가 모자라 Redis에서 거절되면 DB와 PG를 건드리지 않는다")
    void stockRejectedByRedis() throws Exception {
        stock(2); product("ON_SALE");
        error(order(null, 7, 3), 409, "OUT_OF_STOCK");
        assertThat(stockInRedis()).isEqualTo("2");
        assertThat(quantity()).isEqualTo(2);
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0017 Redis가 응답하지 않으면 DB로 넘어가지 않고 거절한다")
    void couponRedisStopped() throws Exception {
        long id = coupon(100, 3000).id();
        whileRedisPaused(() -> error(issue(id, 7L), 503, "CONTENTION_BACKEND_UNAVAILABLE"));
        assertThat(count("coupon_issue")).isZero();
        assertThat(get("/coupons/" + id).body().path("issuedCount").asInt()).isZero();
    }
    @Test @DisplayName("0018 Redis가 응답하지 않으면 주문을 거절하고 PG를 부르지 않는다")
    void orderRedisStopped() throws Exception {
        stock(10); product("ON_SALE");
        whileRedisPaused(() -> error(order(null, 7, 1), 503, "CONTENTION_BACKEND_UNAVAILABLE"));
        assertThat(quantity()).isEqualTo(10);
        assertThat(count("orders")).isZero();
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0017 Redis 키가 사라졌고 쿠폰이 DB에 있으면 503으로 응답한다")
    void couponKeyMissing() throws Exception {
        long id = coupon(100, 3000).id();
        flushRedis();
        error(issue(id, 7L), 503, "CONTENTION_BACKEND_UNAVAILABLE");
        assertThat(count("coupon_issue")).isZero();
    }
    @Test @DisplayName("0018 Redis 키가 사라졌고 재고가 DB에 있으면 503으로 응답한다")
    void stockKeyMissing() throws Exception {
        stock(10); product("ON_SALE");
        flushRedis();
        error(order(null, 7, 1), 503, "CONTENTION_BACKEND_UNAVAILABLE");
        assertThat(quantity()).isEqualTo(10);
    }
}
