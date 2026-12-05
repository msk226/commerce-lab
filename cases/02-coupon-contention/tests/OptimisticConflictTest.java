package lab.commerce.order;

import io.micrometer.core.instrument.MeterRegistry;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.hibernate.resource.jdbc.spi.StatementInspector;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import static org.assertj.core.api.Assertions.assertThat;

// 낙관적 락 충돌을 일부러 만든다. 중복 확인 SELECT가 나갈 때 다른 연결에서 version을 올리면
// 쿠폰을 읽은 뒤 UPDATE 전에 값이 바뀐 것과 같다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"lab.t2.contention=optimistic",
        "spring.jpa.properties.hibernate.session_factory.statement_inspector=lab.commerce.order.OptimisticConflictTest$VersionBumpInspector"})
class OptimisticConflictTest extends ApiTestSupport {
    public static class VersionBumpInspector implements StatementInspector {
        static volatile Runnable hook;

        @Override
        public String inspect(String sql) {
            Runnable current = hook;
            String lower = sql.toLowerCase();
            if (current != null && lower.startsWith("select") && lower.contains("from coupon_issue")) { current.run(); }
            return sql;
        }
    }

    @Autowired MeterRegistry metrics;
    JdbcTemplate other;

    @BeforeEach void clean() {
        jdbc.update("DELETE FROM coupon_issue"); jdbc.update("DELETE FROM coupon");
        other = new JdbcTemplate(new DriverManagerDataSource(MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword()));
    }
    @AfterEach void restore() { VersionBumpInspector.hook = null; }

    long coupon() throws Exception {
        return post("/coupons", Map.of("name", "첫 구매 3천원", "discountAmount", 3000, "totalQuantity", 100)).id();
    }
    double retries() { return metrics.get("lab.t2.retries").tag("resource", "coupon").counter().count(); }
    Result issue(long id) throws Exception { return request("POST", "/coupons/" + id + "/issue", null, 7L); }

    @Test @DisplayName("0017 낙관적 락 재시도를 다 쓰면 503으로 응답한다")
    void retryExhausted() throws Exception {
        long id = coupon();
        double before = retries();
        VersionBumpInspector.hook = () -> other.update("UPDATE coupon SET version = version + 1 WHERE id = ?", id);
        error(issue(id), 503, "CONFLICT_RETRY_EXHAUSTED");
        VersionBumpInspector.hook = null;
        assertThat(count("coupon_issue")).isZero();
        assertThat(retries() - before).isEqualTo(9);
    }
    @Test @DisplayName("0017 충돌이 한 번이면 다시 시도해 발급한다")
    void retrySucceeds() throws Exception {
        long id = coupon();
        double before = retries();
        AtomicInteger bumps = new AtomicInteger();
        VersionBumpInspector.hook = () -> { if (bumps.getAndIncrement() == 0) { other.update("UPDATE coupon SET version = version + 1 WHERE id = ?", id); } };
        assertThat(issue(id).status()).isEqualTo(201);
        VersionBumpInspector.hook = null;
        assertThat(count("coupon_issue")).isEqualTo(1);
        assertThat(retries() - before).isEqualTo(1);
    }
}
