package lab.commerce.order;

import java.time.*;
import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import lab.commerce.order.recovery.PendingOrderRecovery;
import static org.assertj.core.api.Assertions.assertThat;

// 기존 주문 시나리오를 split-recover 흐름으로 반복하고, 복구 시나리오를 더한다.
// 복구 작업은 메서드를 직접 부르고, 시간 기준은 고정한 Clock으로 넘긴다. 백그라운드 주기는 꺼 둔다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"lab.t2.contention=conditional", "lab.t3.payment-flow=split-recover", "lab.t3.recovery-interval-ms=3600000"})
class RecoveryScenariosTest extends OrderScenariosTest {
    static final Clock CLOCK = Clock.fixed(Instant.parse("2026-10-29T03:00:00Z"), ZoneId.systemDefault());
    @TestConfiguration static class Config {
        @Bean Clock clock() { return CLOCK; }
    }
    @Autowired PendingOrderRecovery recovery;

    // 주문 100번: 사용자 7번, 상품 1번 1개, PENDING, 만든 지 ageSeconds초
    void pending(long id, long user, long ageSeconds) {
        LocalDateTime created = LocalDateTime.now(CLOCK).minusSeconds(ageSeconds);
        jdbc.update("INSERT INTO orders (id, user_id, product_id, quantity, unit_price, discount_amount, payment_amount, status, created_at, updated_at) "
                + "VALUES (?, ?, 1, 1, 10000, 0, 10000, 'PENDING', ?, ?)", id, user, created, created);
    }

    @Test @DisplayName("0020 PG가 승인했던 주문은 PAID가 된다")
    void approvedBefore() throws Exception {
        stock(20); pending(100, 7, 31);
        PG.enqueue(response(409, "{\"code\":\"PAYMENT_ALREADY_APPROVED\",\"id\":900,\"status\":\"APPROVED\"}"));
        assertThat(recovery.recoverOnce()).isEqualTo(1);
        assertThat(status(100)).isEqualTo("PAID");
        assertThat(jdbc.queryForObject("SELECT payment_id FROM orders WHERE id = 100", Long.class)).isEqualTo(900);
        assertThat(quantity()).isEqualTo(20);
        RecordedRequest sent = PG.takeRequest(1, TimeUnit.SECONDS);
        assertThat(sent.getPath()).isEqualTo("/payments/void");
        assertThat(json.readTree(sent.getBody().readUtf8()).path("orderId").asLong()).isEqualTo(100);
    }
    @Test @DisplayName("0020 PG에 결제가 없는 주문은 FAILED가 되고 재고가 돌아온다")
    void noPayment() throws Exception {
        stock(20); pending(100, 7, 31);
        PG.enqueue(response(200, "{\"id\":901,\"status\":\"VOIDED\"}"));
        assertThat(recovery.recoverOnce()).isEqualTo(1);
        assertThat(status(100)).isEqualTo("FAILED");
        assertThat(quantity()).isEqualTo(21);
    }
    @Test @DisplayName("0020 FAILED가 되면 쿠폰도 돌아온다")
    void couponReturned() throws Exception {
        long issue = issued(3000); stock(20); pending(100, 7, 31);
        jdbc.update("UPDATE orders SET coupon_issue_id = ? WHERE id = 100", issue);
        jdbc.update("UPDATE coupon_issue SET used_at = NOW(6) WHERE id = ?", issue);
        PG.enqueue(response(200, "{\"id\":901,\"status\":\"VOIDED\"}"));
        recovery.recoverOnce();
        assertThat(used(issue)).isFalse();
    }
    @Test @DisplayName("0020 PG가 응답하지 않으면 그대로 두고 주기를 끝낸다")
    void pgDown() throws Exception {
        stock(20); pending(100, 7, 31); pending(102, 7, 32);
        PG.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        assertThat(recovery.recoverOnce()).isZero();
        assertThat(status(100)).isEqualTo("PENDING");
        assertThat(status(102)).isEqualTo("PENDING");
        // 첫 시간 초과에서 주기를 끝내므로 PG 요청은 한 번뿐이다
        assertThat(PG.takeRequest(1, TimeUnit.SECONDS)).isNotNull();
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0020 만든 지 30초가 안 된 주문은 건드리지 않는다")
    void tooYoung() throws Exception {
        stock(20); pending(101, 8, 10);
        assertThat(recovery.recoverOnce()).isZero();
        assertThat(status(101)).isEqualTo("PENDING");
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0020 한 주기에 여러 건을 한 건씩 정리한다")
    void severalInOneCycle() throws Exception {
        stock(20); pending(100, 7, 40); pending(102, 7, 50); pending(103, 7, 5);
        PG.enqueue(response(200, "{\"id\":901,\"status\":\"VOIDED\"}"));
        PG.enqueue(response(409, "{\"code\":\"PAYMENT_ALREADY_APPROVED\",\"id\":902}"));
        assertThat(recovery.recoverOnce()).isEqualTo(2);
        assertThat(status(100)).isEqualTo("FAILED");
        assertThat(status(102)).isEqualTo("PAID");
        assertThat(status(103)).isEqualTo("PENDING");
    }
}
