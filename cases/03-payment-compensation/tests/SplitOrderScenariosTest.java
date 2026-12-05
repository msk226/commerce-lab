package lab.commerce.order;

import java.util.concurrent.TimeUnit;
import okhttp3.mockwebserver.*;
import org.junit.jupiter.api.*;
import org.springframework.boot.test.context.SpringBootTest;
import static org.assertj.core.api.Assertions.assertThat;

// 기존 주문 시나리오를 split 흐름으로 반복하고, 분리 흐름 시나리오를 더한다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"lab.t2.contention=conditional", "lab.t3.payment-flow=split"})
class SplitOrderScenariosTest extends OrderScenariosTest {
    @Test @DisplayName("0019 결제가 승인되면 PAID다")
    void approved() throws Exception {
        stock(20); product("ON_SALE", 10000); approve();
        Result result = order(null, 7, 1);
        assertThat(result.status()).isEqualTo(201);
        assertThat(result.body().path("status").asText()).isEqualTo("PAID");
        assertThat(result.body().path("paymentId").asLong()).isEqualTo(42);
        assertThat(quantity()).isEqualTo(19);
        assertThat(PG.takeRequest(1, TimeUnit.SECONDS).getPath()).isEqualTo("/payments");
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0019 같은 주문의 기존 결제(200)도 승인으로 본다")
    void existingPayment() throws Exception {
        stock(20); product("ON_SALE", 10000); PG.enqueue(response(200, "{\"id\":42}"));
        Result result = order(null, 7, 1);
        assertThat(result.status()).isEqualTo(201);
        assertThat(result.body().path("status").asText()).isEqualTo("PAID");
    }
    @Test @DisplayName("0019 결제가 거절되면 FAILED이고 재고와 쿠폰이 돌아온다")
    void declined() throws Exception {
        long issue = issued(3000); stock(20); product("ON_SALE", 10000); PG.enqueue(response(402, "{\"code\":\"PAYMENT_DECLINED\"}"));
        error(order(issue, 7, 1), 409, "PAYMENT_DECLINED");
        long id = jdbc.queryForObject("SELECT id FROM orders", Long.class);
        assertThat(status(id)).isEqualTo("FAILED");
        assertThat(request("GET", "/orders/" + id, null, 7L).body().path("status").asText()).isEqualTo("FAILED");
        assertThat(quantity()).isEqualTo(20);
        assertThat(used(issue)).isFalse();
    }
    @Test @DisplayName("0019 결제 응답이 사라지면 PENDING으로 두고 202로 응답한다")
    void lostResponse() throws Exception {
        stock(20); product("ON_SALE", 10000); PG.enqueue(response(503, "{\"code\":\"RESPONSE_LOST\"}"));
        Result result = order(null, 7, 1);
        assertThat(result.status()).isEqualTo(202);
        assertThat(result.body().path("status").asText()).isEqualTo("PENDING");
        assertThat(status(result.id())).isEqualTo("PENDING");
        assertThat(quantity()).isEqualTo(19);
    }
    @Test @DisplayName("0019 PG가 승인 전에 실패해도 PENDING으로 두고 202로 응답한다")
    void unavailable() throws Exception {
        stock(20); product("ON_SALE", 10000); PG.enqueue(response(503, "{\"code\":\"PG_UNAVAILABLE\"}"));
        Result result = order(null, 7, 1);
        assertThat(result.status()).isEqualTo(202);
        assertThat(result.body().path("status").asText()).isEqualTo("PENDING");
    }
    @Test @DisplayName("0019 PG가 응답하지 않으면 PENDING으로 두고 202로 응답한다")
    void timeout() throws Exception {
        stock(20); product("ON_SALE", 10000); PG.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        Result result = order(null, 7, 1);
        assertThat(result.status()).isEqualTo(202);
        assertThat(status(result.id())).isEqualTo("PENDING");
    }
    @Test @DisplayName("0019 void된 주문 ID라는 응답(409)도 PENDING으로 둔다")
    void voided() throws Exception {
        stock(20); product("ON_SALE", 10000); PG.enqueue(response(409, "{\"code\":\"PAYMENT_VOIDED\"}"));
        Result result = order(null, 7, 1);
        assertThat(result.status()).isEqualTo(202);
        assertThat(status(result.id())).isEqualTo("PENDING");
    }
    @Test @DisplayName("0019 재고가 없으면 주문을 만들지 않고 PG에 가지 않는다")
    void soldOutNoPayment() throws Exception {
        stock(0); product("ON_SALE", 10000);
        error(order(null, 7, 1), 409, "OUT_OF_STOCK");
        assertThat(count("orders")).isZero();
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
}
