package lab.commerce.fakepg;

import java.util.Map;
import org.junit.jupiter.api.*;
import org.springframework.boot.test.context.SpringBootTest;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "fake-pg.drop-rate=1.0")
class LostResponsePaymentTest extends ApiTestSupport {
    @Test @DisplayName("0021 응답 유실은 승인을 남긴다")
    void lostResponse() throws Exception {
        jdbc.update("DELETE FROM payment");
        error(post("/payments", Map.of("orderId", 3, "amount", 38000)), 503, "RESPONSE_LOST");
        assertThat(jdbc.queryForObject("SELECT status FROM payment WHERE order_id = 3", String.class)).isEqualTo("APPROVED");
        // 이미 승인이 있으면 같은 요청은 유실 없이 기존 결제를 돌려준다
        assertThat(post("/payments", Map.of("orderId", 3, "amount", 38000)).status()).isEqualTo(200);
    }
}
