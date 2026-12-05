package lab.commerce.productmeta;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import lab.commerce.productmeta.product.ProductRequest;
import lab.commerce.productmeta.product.ProductService;
import lab.commerce.productmeta.product.event.OutboxRelay;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.JsonNode;
import static org.assertj.core.api.Assertions.assertThat;

// 아웃박스 시나리오. 릴레이를 1시간 주기로 둬서 멈춰 두고, 필요할 때 직접 한 번 돌린다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"lab.t4.publish=outbox", "lab.t4.relay-delay-ms=3600000"})
class OutboxScenariosTest extends ApiTestSupport {
    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) { KafkaTestSupport.properties(registry); }

    @Autowired OutboxRelay relay;
    @Autowired ProductService service;
    @Autowired PlatformTransactionManager transactionManager;

    @BeforeEach void clean() { jdbc.update("DELETE FROM product"); jdbc.update("DELETE FROM outbox"); }

    Map<String, Object> product(long price) {
        return Map.of("name", "기본 티셔츠", "brand", "무밍", "price", price, "status", "ON_SALE", "description", "설명");
    }

    long createAndChange(long price) throws Exception {
        long id = post("/products", product(10000)).id();
        assertThat(request("PUT", "/products/" + id, product(price), null).status()).isEqualTo(200);
        return id;
    }

    @Test @DisplayName("0022 아웃박스는 상품 변경과 함께 커밋된다")
    void outboxRowInSameTransaction() throws Exception {
        long id = createAndChange(8000);
        List<Map<String, Object>> rows = jdbc.queryForList("SELECT aggregate_id, payload, sent_at FROM outbox");
        assertThat(rows).hasSize(1);
        assertThat(((Number) rows.get(0).get("aggregate_id")).longValue()).isEqualTo(id);
        assertThat(rows.get(0).get("sent_at")).isNull();
        JsonNode payload = json.readTree(rows.get(0).get("payload").toString());
        assertThat(payload.path("productId").asLong()).isEqualTo(id);
        assertThat(payload.path("version").asLong()).isEqualTo(2);
        assertThat(payload.path("price").asLong()).isEqualTo(8000);
    }

    @Test @DisplayName("0022 상품 변경이 실패하면 아웃박스에도 남지 않는다")
    void missingProductLeavesNoRow() throws Exception {
        error(request("PUT", "/products/999", product(8000), null), 404, "PRODUCT_NOT_FOUND");
        assertThat(count("outbox")).isZero();
    }

    @Test @DisplayName("0022 롤백된 트랜잭션은 아웃박스 행도 남기지 않는다")
    void rollbackLeavesNoRow() throws Exception {
        long id = post("/products", product(10000)).id();
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            service.update(id, new ProductRequest("수정한 상품", "무밍", 8000L, "ON_SALE", "설명"));
            status.setRollbackOnly();
        });
        assertThat(count("outbox")).isZero();
    }

    @Test @DisplayName("0022 릴레이가 안 보낸 행을 보내고 보낸 시각을 남긴다")
    void relaySendsPendingRows() throws Exception {
        long first = createAndChange(8000), second = createAndChange(7000), third = createAndChange(6000);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE sent_at IS NULL", Long.class)).isEqualTo(3);
        assertThat(relay.relayOnce()).isEqualTo(3);
        for (long id : new long[] {first, second, third}) {
            List<JsonNode> events = KafkaTestSupport.events(Long.toString(id), 1, Duration.ofSeconds(30));
            assertThat(events).hasSize(1);
            assertThat(events.get(0).path("version").asLong()).isEqualTo(2);
        }
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE sent_at IS NOT NULL", Long.class)).isEqualTo(3);
        assertThat(relay.relayOnce()).isZero();
    }

    @Test @DisplayName("보낸 지 1시간이 지난 행만 지운다")
    void cleanupDeletesOldSentRows() throws Exception {
        createAndChange(8000);
        createAndChange(7000);
        relay.relayOnce();
        jdbc.update("UPDATE outbox SET sent_at = NOW(6) - INTERVAL 2 HOUR ORDER BY id LIMIT 1");
        relay.cleanup();
        assertThat(count("outbox")).isEqualTo(1);
    }
}
