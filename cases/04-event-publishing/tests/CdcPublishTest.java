package lab.commerce.productmeta;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import io.micrometer.core.instrument.MeterRegistry;
import lab.commerce.productmeta.product.event.OutboxProductEventPublisher;
import lab.commerce.productmeta.product.event.OutboxRelay;
import lab.commerce.productmeta.product.event.ProductEventPublisher;
import static org.assertj.core.api.Assertions.assertThat;

// CDC 시나리오. 앱은 아웃박스에 적기만 하고 Kafka로는 보내지 않는다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "lab.t4.publish=cdc")
class CdcPublishTest extends ApiTestSupport {
    // Kafka 컨테이너는 "토픽이 비어 있다"를 확인하려고 띄운다. 앱은 이 주소를 모른다.
    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) { KafkaTestSupport.properties(registry); }

    @Autowired ApplicationContext context;
    @Autowired MeterRegistry metrics;

    @BeforeEach void clean() { jdbc.update("DELETE FROM product"); jdbc.update("DELETE FROM outbox"); }

    @Test @DisplayName("0022 cdc면 아웃박스에 적기만 하고 릴레이는 돌지 않는다")
    void writesOutboxOnly() throws Exception {
        assertThat(context.getBeansOfType(KafkaTemplate.class)).isEmpty();
        assertThat(context.getBeansOfType(OutboxRelay.class)).isEmpty();
        assertThat(context.getBeansOfType(ProductEventPublisher.class).values()).singleElement().isInstanceOf(OutboxProductEventPublisher.class);
        assertThat(metrics.get("lab.t4.mode").tag("publish", "cdc").gauge().value()).isEqualTo(1.0);
        long id = post("/products", Map.of("name", "기본 티셔츠", "brand", "무밍", "price", 10000, "status", "ON_SALE", "description", "설명")).id();
        assertThat(request("PUT", "/products/" + id, Map.of("name", "기본 티셔츠", "brand", "무밍", "price", 8000, "status", "ON_SALE", "description", "설명"), null).status())
                .isEqualTo(200);
        List<Map<String, Object>> rows = jdbc.queryForList("SELECT aggregate_id, payload, sent_at FROM outbox");
        assertThat(rows).hasSize(1);
        assertThat(((Number) rows.get(0).get("aggregate_id")).longValue()).isEqualTo(id);
        assertThat(rows.get(0).get("sent_at")).isNull();
        assertThat(json.readTree(rows.get(0).get("payload").toString()).path("version").asLong()).isEqualTo(2);
        assertThat(KafkaTestSupport.events(Long.toString(id), 0, Duration.ofSeconds(3))).isEmpty();
    }
}
