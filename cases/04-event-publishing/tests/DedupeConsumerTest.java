package lab.commerce.eventconsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;

// 중복 거르기를 켠 상태
// 같은 소비자 그룹이 컨텍스트 둘로 나뉘어 메시지를 가져가지 않도록 클래스가 끝나면 컨텍스트를 닫는다.
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(properties = "lab.t4.consumer-dedupe=true")
class DedupeConsumerTest extends ConsumerTestSupport {
    // 항상 실패하도록 지정한 상품의 반영 시도 횟수. 키는 상품 ID.
    static final long FAILING_PRODUCT = 9_000_042L;
    static final Map<Long, AtomicInteger> ATTEMPTS = new ConcurrentHashMap<>();

    @TestConfiguration
    static class FailingHookConfiguration {
        @Bean
        ApplyHook failingApplyHook() {
            return event -> {
                ATTEMPTS.computeIfAbsent(event.productId(), id -> new AtomicInteger()).incrementAndGet();
                if (event.productId() == FAILING_PRODUCT) { throw new IllegalStateException("일부러 실패시킨 반영"); }
            };
        }
    }

    @Test @DisplayName("0023 중복 거르기를 켜면 같은 이벤트는 한 번만 반영한다")
    void appliesDuplicateOnce() throws Exception {
        ProductChangedEvent event = event(nextProductId(), 2, 8000);
        send(event);
        send(event);
        awaitReceived(event.eventId(), 2);
        assertThat(applied(event.eventId())).isEqualTo(1);
        assertThat(stateVersion(event.productId())).isEqualTo(2);
    }

    @Test @DisplayName("0023 더 낮은 버전은 반영하지 않는다")
    void ignoresLowerVersion() throws Exception {
        long productId = nextProductId();
        ProductChangedEvent newer = event(productId, 3, 7000);
        send(newer);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(stateVersion(productId)).isEqualTo(3));
        ProductChangedEvent older = event(productId, 2, 8000);
        send(older);
        awaitReceived(older.eventId(), 1);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(applied(older.eventId())).isEqualTo(1));
        assertThat(stateVersion(productId)).isEqualTo(3);
        assertThat(jdbc.queryForObject("SELECT price FROM product_state WHERE product_id = ?", Long.class, productId)).isEqualTo(7000);
    }

    @Test @DisplayName("0023 계속 실패하는 이벤트는 처음 한 번과 재시도 세 번 시도한 뒤 DLT로 간다")
    void failingEventGoesToDlt() throws Exception {
        ProductChangedEvent failing = event(FAILING_PRODUCT, 2, 8000);
        send(failing);
        // 다른 상품의 이벤트는 막히지 않고 반영된다.
        ProductChangedEvent other = event(nextProductId(), 2, 5000);
        send(other);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(applied(other.eventId())).isEqualTo(1));

        assertThat(messages("product.changed.dlt", Long.toString(FAILING_PRODUCT), 1, Duration.ofSeconds(60))).hasSize(1);
        assertThat(ATTEMPTS.get(FAILING_PRODUCT).get()).isEqualTo(4);
        assertThat(applied(failing.eventId())).isZero();
        assertThat(stateVersion(FAILING_PRODUCT)).isNull();
    }
}
