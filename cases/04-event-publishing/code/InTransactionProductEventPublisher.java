package lab.commerce.productmeta.product.event;

import java.util.concurrent.TimeUnit;
import lab.commerce.productmeta.product.Product;
import org.springframework.kafka.core.KafkaTemplate;
import tools.jackson.databind.ObjectMapper;

// lab.t4.publish=in-transaction. 트랜잭션 안에서 보내고 브로커 응답을 기다린 뒤 커밋한다.
// 발행이 실패하면 예외가 나서 롤백된다. 발행 뒤 커밋이 실패하면 바뀌지 않은 가격의 이벤트가 남는다 (유령 이벤트).
public class InTransactionProductEventPublisher implements ProductEventPublisher {
    // GAP-5: 브로커 응답을 최대 몇 초 기다리나? 지금은 10초로 둔다. 길면 트랜잭션과 DB 커넥션을 오래 붙잡는다.
    static final long SEND_TIMEOUT_SECONDS = 10;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final ProductEventMetrics metrics;

    public InTransactionProductEventPublisher(KafkaTemplate<String, String> kafka, ObjectMapper json, ProductEventMetrics metrics) {
        this.kafka = kafka;
        this.json = json;
        this.metrics = metrics;
    }

    @Override
    public void publish(Product product) {
        ProductChangedEvent event = ProductChangedEvent.from(product);
        try {
            kafka.send(ProductChangedEvent.TOPIC, event.key(), json.writeValueAsString(event)).get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            metrics.sent(true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            metrics.sent(false);
            throw new IllegalStateException("이벤트 발행 중 인터럽트", e);
        } catch (Exception e) {
            metrics.sent(false);
            throw new IllegalStateException("이벤트 발행 실패 productId=" + event.productId(), e);
        }
    }
}
