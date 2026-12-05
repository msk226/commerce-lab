package lab.commerce.productmeta.product.event;

import lab.commerce.productmeta.product.Product;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;
import tools.jackson.databind.ObjectMapper;

// lab.t4.publish=after-commit. 커밋이 끝난 뒤 보내고 브로커 응답은 기다리지 않는다.
// 커밋과 발행 사이에 앱이 죽으면 이벤트가 사라진다 (유실).
public class AfterCommitProductEventPublisher implements ProductEventPublisher {
    private static final Logger log = LoggerFactory.getLogger(AfterCommitProductEventPublisher.class);
    private final ApplicationEventPublisher events;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final ProductEventMetrics metrics;

    public AfterCommitProductEventPublisher(ApplicationEventPublisher events, KafkaTemplate<String, String> kafka,
            ObjectMapper json, ProductEventMetrics metrics) {
        this.events = events;
        this.kafka = kafka;
        this.json = json;
        this.metrics = metrics;
    }

    @Override
    public void publish(Product product) { events.publishEvent(ProductChangedEvent.from(product)); }

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    void onCommitted(ProductChangedEvent event) {
        try {
            kafka.send(ProductChangedEvent.TOPIC, event.key(), json.writeValueAsString(event))
                    .whenComplete((result, error) -> metrics.sent(error == null));
        } catch (RuntimeException e) {
            // 이미 커밋됐으므로 API 응답은 실패시키지 않는다. 이 이벤트는 사라진다.
            metrics.sent(false);
            log.warn("커밋 뒤 발행 실패 productId={}", event.productId(), e);
        }
    }
}
