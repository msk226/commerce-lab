package lab.commerce.productmeta.product.event;

import lab.commerce.productmeta.product.Product;
import tools.jackson.databind.ObjectMapper;

// lab.t4.publish=outbox. 상품 변경과 같은 트랜잭션으로 아웃박스에 적는다. 하나만 남는 일은 없다.
// 실제 발행은 OutboxRelay가 한다.
public class OutboxProductEventPublisher implements ProductEventPublisher {
    private final OutboxRepository outbox;
    private final ObjectMapper json;

    public OutboxProductEventPublisher(OutboxRepository outbox, ObjectMapper json) {
        this.outbox = outbox;
        this.json = json;
    }

    @Override
    public void publish(Product product) {
        ProductChangedEvent event = ProductChangedEvent.from(product);
        outbox.add(event.eventId(), event.productId(), json.writeValueAsString(event));
    }
}
