package lab.commerce.eventconsumer;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;

// 반영. 한 트랜잭션에서 applied_event INSERT → product_state 갱신(더 높은 버전일 때만).
// applied_event의 유니크 위반이면 이미 반영한 이벤트로 보고 건너뛴다.
public class EventApplier {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transaction;
    private final ConsumerMetrics metrics;
    private final ObjectProvider<ApplyHook> hook;

    public EventApplier(JdbcTemplate jdbc, TransactionTemplate transaction, ConsumerMetrics metrics, ObjectProvider<ApplyHook> hook) {
        this.jdbc = jdbc;
        this.transaction = transaction;
        this.metrics = metrics;
        this.hook = hook;
    }

    // 반영했으면 true, 이미 반영한 이벤트라 건너뛰었으면 false.
    public boolean apply(ProductChangedEvent event) {
        Boolean applied = transaction.execute(status -> {
            hook.ifAvailable(h -> h.beforeApply(event));
            LocalDateTime now = LocalDateTime.now();
            try {
                jdbc.update("INSERT INTO applied_event (event_id, applied_at) VALUES (?, ?)", event.eventId(), Timestamp.valueOf(now));
            } catch (DuplicateKeyException e) {
                return false;
            }
            // 이름 붙인 행 별칭으로 더 높은 버전일 때만 가격을 바꾼다. 대입은 왼쪽부터 평가되므로 price를 version보다 먼저 쓴다.
            jdbc.update("INSERT INTO product_state (product_id, version, price, updated_at) VALUES (?, ?, ?, ?) AS incoming "
                            + "ON DUPLICATE KEY UPDATE "
                            + "price = IF(incoming.version > product_state.version, incoming.price, product_state.price), "
                            + "updated_at = IF(incoming.version > product_state.version, incoming.updated_at, product_state.updated_at), "
                            + "version = GREATEST(product_state.version, incoming.version)",
                    event.productId(), event.version(), event.price(), Timestamp.valueOf(now));
            return true;
        });
        if (Boolean.TRUE.equals(applied)) { metrics.applied(); return true; }
        metrics.duplicate();
        return false;
    }
}
