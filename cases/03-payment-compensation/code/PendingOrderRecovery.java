package lab.commerce.order.recovery;

import java.time.Clock;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import lab.commerce.order.client.CommerceClient;
import lab.commerce.order.common.ApiException;
import lab.commerce.order.order.Order;
import lab.commerce.order.order.OrderRepository;
import lab.commerce.order.placement.OrderSettlement;
import lab.commerce.order.placement.PlacementMetrics;

// split-recover: 만든 지 30초가 지난 PENDING 주문을 PG에 void로 물어 PAID 또는 FAILED로 정리한다.
// void 한 번이 "결제가 있으면 PAID, 없으면 앞으로도 못 하게 막고 FAILED"를 정한다. 조회 뒤 void를 따로 부르면 그 사이에 승인이 끼어들 수 있다.
public class PendingOrderRecovery {
    static final Duration MIN_AGE = Duration.ofSeconds(30);
    static final int MAX_PER_CYCLE = 100;
    private static final Logger log = LoggerFactory.getLogger(PendingOrderRecovery.class);
    private enum Step { NONE, DONE, STOP }

    private final OrderRepository orders;
    private final OrderSettlement settlement;
    private final CommerceClient client;
    private final PlacementMetrics metrics;
    private final TransactionTemplate transaction;
    private final Clock clock;

    public PendingOrderRecovery(OrderRepository orders, OrderSettlement settlement, CommerceClient client,
            PlacementMetrics metrics, PlatformTransactionManager transactionManager, Clock clock) {
        this.orders = orders;
        this.settlement = settlement;
        this.client = client;
        this.metrics = metrics;
        this.transaction = new TransactionTemplate(transactionManager);
        this.clock = clock;
    }

    // 주기와 첫 실행 지연은 테스트에서 바꾼다. 기본은 10초.
    @Scheduled(fixedDelayString = "${lab.t3.recovery-interval-ms:10000}", initialDelayString = "${lab.t3.recovery-interval-ms:10000}")
    public void run() {
        recoverOnce();
    }

    // 한 주기. 한 건씩 자기 트랜잭션으로 최대 100건을 처리하고 정리한 건수를 돌려준다.
    public int recoverOnce() {
        int handled = 0;
        for (int i = 0; i < MAX_PER_CYCLE; i++) {
            Step step;
            try {
                step = transaction.execute(status -> recoverNext());
            } catch (RuntimeException e) {
                // DB 오류. 이 주기를 끝내고 다음 주기에 다시 본다.
                log.warn("복구 작업 중 오류가 나서 이 주기를 끝냅니다", e);
                metrics.recovery("error");
                break;
            }
            if (step == Step.DONE) { handled++; } else { break; }
        }
        return handled;
    }

    // 트랜잭션 안에서 한 건. 잠그는 행은 그 주문 하나이고 PG 응답을 기다리는 동안 쥔다.
    private Step recoverNext() {
        LocalDateTime now = LocalDateTime.now(clock);
        Optional<Long> id = orders.lockOldestPending(now.minus(MIN_AGE));
        if (id.isEmpty()) { return Step.NONE; }
        Order order = orders.findById(id.get()).orElseThrow();
        CommerceClient.Voiding voiding;
        try {
            voiding = client.voidOrder(order.id);
        } catch (ApiException e) {
            // PG가 응답하지 않으면 주기를 끝낸다. 100건을 모두 시간 초과로 기다리지 않기 위해서다.
            metrics.recovery("error");
            return Step.STOP;
        }
        if (voiding.voided()) {
            settlement.markFailed(order.id);
            metrics.recovery("failed");
        } else {
            settlement.markPaid(order.id, voiding.paymentId());
            metrics.recovery("paid");
        }
        metrics.recoveryLag(Duration.between(order.createdAt, now));
        return Step.DONE;
    }
}
