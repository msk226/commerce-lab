package lab.commerce.productmeta.product.event;

import java.time.Duration;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;

// 아웃박스에서 안 보낸 행을 읽어 Kafka로 보내고 보낸 시각을 남긴다.
// 보낸 뒤 sent_at을 쓰기 전에 앱이 죽으면 다시 뜬 릴레이가 같은 행을 또 보낸다 (중복).
public class OutboxRelay {
    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);
    static final int BATCH_SIZE = 500;
    static final Duration RETENTION = Duration.ofHours(1);
    static final int CLEAN_LIMIT = 5_000;
    // GAP-6: 브로커 응답을 몇 초 기다리고 포기하나? 지금은 30초다. 넘으면 이번 묶음을 롤백하고 다음 주기에 다시 보낸다.
    static final long ACK_TIMEOUT_SECONDS = 30;

    // 릴레이 방식
    //   locked          잡기 → 보내기 → 표시를 한 트랜잭션으로. 브로커를 기다리는 동안 잠금(간격 잠금 포함)과 커넥션을 쥔다 (지금까지)
    //   claim           잡기 → claimed_at 표시 → 커밋 → 보내기 → sent_at 표시. 브로커를 기다리는 동안 잠금도 커넥션도 쥐지 않는다.
    //                   보내다 죽으면 claimed_at이 CLAIM_TIMEOUT보다 오래된 행을 다시 잡아 보낸다 (중복, GAP-B3-1)
    //   read-committed  locked와 같은 흐름, 릴레이 트랜잭션만 READ COMMITTED. 간격 잠금은 없지만 잡은 행 잠금과 커넥션은 쥔다 (GAP-B3-2)
    public static final List<String> MODES = List.of("locked", "claim", "read-committed");
    static final Duration CLAIM_TIMEOUT = Duration.ofSeconds(ACK_TIMEOUT_SECONDS);

    private final OutboxRepository outbox;
    private final KafkaTemplate<String, String> kafka;
    private final TransactionTemplate transaction;
    private final ProductEventMetrics metrics;
    private final String mode;

    public OutboxRelay(OutboxRepository outbox, KafkaTemplate<String, String> kafka, TransactionTemplate transaction, ProductEventMetrics metrics) {
        this(outbox, kafka, transaction, metrics, "locked");
    }

    public OutboxRelay(OutboxRepository outbox, KafkaTemplate<String, String> kafka, TransactionTemplate transaction, ProductEventMetrics metrics,
            String mode) {
        if (!MODES.contains(mode)) { throw new IllegalArgumentException("lab.t4.relay 값을 확인해 주세요: " + mode); }
        this.outbox = outbox;
        this.kafka = kafka;
        this.transaction = transaction;
        this.metrics = metrics;
        this.mode = mode;
        if (mode.equals("read-committed")) { transaction.setIsolationLevel(TransactionDefinition.ISOLATION_READ_COMMITTED); }
    }

    // 주기와 첫 지연은 같은 속성이다. 테스트는 큰 값을 줘서 릴레이를 멈춰 둔다.
    @Scheduled(fixedDelayString = "${lab.t4.relay-delay-ms:100}", initialDelayString = "${lab.t4.relay-delay-ms:100}")
    public void relay() {
        try {
            relayOnce();
        } catch (RuntimeException e) {
            // 트랜잭션이 롤백돼 행은 안 보낸 상태로 남는다. 다음 주기에 다시 한다.
            metrics.relayError();
            log.warn("아웃박스 릴레이 실패", e);
        }
    }

    // 한 묶음을 보낸다. 보낸 행 수를 돌려준다.
    public int relayOnce() {
        return mode.equals("claim") ? relayClaimed() : relayLocked();
    }

    private int relayClaimed() {
        long started = System.nanoTime();
        List<OutboxRepository.Row> rows = transaction.execute(status -> {
            List<OutboxRepository.Row> claimed = outbox.lockClaimable(BATCH_SIZE, LocalDateTime.now().minus(CLAIM_TIMEOUT));
            if (!claimed.isEmpty()) { outbox.markClaimed(claimed.stream().map(OutboxRepository.Row::id).toList()); }
            return claimed;
        });
        if (rows == null || rows.isEmpty()) { return 0; }
        // 트랜잭션 밖에서 보낸다. 실패하면 claimed_at이 오래될 때까지 기다렸다가 다음 릴레이가 다시 잡는다.
        awaitAcks(rows);
        outbox.markSent(rows.stream().map(OutboxRepository.Row::id).toList());
        metrics.relayed(rows.size(), Duration.ofNanos(System.nanoTime() - started));
        return rows.size();
    }

    private void awaitAcks(List<OutboxRepository.Row> rows) {
        List<CompletableFuture<?>> acks = rows.stream()
                .<CompletableFuture<?>>map(row -> kafka.send(ProductChangedEvent.TOPIC, Long.toString(row.aggregateId()), row.payload()))
                .toList();
        try {
            CompletableFuture.allOf(acks.toArray(CompletableFuture[]::new)).get(ACK_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("릴레이 중 인터럽트", e);
        } catch (Exception e) {
            throw new IllegalStateException("브로커 응답을 받지 못했다", e);
        }
    }

    private int relayLocked() {
        long started = System.nanoTime();
        Integer sent = transaction.execute(status -> {
            List<OutboxRepository.Row> rows = outbox.lockPending(BATCH_SIZE);
            if (rows.isEmpty()) { return 0; }
            awaitAcks(rows);
            outbox.markSent(rows.stream().map(OutboxRepository.Row::id).toList());
            return rows.size();
        });
        int count = sent == null ? 0 : sent;
        if (count > 0) { metrics.relayed(count, Duration.ofNanos(System.nanoTime() - started)); }
        return count;
    }

    // 보낸 지 1시간이 지난 행을 10분마다 지운다.
    @Scheduled(fixedDelayString = "${lab.t4.cleanup-delay-ms:600000}", initialDelayString = "${lab.t4.cleanup-delay-ms:600000}")
    public void cleanup() {
        try {
            LocalDateTime threshold = LocalDateTime.now().minus(RETENTION);
            int deleted;
            do {
                deleted = outbox.deleteSentBefore(threshold, CLEAN_LIMIT);
                metrics.cleaned(deleted);
            } while (deleted == CLEAN_LIMIT);
        } catch (RuntimeException e) {
            log.warn("아웃박스 정리 실패", e);
        }
    }
}
