package lab.commerce.productmeta;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import lab.commerce.productmeta.product.event.OutboxRelay;
import lab.commerce.productmeta.product.event.OutboxRepository;
import lab.commerce.productmeta.product.event.ProductEventMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataAccessException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

// 릴레이가 브로커 응답을 기다리는 동안 새 아웃박스 INSERT가 막히는지 방식별로 본다.
// 브로커 응답은 테스트가 쥐고 있다가 풀어 준다. INSERT는 잠금 대기 2초로 시도한다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {"lab.t4.publish=outbox", "lab.t4.relay-delay-ms=3600000"})
class OutboxRelayModesTest extends ApiTestSupport {
    @DynamicPropertySource
    static void kafka(DynamicPropertyRegistry registry) { KafkaTestSupport.properties(registry); }

    @Autowired PlatformTransactionManager transactionManager;

    CompletableFuture<SendResult<String, String>> ack;
    KafkaTemplate<String, String> kafka;
    OutboxRepository outbox;
    ExecutorService pool;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        jdbc.update("DELETE FROM outbox");
        ack = new CompletableFuture<>();
        kafka = mock(KafkaTemplate.class);
        when(kafka.send(anyString(), anyString(), anyString())).thenAnswer(inv -> ack);
        outbox = new OutboxRepository(jdbc);
        pool = Executors.newSingleThreadExecutor();
    }

    @AfterEach void tearDown() { ack.complete(null); pool.shutdownNow(); }

    OutboxRelay relay(String mode) {
        return new OutboxRelay(outbox, kafka, new TransactionTemplate(transactionManager), new ProductEventMetrics(new SimpleMeterRegistry()), mode);
    }

    void addRow() { outbox.add(UUID.randomUUID().toString(), 1L, "{\"price\":1}"); }

    // 잠금 대기 2초로 새 아웃박스 행을 넣는다. 막히면 예외.
    void insertWithShortLockWait() {
        new TransactionTemplate(transactionManager).executeWithoutResult(s -> {
            jdbc.execute("SET SESSION innodb_lock_wait_timeout = 2");
            addRow();
        });
    }

    Future<Integer> startRelayAndWaitForSend(OutboxRelay relay) throws Exception {
        Future<Integer> running = pool.submit(relay::relayOnce);
        long deadline = System.currentTimeMillis() + 5_000;
        while (org.mockito.Mockito.mockingDetails(kafka).getInvocations().isEmpty()) {
            assertThat(System.currentTimeMillis()).isLessThan(deadline);
            Thread.sleep(20);
        }
        return running;
    }

    @Test @DisplayName("locked: 브로커 응답을 기다리는 동안 새 아웃박스 INSERT가 간격 잠금에 막힌다 (지금까지의 문제 재현)")
    void lockedBlocksInsert() throws Exception {
        addRow();
        Future<Integer> running = startRelayAndWaitForSend(relay("locked"));
        assertThatThrownBy(this::insertWithShortLockWait).isInstanceOf(DataAccessException.class);
        ack.complete(null);
        assertThat(running.get(10, TimeUnit.SECONDS)).isEqualTo(1);
    }

    @Test @DisplayName("read-committed: 브로커 응답을 기다리는 동안에도 새 아웃박스 INSERT가 들어간다")
    void readCommittedDoesNotBlockInsert() throws Exception {
        addRow();
        Future<Integer> running = startRelayAndWaitForSend(relay("read-committed"));
        insertWithShortLockWait();
        ack.complete(null);
        assertThat(running.get(10, TimeUnit.SECONDS)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE sent_at IS NULL", Long.class)).isEqualTo(1);
    }

    @Test @DisplayName("claim: 브로커 응답을 기다리는 동안 새 INSERT가 들어가고, 보낸 행은 claimed_at·sent_at이 남는다")
    void claimDoesNotBlockInsert() throws Exception {
        addRow();
        Future<Integer> running = startRelayAndWaitForSend(relay("claim"));
        insertWithShortLockWait();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE claimed_at IS NOT NULL AND sent_at IS NULL", Long.class)).isEqualTo(1);
        ack.complete(null);
        assertThat(running.get(10, TimeUnit.SECONDS)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE claimed_at IS NOT NULL AND sent_at IS NOT NULL", Long.class)).isEqualTo(1);
    }

    @Test @DisplayName("claim: 가져간 지 30초가 안 된 행은 다시 잡지 않고, 30초가 넘으면 다시 보낸다 (GAP-B3-1)")
    void claimRetriesOnlyStaleRows() {
        ack.complete(null);
        addRow();
        jdbc.update("UPDATE outbox SET claimed_at = ?", java.sql.Timestamp.valueOf(java.time.LocalDateTime.now().minusSeconds(5)));
        assertThat(relay("claim").relayOnce()).isZero();
        jdbc.update("UPDATE outbox SET claimed_at = ?", java.sql.Timestamp.valueOf(java.time.LocalDateTime.now().minusSeconds(31)));
        assertThat(relay("claim").relayOnce()).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE sent_at IS NOT NULL", Long.class)).isEqualTo(1);
    }

    @Test @DisplayName("알 수 없는 릴레이 방식이면 시작하지 않는다")
    void unknownModeFails() {
        assertThatThrownBy(() -> relay("fast")).isInstanceOf(IllegalArgumentException.class);
    }
}
