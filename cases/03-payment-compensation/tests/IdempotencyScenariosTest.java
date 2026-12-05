package lab.commerce.fakepg;

import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.springframework.boot.test.context.SpringBootTest;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class IdempotencyScenariosTest extends ApiTestSupport {
    @BeforeEach void clean() { jdbc.update("DELETE FROM payment"); }
    Map<String, Object> approval(long orderId) { return Map.of("orderId", orderId, "amount", 38000); }
    long rows(long orderId) { return jdbc.queryForObject("SELECT COUNT(*) FROM payment WHERE order_id = ?", Long.class, orderId); }

    @Test @DisplayName("0021 같은 주문 ID로 다시 승인하면 기존 결제를 돌려준다")
    void replay() throws Exception {
        Result first = post("/payments", approval(1));
        Result second = post("/payments", approval(1));
        assertThat(first.status()).isEqualTo(201);
        assertThat(second.status()).isEqualTo(200);
        assertThat(second.id()).isEqualTo(first.id());
        assertThat(rows(1)).isEqualTo(1);
    }

    @Test @DisplayName("0021 주문 ID로 결제를 찾는다")
    void findByOrder() throws Exception {
        long id = post("/payments", approval(1)).id();
        Result found = get("/payments?orderId=1");
        assertThat(found.status()).isEqualTo(200);
        assertThat(found.id()).isEqualTo(id);
        error(get("/payments?orderId=2"), 404, "PAYMENT_NOT_FOUND");
    }

    @Test @DisplayName("0021 결제가 없는 주문 ID를 막는다")
    void voidMissing() throws Exception {
        Result result = post("/payments/void", Map.of("orderId", 2));
        assertThat(result.status()).isEqualTo(200);
        assertThat(result.body().path("status").asText()).isEqualTo("VOIDED");
        error(post("/payments", approval(2)), 409, "PAYMENT_VOIDED");
        assertThat(rows(2)).isEqualTo(1);
        assertThat(post("/payments/void", Map.of("orderId", 2)).status()).isEqualTo(200);
    }

    @Test @DisplayName("0021 승인된 주문 ID는 막지 않는다")
    void voidApproved() throws Exception {
        long id = post("/payments", approval(1)).id();
        Result result = post("/payments/void", Map.of("orderId", 1));
        error(result, 409, "PAYMENT_ALREADY_APPROVED");
        assertThat(result.id()).isEqualTo(id);
    }

    @Test @DisplayName("0021 취소된 결제에 승인 재시도와 막기가 와도 같은 결제 하나를 돌려준다")
    void retryAndVoidAfterCancel() throws Exception {
        long id = post("/payments", approval(4)).id();
        assertThat(post("/payments/" + id + "/cancel", null).status()).isEqualTo(200);

        Result retried = post("/payments", approval(4));
        assertThat(retried.status()).isEqualTo(200);
        assertThat(retried.id()).isEqualTo(id);
        assertThat(retried.body().path("status").asText()).isEqualTo("CANCELLED");

        Result voided = post("/payments/void", Map.of("orderId", 4));
        error(voided, 409, "PAYMENT_ALREADY_APPROVED");
        assertThat(voided.id()).isEqualTo(id);

        assertThat(rows(4)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT status FROM payment WHERE order_id = 4", String.class)).isEqualTo("CANCELLED");
    }

    @Test @DisplayName("0021 같은 주문 ID로 동시에 승인해도 결제는 하나다")
    @Tag("concurrency")
    void concurrentApprove() throws Exception {
        List<Long> ids = concurrently(10, () -> post("/payments", approval(1)).id());
        assertThat(new HashSet<>(ids)).hasSize(1);
        assertThat(rows(1)).isEqualTo(1);
    }

    @Test @DisplayName("0021 승인과 막기가 동시에 와도 결제 행은 하나다")
    @Tag("concurrency")
    void concurrentApproveAndVoid() throws Exception {
        java.util.concurrent.atomic.AtomicInteger turn = new java.util.concurrent.atomic.AtomicInteger();
        List<Integer> statuses = concurrently(10, () -> turn.getAndIncrement() % 2 == 0
                ? post("/payments/void", Map.of("orderId", 3)).status()
                : post("/payments", approval(3)).status());
        assertThat(rows(3)).isEqualTo(1);
        String status = jdbc.queryForObject("SELECT status FROM payment WHERE order_id = 3", String.class);
        assertThat(statuses).allMatch(code -> code == 200 || code == 201 || code == 409);
        assertThat(status).isIn("VOIDED", "APPROVED");
    }

    <T> List<T> concurrently(int count, Callable<T> call) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(count);
        try {
            CountDownLatch start = new CountDownLatch(1);
            List<Future<T>> futures = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                futures.add(pool.submit(() -> { start.await(); return call.call(); }));
            }
            start.countDown();
            List<T> results = new ArrayList<>();
            for (Future<T> future : futures) { results.add(future.get(30, TimeUnit.SECONDS)); }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }
}
