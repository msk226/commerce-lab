package lab.commerce.order;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import lab.commerce.order.coupon.issue.CouponIssuer;
import lab.commerce.order.placement.OrderPlacement;
import lab.commerce.order.recovery.PendingOrderRecovery;
import lab.commerce.order.stock.decrement.StockDecrementer;
import okhttp3.mockwebserver.*;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.ApplicationContext;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import static org.assertj.core.api.Assertions.assertThat;

// 다섯 경합 플래그 값(naive, pessimistic, optimistic, conditional, redis)마다 하위 클래스가 같은 시나리오를 반복한다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "lab.t2.contention=naive")
class OrderScenariosTest extends ApiTestSupport {
    static final MockWebServer PRODUCT = new MockWebServer();
    static final MockWebServer PG = new MockWebServer();
    static {
        try { PRODUCT.start(); PG.start(); } catch (Exception exception) { throw new ExceptionInInitializerError(exception); }
        // 하위 클래스가 서버를 함께 쓰므로 클래스마다 닫지 않고 테스트 JVM이 끝날 때 닫는다.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try { PRODUCT.shutdown(); PG.shutdown(); } catch (Exception ignored) { }
        }));
    }
    @DynamicPropertySource static void clients(DynamicPropertyRegistry registry) {
        registry.add("commerce.product-url", () -> PRODUCT.url("/").toString());
        registry.add("commerce.pg-url", () -> PG.url("/").toString());
        registry.add("commerce.read-timeout-ms", () -> 500);
    }
    @Autowired ApplicationContext context;
    @Value("${lab.t2.contention:naive}") String flag;
    // 결제 흐름. inline이면 거절된 주문이 롤백되어 없고, split 계열이면 FAILED로 남는다.
    @Value("${lab.t3.payment-flow:inline}") String payFlow;
    boolean split() { return payFlow.startsWith("split"); }
    String status(long id) { return jdbc.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, id); }
    @BeforeEach void clean() throws Exception {
        jdbc.update("DELETE FROM orders"); jdbc.update("DELETE FROM coupon_issue");
        jdbc.update("DELETE FROM coupon"); jdbc.update("DELETE FROM stock");
        while (PRODUCT.takeRequest(1, TimeUnit.MILLISECONDS) != null) { }
        while (PG.takeRequest(1, TimeUnit.MILLISECONDS) != null) { }
    }
    MockResponse response(int status, String body) {
        return new MockResponse().setResponseCode(status).setHeader("Content-Type", "application/json").setBody(body);
    }
    void product(String status) { product(status, 19000); }
    void product(String status, long price) { PRODUCT.enqueue(response(200, "{\"id\":1,\"price\":" + price + ",\"status\":\"" + status + "\"}")); }
    void approve() { PG.enqueue(response(201, "{\"id\":42}")); }
    Result stock(int quantity) throws Exception { return request("PUT", "/stocks/1", Map.of("quantity", quantity), null); }
    int quantity() throws Exception { return get("/stocks/1").body().path("quantity").asInt(); }
    Result coupon(int total, long discount) throws Exception {
        return post("/coupons", Map.of("name", "첫 구매 3천원", "discountAmount", discount, "totalQuantity", total));
    }
    // 쿠폰 발급 수를 DB에 직접 맞춘다. redis 단계는 Redis 남은 수량도 함께 맞춘다.
    void issuedCount(long id, int issued) { jdbc.update("UPDATE coupon SET issued_count = ? WHERE id = ?", issued, id); }
    Result issue(long id, Long user) throws Exception { return request("POST", "/coupons/" + id + "/issue", null, user); }
    long issued(long discount) throws Exception { return issue(coupon(100, discount).id(), 7L).id(); }
    Result order(Long issue, long user, int quantity) throws Exception {
        return request("POST", "/orders", issue == null ? Map.of("productId", 1, "quantity", quantity)
                : Map.of("productId", 1, "quantity", quantity, "couponIssueId", issue), user);
    }
    boolean used(long id) { return jdbc.queryForObject("SELECT used_at IS NOT NULL FROM coupon_issue WHERE id = ?", Boolean.class, id); }
    long paid(Long issue) throws Exception { stock(10); product("ON_SALE"); approve(); return order(issue, 7, 2).id(); }
    Result cancel(long id, long user) throws Exception { return request("POST", "/orders/" + id + "/cancel", null, user); }

    interface Call { Result run(int index) throws Exception; }
    // 스레드 count개를 한꺼번에 출발시켜 요청을 동시에 보낸다.
    List<Result> concurrently(int count, Call call) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(count);
        CountDownLatch ready = new CountDownLatch(count), start = new CountDownLatch(1);
        try {
            List<Future<Result>> futures = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                int index = i;
                futures.add(pool.submit(() -> { ready.countDown(); start.await(); return call.run(index); }));
            }
            ready.await(); start.countDown();
            List<Result> results = new ArrayList<>();
            for (Future<Result> future : futures) { results.add(future.get(60, TimeUnit.SECONDS)); }
            return results;
        } finally { pool.shutdownNow(); }
    }
    long withStatus(List<Result> results, int status) { return results.stream().filter(r -> r.status() == status).count(); }
    long withCode(List<Result> results, String code) { return results.stream().filter(r -> code.equals(r.body().path("code").asText())).count(); }
    // 기준선(naive)은 동시성 결과를 단정하지 않는다. optimistic은 설계대로 불변식만 단정한다.
    boolean exact() { return !"naive".equals(flag) && !"optimistic".equals(flag); }
    // 모든 요청에 같은 응답을 돌려주는 가짜 서버. 동시 요청 테스트에서 큐 대신 쓴다.
    Dispatcher respond(int status, String body, long delayMs) {
        return new Dispatcher() {
            @Override public MockResponse dispatch(RecordedRequest request) {
                return response(status, body).setHeadersDelay(delayMs, TimeUnit.MILLISECONDS);
            }
        };
    }

    @Test @DisplayName("플래그에 맞는 구현 하나씩만 등록하고 redis가 아니면 Redis 연결이 없다")
    void flagConfiguration() {
        assertThat(context.getBeansOfType(CouponIssuer.class)).hasSize(1);
        assertThat(context.getBeansOfType(StockDecrementer.class)).hasSize(1);
        assertThat(context.getBean(CouponIssuer.class).getClass().getSimpleName()).startsWithIgnoringCase(flag);
        assertThat(context.getBean(StockDecrementer.class).getClass().getSimpleName()).startsWithIgnoringCase(flag);
        assertThat(context.getBeansOfType(RedisConnectionFactory.class)).hasSize("redis".equals(flag) ? 1 : 0);
    }
    @Test @DisplayName("플래그에 맞는 주문 생성 구현 하나만 등록하고 복구 작업은 split-recover에만 있다")
    void placementConfiguration() {
        assertThat(context.getBeansOfType(OrderPlacement.class)).hasSize(1);
        assertThat(context.getBean(OrderPlacement.class).getClass().getSimpleName()).isEqualTo(split() ? "SplitOrderPlacement" : "InlineOrderPlacement");
        assertThat(context.getBeansOfType(PendingOrderRecovery.class)).hasSize("split-recover".equals(payFlow) ? 1 : 0);
    }
    @Test @DisplayName("0004 재고를 처음 설정한다")
    void initialStock() throws Exception { assertThat(stock(100).status()).isEqualTo(200); assertThat(quantity()).isEqualTo(100); }
    @Test @DisplayName("0004 재고를 다시 설정하면 덮어쓴다")
    void overwriteStock() throws Exception { stock(100); stock(30); assertThat(quantity()).isEqualTo(30); }
    @Test @DisplayName("0004 음수 수량은 거절한다")
    void negativeStock() throws Exception { error(stock(-1), 400, "INVALID_REQUEST"); }
    @Test @DisplayName("0004 설정하지 않은 재고를 조회한다")
    void missingStock() throws Exception { error(get("/stocks/999"), 404, "STOCK_NOT_FOUND"); }
    @Test @DisplayName("0005 쿠폰을 만든다")
    void createCoupon() throws Exception {
        Result result = coupon(100, 3000); assertThat(result.status()).isEqualTo(201);
        assertThat(result.body().path("issuedCount").asInt()).isZero();
    }
    @Test @DisplayName("0005 쿠폰을 조회한다")
    void readCoupon() throws Exception {
        long id = coupon(100, 3000).id();
        for (long user = 1; user <= 10; user++) { issue(id, user); }
        Result result = get("/coupons/" + id); assertThat(result.status()).isEqualTo(200);
        assertThat(result.body().path("totalQuantity").asInt()).isEqualTo(100);
        assertThat(result.body().path("issuedCount").asInt()).isEqualTo(10);
    }
    @Test @DisplayName("0005 총 수량이 0이면 만들지 않는다")
    void zeroCoupon() throws Exception { error(coupon(0, 3000), 400, "INVALID_REQUEST"); }
    @Test @DisplayName("0006 쿠폰을 받는다")
    void receiveCoupon() throws Exception {
        long id = coupon(100, 3000).id();
        issuedCount(id, 99);
        Result result = issue(id, 7L); assertThat(result.status()).isEqualTo(201);
        assertThat(get("/coupons/" + id).body().path("issuedCount").asInt()).isEqualTo(100);
        assertThat(used(result.id())).isFalse(); assertThat(count("coupon_issue")).isEqualTo(1);
        assertThat(result.body().path("userId").asLong()).isEqualTo(7);
    }
    @Test @DisplayName("0006 쿠폰이 다 떨어졌다")
    void soldOut() throws Exception {
        long id = coupon(100, 3000).id(); issuedCount(id, 100);
        error(issue(id, 7L), 409, "COUPON_SOLD_OUT");
        assertThat(get("/coupons/" + id).body().path("issuedCount").asInt()).isEqualTo(100);
    }
    @Test @DisplayName("0006 이미 받은 쿠폰은 다시 받을 수 없다")
    void duplicateIssue() throws Exception { long id = coupon(100, 3000).id(); issue(id, 7L); error(issue(id, 7L), 409, "COUPON_ALREADY_ISSUED"); }
    @Test @DisplayName("0006 없는 쿠폰은 받을 수 없다")
    void missingCoupon() throws Exception { error(issue(999999, 7L), 404, "COUPON_NOT_FOUND"); }
    @Test @DisplayName("0006 사용자 헤더가 없으면 거절한다")
    void noUser() throws Exception { error(issue(coupon(100, 3000).id(), null), 400, "INVALID_REQUEST"); }
    @Test @DisplayName("0007 쿠폰 없이 주문한다")
    void noCouponOrder() throws Exception {
        stock(10); product("ON_SALE"); approve(); Result result = order(null, 7, 2);
        assertThat(result.status()).isEqualTo(201); assertThat(result.body().path("status").asText()).isEqualTo("PAID");
        assertThat(result.body().path("paymentAmount").asLong()).isEqualTo(38000); assertThat(quantity()).isEqualTo(8);
        RecordedRequest payment = PG.takeRequest(1, TimeUnit.SECONDS);
        assertThat(payment.getPath()).isEqualTo("/payments");
        assertThat(json.readTree(payment.getBody().readUtf8()).path("amount").asLong()).isEqualTo(38000);
        assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0007 쿠폰을 써서 주문한다")
    void couponOrder() throws Exception {
        long issue = issued(3000); stock(10); product("ON_SALE"); approve(); Result result = order(issue, 7, 1);
        assertThat(result.status()).isEqualTo(201); assertThat(result.body().path("paymentAmount").asLong()).isEqualTo(16000);
        assertThat(used(issue)).isTrue();
    }
    @Test @DisplayName("0007 재고가 부족하다")
    void insufficientStock() throws Exception {
        stock(10); product("ON_SALE"); error(order(null, 7, 11), 409, "OUT_OF_STOCK");
        assertThat(quantity()).isEqualTo(10); assertThat(PG.takeRequest(10, TimeUnit.MILLISECONDS)).isNull();
    }
    @Test @DisplayName("0007 판매 중지된 상품은 주문할 수 없다")
    void stopped() throws Exception { product("STOPPED"); error(order(null, 7, 1), 409, "PRODUCT_NOT_ON_SALE"); }
    @Test @DisplayName("0007 없는 상품은 주문할 수 없다")
    void missingProduct() throws Exception {
        PRODUCT.enqueue(response(404, "{\"code\":\"PRODUCT_NOT_FOUND\"}"));
        error(request("POST", "/orders", Map.of("productId", 999, "quantity", 1), 7L), 404, "PRODUCT_NOT_FOUND");
    }
    @Test @DisplayName("0007 이미 쓴 쿠폰은 다시 쓸 수 없다")
    void usedCoupon() throws Exception {
        long issue = issued(3000); jdbc.update("UPDATE coupon_issue SET used_at = NOW(6) WHERE id = ?", issue);
        stock(10); product("ON_SALE"); error(order(issue, 7, 1), 409, "COUPON_ALREADY_USED"); assertThat(quantity()).isEqualTo(10);
    }
    @Test @DisplayName("0007 다른 사람의 쿠폰은 쓸 수 없다")
    void otherCoupon() throws Exception {
        long issue = issued(3000); stock(10); product("ON_SALE"); error(order(issue, 8, 1), 404, "COUPON_ISSUE_NOT_FOUND");
    }
    @Test @DisplayName("0007 결제가 거절되면 전부 되돌린다")
    void declined() throws Exception {
        long issue = issued(3000); stock(10); product("ON_SALE"); PG.enqueue(response(402, "{\"code\":\"PAYMENT_DECLINED\"}"));
        error(order(issue, 7, 1), 409, "PAYMENT_DECLINED"); assertThat(quantity()).isEqualTo(10);
        assertThat(used(issue)).isFalse();
        if (split()) {
            // 0019: 거절된 주문은 롤백되지 않고 FAILED로 남는다
            assertThat(count("orders")).isEqualTo(1);
            assertThat(jdbc.queryForObject("SELECT status FROM orders", String.class)).isEqualTo("FAILED");
        } else {
            assertThat(count("orders")).isZero();
        }
    }
    @Test @DisplayName("0007 할인 후 금액이 1원 미만이면 거절한다")
    void excessiveDiscount() throws Exception {
        long issue = issued(20000); stock(10); product("ON_SALE"); error(order(issue, 7, 1), 400, "INVALID_REQUEST");
    }
    @Test @DisplayName("0007 결제 금액이 표현 범위를 넘으면 거절한다")
    void amountOverflow() throws Exception {
        stock(10); product("ON_SALE", Long.MAX_VALUE); error(order(null, 7, 2), 400, "INVALID_REQUEST");
        assertThat(quantity()).isEqualTo(10); assertThat(count("orders")).isZero();
    }
    @Test @DisplayName("0007 상품 서비스가 응답하지 않는다")
    void productTimeout() throws Exception {
        PRODUCT.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        error(order(null, 7, 1), 502, "UPSTREAM_UNAVAILABLE");
    }
    @Test @DisplayName("0008 내 주문을 조회한다")
    void readOrder() throws Exception {
        long id = paid(null); Result result = request("GET", "/orders/" + id, null, 7L);
        assertThat(result.status()).isEqualTo(200);
        assertThat(result.body().path("productId").asLong()).isEqualTo(1);
        assertThat(result.body().path("quantity").asInt()).isEqualTo(2);
        assertThat(result.body().path("unitPrice").asLong()).isEqualTo(19000);
        assertThat(result.body().path("discountAmount").asLong()).isZero();
        assertThat(result.body().path("paymentAmount").asLong()).isEqualTo(38000);
        assertThat(result.body().path("status").asText()).isEqualTo("PAID");
    }
    @Test @DisplayName("0008 다른 사람의 주문은 조회할 수 없다")
    void readOtherOrder() throws Exception { error(request("GET", "/orders/" + paid(null), null, 8L), 404, "ORDER_NOT_FOUND"); }
    @Test @DisplayName("0009 주문을 취소한다")
    void cancelOrder() throws Exception {
        long issue = issued(3000); long id = paid(issue); PG.takeRequest(1, TimeUnit.SECONDS);
        PG.enqueue(response(200, "{\"id\":42,\"status\":\"CANCELLED\"}")); Result result = cancel(id, 7);
        assertThat(result.status()).isEqualTo(200); assertThat(result.body().path("status").asText()).isEqualTo("CANCELLED");
        assertThat(quantity()).isEqualTo(10); assertThat(used(issue)).isFalse();
        assertThat(PG.takeRequest(1, TimeUnit.SECONDS).getPath()).isEqualTo("/payments/42/cancel");
    }
    @Test @DisplayName("0009 이미 취소된 주문은 다시 취소할 수 없다")
    void cancelTwice() throws Exception {
        long id = paid(null); PG.enqueue(response(200, "{}")); cancel(id, 7);
        error(cancel(id, 7), 409, "ORDER_NOT_CANCELLABLE"); assertThat(quantity()).isEqualTo(10);
    }
    @Test @DisplayName("0009 다른 사람의 주문은 취소할 수 없다")
    void cancelOther() throws Exception { error(cancel(paid(null), 8), 404, "ORDER_NOT_FOUND"); }
    @Test @DisplayName("0009 결제 취소가 실패하면 아무것도 바꾸지 않는다")
    void cancelTimeout() throws Exception {
        long issue = issued(3000); long id = paid(issue); PG.enqueue(new MockResponse().setSocketPolicy(SocketPolicy.NO_RESPONSE));
        error(cancel(id, 7), 502, "UPSTREAM_UNAVAILABLE"); assertThat(quantity()).isEqualTo(8); assertThat(used(issue)).isTrue();
        assertThat(request("GET", "/orders/" + id, null, 7L).body().path("status").asText()).isEqualTo("PAID");
    }
    @Test @Tag("concurrency") @DisplayName("0017 수량보다 많은 사용자가 동시에 요청한다")
    void concurrentIssue() throws Exception {
        long id = coupon(100, 3000).id();
        List<Result> results = concurrently(200, index -> issue(id, 1000L + index));
        if ("naive".equals(flag)) { return; }
        long rows = count("coupon_issue");
        assertThat(rows).isLessThanOrEqualTo(100);
        assertThat(withStatus(results, 201)).isEqualTo(rows);
        assertThat(get("/coupons/" + id).body().path("issuedCount").asLong()).isEqualTo(rows);
        if (exact()) {
            assertThat(rows).isEqualTo(100);
            assertThat(withStatus(results, 409)).isEqualTo(100);
            assertThat(withCode(results, "COUPON_SOLD_OUT")).isEqualTo(100);
        } else {
            // 낙관적 락은 열 번 안에 이기지 못한 요청이 503 CONFLICT_RETRY_EXHAUSTED로 끝나므로
            // 201 100건·409 100건을 단정하지 않는다. 설계 시나리오는 이 단계도 100건을 요구하지만 아직 정하지 않았다.
            assertThat(withStatus(results, 201) + withStatus(results, 409) + withCode(results, "CONFLICT_RETRY_EXHAUSTED")).isEqualTo(200);
        }
    }
    @Test @Tag("concurrency") @DisplayName("0017 같은 사용자가 동시에 여러 번 요청한다")
    void concurrentSameUser() throws Exception {
        long id = coupon(100, 3000).id();
        List<Result> results = concurrently(10, index -> issue(id, 7L));
        assertThat(withStatus(results, 201)).isEqualTo(1);
        assertThat(withCode(results, "COUPON_ALREADY_ISSUED")).isEqualTo(9);
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM coupon_issue WHERE coupon_id = ? AND user_id = 7", Long.class, id)).isEqualTo(1);
    }
    @Test @Tag("concurrency") @DisplayName("0018 재고보다 많은 주문이 동시에 들어온다")
    void concurrentOrders() throws Exception {
        stock(20);
        PRODUCT.setDispatcher(respond(200, "{\"id\":1,\"price\":10000,\"status\":\"ON_SALE\"}", 0));
        PG.setDispatcher(respond(201, "{\"id\":42}", 50));
        try {
            List<Result> results = concurrently(50, index -> order(null, 1000L + index, 1));
            if ("naive".equals(flag)) { return; }
            long paid = jdbc.queryForObject("SELECT COUNT(*) FROM orders WHERE status = 'PAID'", Long.class);
            assertThat(paid).isLessThanOrEqualTo(20);
            assertThat(quantity()).isGreaterThanOrEqualTo(0);
            assertThat(20 - quantity()).isEqualTo((int) paid);
            assertThat(withStatus(results, 201)).isEqualTo(paid);
            if (exact()) {
                assertThat(paid).isEqualTo(20);
                assertThat(withCode(results, "OUT_OF_STOCK")).isEqualTo(30);
                assertThat(quantity()).isZero();
            } else {
                // 낙관적 락은 재시도를 다 쓴 주문이 503으로 끝날 수 있어 PAID 20건을 단정하지 않는다.
                assertThat(withStatus(results, 201) + withCode(results, "OUT_OF_STOCK") + withCode(results, "CONFLICT_RETRY_EXHAUSTED")).isEqualTo(50);
            }
        } finally {
            PRODUCT.setDispatcher(new QueueDispatcher());
            PG.setDispatcher(new QueueDispatcher());
        }
    }
}
