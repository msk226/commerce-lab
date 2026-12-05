package lab.commerce.productmeta;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Ticker;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import lab.commerce.productmeta.product.ProductResponse;
import lab.commerce.productmeta.product.ProductService;
import lab.commerce.productmeta.product.ProductRequest;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import lab.commerce.productmeta.product.read.cache.ProductCacheCodec;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = "lab.t1.product-cache=local-redis")
@Import(LocalProductScenariosTest.ClockConfiguration.class)
class LocalProductScenariosTest extends ProductScenariosTest {
    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) { RedisTestSupport.properties(registry); }

    static class FakeTicker implements Ticker {
        final AtomicLong nanos = new AtomicLong();
        @Override public long read() { return nanos.get(); }
        void advance(Duration duration) { nanos.addAndGet(duration.toNanos()); }
    }
    @TestConfiguration(proxyBeanMethods = false)
    static class ClockConfiguration {
        @Bean FakeTicker fakeTicker() { return new FakeTicker(); }
    }

    @Autowired FakeTicker ticker;
    @Autowired PlatformTransactionManager transactionManager;
    @Autowired ProductService service;
    @Autowired Cache<Long, Optional<ProductResponse>> productLocalCache;
    @Autowired RedisTemplate<String, byte[]> productRedisTemplate;
    @Autowired ProductCacheCodec codec;
    @Autowired MeterRegistry metrics;

    @BeforeEach void clearCaches() {
        productLocalCache.invalidateAll();
        try (var connection = productRedisTemplate.getConnectionFactory().getConnection()) {
            connection.serverCommands().flushDb();
        }
    }

    double metric(String result) {
        return metrics.get("lab.product.cache.requests").tags("layer", "redis", "result", result).counter().count();
    }

    @Test @DisplayName("0016 로컬에 있으면 Redis를 읽지 않는다")
    void localHit() throws Exception {
        long id = create();
        get("/products/" + id);
        productRedisTemplate.delete(codec.key(id));
        jdbc.update("UPDATE product SET price = 20000 WHERE id = ?", id);
        long borrows = metrics.get("hikaricp.connections.acquire").timer().count();
        Result result = get("/products/" + id);
        assertThat(result.status()).isEqualTo(200);
        assertThat(result.body().path("price").asLong()).isEqualTo(19000);
        assertThat(productRedisTemplate.hasKey(codec.key(id))).isFalse();
        assertThat(metrics.get("hikaricp.connections.acquire").timer().count()).isEqualTo(borrows);
        assertThat(metrics.get("cache.gets").tags("cache", "product-local", "result", "hit").functionCounter().count()).isPositive();
    }

    @Test @DisplayName("0016 같은 상품을 동시에 조회하면 아래 단계에는 한 번만 묻는다")
    void concurrentRead() throws Exception {
        long id = create();
        double misses = metric("miss");
        CountDownLatch ready = new CountDownLatch(50), start = new CountDownLatch(1);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<Result>> results = new ArrayList<>();
            for (int i = 0; i < 50; i++) {
                results.add(executor.submit(() -> {
                    ready.countDown();
                    start.await();
                    return get("/products/" + id);
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<Result> result : results) { assertThat(result.get(10, TimeUnit.SECONDS).status()).isEqualTo(200); }
        }
        assertThat(metric("miss") - misses).isEqualTo(1);
    }

    @Test @DisplayName("0016 30초가 지나면 로컬 값이 만료된다")
    void expires() throws Exception {
        long id = create();
        get("/products/" + id);
        jdbc.update("UPDATE product SET price = 20000 WHERE id = ?", id);
        ProductResponse fresh = json.treeToValue(get("/products/" + id).body(), ProductResponse.class);
        ProductResponse changed = new ProductResponse(fresh.id(), fresh.name(), fresh.brand(), 20000L,
                fresh.status(), fresh.description(), fresh.version(), fresh.createdAt(), fresh.updatedAt());
        productRedisTemplate.opsForValue().set(codec.key(id), codec.encode(Optional.of(changed)));
        ticker.advance(Duration.ofSeconds(29));
        assertThat(get("/products/" + id).body().path("price").asLong()).isEqualTo(19000);
        ticker.advance(Duration.ofSeconds(2));
        assertThat(get("/products/" + id).body().path("price").asLong()).isEqualTo(20000);
    }

    @Test @DisplayName("0016 여러 건 조회는 로컬에 없는 ID만 Redis에 묻는다")
    void partialLocalBatch() throws Exception {
        long first = create(), second = create(), third = create();
        get("/products/" + first);
        productRedisTemplate.delete(codec.key(first));
        double hits = metric("hit"), misses = metric("miss");
        Result result = get("/products?ids=" + first + "," + second + "," + third);
        assertThat(result.status()).isEqualTo(200);
        assertThat(result.body().valueStream().map(node -> node.path("id").asLong()).toList()).containsExactly(first, second, third);
        assertThat(metric("hit") - hits).isZero();
        assertThat(metric("miss") - misses).isEqualTo(2);
        assertThat(productRedisTemplate.hasKey(codec.key(first))).isFalse();
    }

    @Test @DisplayName("없는 상품도 로컬에 저장하고 DB와 Redis를 다시 읽지 않는다")
    void localNegative() throws Exception {
        error(get("/products/999999"), 404, "PRODUCT_NOT_FOUND");
        productRedisTemplate.delete(codec.key(999999L));
        double misses = metric("miss"), hits = metric("hit");
        long borrows = metrics.get("hikaricp.connections.acquire").timer().count();
        error(get("/products/999999"), 404, "PRODUCT_NOT_FOUND");
        assertThat(metric("miss")).isEqualTo(misses);
        assertThat(metric("hit")).isEqualTo(hits);
        assertThat(metrics.get("hikaricp.connections.acquire").timer().count()).isEqualTo(borrows);
    }

    @Test @DisplayName("롤백하면 로컬 캐시도 남긴다")
    void rollbackKeepsLocal() throws Exception {
        long id = create();
        get("/products/" + id);
        new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
            service.update(id, new ProductRequest("수정한 상품", "무밍", 15000L, "ON_SALE", "설명"));
            assertThat(productLocalCache.getIfPresent(id)).isPresent();
            status.setRollbackOnly();
        });
        assertThat(productLocalCache.getIfPresent(id)).isPresent();
        assertThat(productRedisTemplate.hasKey(codec.key(id))).isTrue();
        assertThat(get("/products/" + id).body().path("price").asLong()).isEqualTo(19000);
    }

    @Test @DisplayName("0016 수정하면 그 인스턴스의 로컬 캐시도 지워진다")
    void evictLocal() throws Exception {
        long id = create();
        get("/products/" + id);
        assertThat(request("PUT", "/products/" + id, product(15000, "ON_SALE"), null).status()).isEqualTo(200);
        assertThat(productLocalCache.getIfPresent(id)).isNull();
        assertThat(productRedisTemplate.hasKey(codec.key(id))).isFalse();
        assertThat(get("/products/" + id).body().path("price").asLong()).isEqualTo(15000);
    }
}
