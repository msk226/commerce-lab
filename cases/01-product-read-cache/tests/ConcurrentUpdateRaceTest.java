package lab.commerce.productmeta;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import lab.commerce.productmeta.product.ProductRepository;
import lab.commerce.productmeta.product.ProductRequest;
import lab.commerce.productmeta.product.ProductResponse;
import lab.commerce.productmeta.product.read.cache.ProductCacheCodec;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import static org.assertj.core.api.Assertions.assertThat;

// 같은 상품에 수정 두 건이 겹치는 경합을 순서를 고정해 만든다.
//   1) 수정 A가 DB에서 v1을 읽은 뒤 멈춘다
//   2) 수정 B가 v1을 읽고 v2로 커밋한다. 커밋 뒤 쓰기 때 교체가 B의 v2를 Redis에 넣는다
//   3) 멈췄던 A가 이어서 커밋한다
// @Version이 없으면 A도 v2로 커밋해 DB에는 A 값이 남고, 버전 비교 Lua는 같은 v2라 A 값을 버려 Redis에는 B 값이 남는다.
// @Version이 있으면 A의 UPDATE가 version=1 조건에 걸려 0건이 되고 409로 끝난다. DB와 Redis 모두 B 값이다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {"lab.t1.product-cache=redis", "lab.t1.cache-refresh=replace-on-write", "lab.t1.db-read-tx=off"})
class ConcurrentUpdateRaceTest extends ApiTestSupport {
    @DynamicPropertySource
    static void redis(DynamicPropertyRegistry registry) { RedisTestSupport.properties(registry); }

    // 켜 두면 다음 findById 한 번이 읽은 직후 멈춘다. 한 번 멈추면 스스로 꺼진다.
    static final AtomicBoolean PAUSE_NEXT_READ = new AtomicBoolean();
    static volatile CountDownLatch paused;
    static volatile CountDownLatch resume;

    @TestConfiguration
    static class PausingRepository {
        @Bean static BeanPostProcessor pauseProductReads() {
            return new BeanPostProcessor() {
                @Override public Object postProcessAfterInitialization(Object bean, String name) {
                    if (!(bean instanceof ProductRepository target)) { return bean; }
                    return Proxy.newProxyInstance(ProductRepository.class.getClassLoader(), new Class<?>[]{ProductRepository.class}, (proxy, method, args) -> {
                        Object result;
                        try { result = method.invoke(target, args); } catch (InvocationTargetException e) { throw e.getCause(); }
                        if (method.getName().equals("findById") && PAUSE_NEXT_READ.compareAndSet(true, false)) {
                            paused.countDown();
                            resume.await(10, TimeUnit.SECONDS);
                        }
                        return result;
                    });
                }
            };
        }
    }

    @Autowired RedisTemplate<String, byte[]> productRedisTemplate;
    @Autowired ProductCacheCodec codec;

    @BeforeEach void clearRedis() {
        try (var connection = productRedisTemplate.getConnectionFactory().getConnection()) {
            connection.serverCommands().flushDb();
        }
    }

    @Test @DisplayName("같은 상품에 수정 두 건이 겹쳐도 Redis와 DB 값이 같다")
    void redisMatchesDatabase() throws Exception {
        long id = post("/products", body(1000L)).id();
        paused = new CountDownLatch(1);
        resume = new CountDownLatch(1);
        PAUSE_NEXT_READ.set(true);

        CompletableFuture<Result> first = CompletableFuture.supplyAsync(() -> put(id, 2000L));
        assertThat(paused.await(10, TimeUnit.SECONDS)).isTrue();
        Result second = put(id, 3000L);
        resume.countDown();
        Result late = first.get(10, TimeUnit.SECONDS);

        Map<String, Object> row = jdbc.queryForMap("SELECT price, version FROM product WHERE id = ?", id);
        ProductResponse cached = codec.decode(productRedisTemplate.opsForValue().get(codec.key(id))).orElseThrow();
        System.out.printf("race: B=%d(v%s) A=%d(v%s) db=%s(v%s) redis=%d(v%d)%n",
                second.status(), second.body().path("version").asText(), late.status(), late.body().path("version").asText(),
                row.get("price"), row.get("version"), cached.price(), cached.version());

        assertThat(second.status()).isEqualTo(200);
        assertThat(cached.price()).isEqualTo(((Number) row.get("price")).longValue());
        assertThat(cached.version()).isEqualTo(((Number) row.get("version")).longValue());
        error(late, 409, "PRODUCT_VERSION_CONFLICT");
    }

    private Result put(long id, long price) {
        try { return request("PUT", "/products/" + id, body(price), null); } catch (Exception e) { throw new RuntimeException(e); }
    }

    private static ProductRequest body(long price) { return new ProductRequest("경합 상품", "브랜드", price, "ON_SALE", "설명"); }
}
