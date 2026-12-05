package lab.commerce.productmeta;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import lab.commerce.productmeta.product.ProductResponse;
import lab.commerce.productmeta.product.read.cache.ProductCacheCodec;
import lab.commerce.productmeta.product.read.cache.VersionedRedisWriter;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import static org.assertj.core.api.Assertions.assertThat;

// 이벤트를 받아 Redis를 버전 비교로 갱신한다.
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        "lab.t1.product-cache=local-redis", "lab.t1.cache-refresh=kafka", "lab.t4.publish=cdc", "lab.instance-id=refresh-m5", "lab.t1.refresh-group=cache-refresh-m5"})
class KafkaRefreshScenariosTest extends ApiTestSupport {
    @DynamicPropertySource
    static void containers(DynamicPropertyRegistry registry) {
        RedisTestSupport.properties(registry);
        KafkaTestSupport.properties(registry);
    }

    @Autowired RedisTemplate<String, byte[]> productRedisTemplate;
    @Autowired ProductCacheCodec codec;
    @Autowired VersionedRedisWriter writer;
    @Autowired MeterRegistry metrics;
    @Autowired KafkaListenerEndpointRegistry listeners;

    @BeforeEach void ready() { RefreshTestSupport.awaitAssignment(listeners); }

    Map<String, Object> product(long price) {
        return Map.of("name", "기본 티셔츠", "brand", "무밍", "price", price, "status", "ON_SALE", "description", "설명");
    }

    long redisVersion(long id) {
        byte[] value = productRedisTemplate.opsForValue().get(codec.key(id));
        return value == null ? -1 : codec.decode(value).map(ProductResponse::version).orElse(0L);
    }

    double events(String result) {
        var counter = metrics.find("lab.t1.refresh.events").tag("result", result).counter();
        return counter == null ? 0 : counter.count();
    }

    @Test @DisplayName("0026 이벤트가 오면 Redis에 새 값이 들어간다")
    void refreshesRedis() throws Exception {
        long id = post("/products", product(10000)).id();
        get("/products/" + id);
        assertThat(redisVersion(id)).isEqualTo(1);
        assertThat(request("PUT", "/products/" + id, product(12000), null).status()).isEqualTo(200);
        String payload = jdbc.queryForObject("SELECT payload FROM outbox WHERE aggregate_id = ? ORDER BY id DESC LIMIT 1", String.class, id);
        RefreshTestSupport.send(id, payload);
        RefreshTestSupport.await(Duration.ofSeconds(10), () -> redisVersion(id) == 2);
        assertThat(codec.decode(productRedisTemplate.opsForValue().get(codec.key(id))).orElseThrow().price()).isEqualTo(12000);
    }

    @Test @DisplayName("0026 조회 경로도 버전 비교로 채워 옛 값이 새 값을 덮지 않는다")
    void fillUsesVersion() throws Exception {
        long id = post("/products", product(10000)).id();
        ProductResponse newer = new ProductResponse(id, "기본 티셔츠", "무밍", 15000L, "ON_SALE", "설명", 5L, null, null);
        writer.write(codec.key(id), codec.encode(Optional.of(newer)), 5, Duration.ofMinutes(1));
        // DB는 버전 1이다. 로컬 캐시가 비어 있어 Redis를 읽고, 거기 버전 5가 있으면 그대로 쓴다.
        assertThat(get("/products/" + id).body().path("version").asLong()).isEqualTo(5);
        productRedisTemplate.delete(codec.key(id));
        writer.write(codec.key(id), codec.encode(Optional.of(newer)), 5, Duration.ofMinutes(1));
        assertThat(writer.write(codec.key(id), codec.encode(Optional.of(newer)), 1, Duration.ofMinutes(1))).isFalse();
        assertThat(redisVersion(id)).isEqualTo(5);
    }

    @Test @DisplayName("0026 DB에 아직 새 버전이 없으면 다시 하고 끝내 DLT로 보낸다")
    void retriesThenDlt() throws Exception {
        long id = post("/products", product(10000)).id();
        double retries = events("retry"), dlt = events("dlt");
        RefreshTestSupport.send(id, RefreshTestSupport.event(id, 5));
        RefreshTestSupport.await(Duration.ofSeconds(30), () -> events("dlt") > dlt);
        assertThat(events("retry") - retries).isGreaterThanOrEqualTo(4);
        assertThat(redisVersion(id)).isLessThan(5);
    }
}
