package lab.commerce.productmeta.product.refresh;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.nio.charset.StandardCharsets;
import java.util.Set;
import lab.commerce.productmeta.product.ProductRepository;
import lab.commerce.productmeta.product.read.DbProductReader;
import lab.commerce.productmeta.product.read.LocalProductCache;
import lab.commerce.productmeta.product.read.cache.ProductCacheCodec;
import lab.commerce.productmeta.product.read.cache.VersionedRedisWriter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.context.annotation.*;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.transaction.PlatformTransactionManager;
import tools.jackson.databind.ObjectMapper;

// lab.t1.cache-refresh와 lab.t1.local-sync로 캐시 갱신 소비자를 고른다.
@Configuration(proxyBeanMethods = false)
public class ProductRefreshConfiguration {
    static final Set<String> REFRESH = Set.of("evict-on-write", "kafka", "replace-on-write");
    static final Set<String> LOCAL_SYNC = Set.of("ttl", "kafka-replace", "kafka-evict", "redis-pubsub");

    // 맞지 않는 조합으로 엉뚱한 설정을 재는 일을 막는다. 이벤트를 잃는 발행 방식 위에서 반영을 재면 결과를 해석할 수 없어 cdc만 받는다.
    static void checkFlags(String cache, String refresh, String localSync, String publish) {
        if (!REFRESH.contains(refresh)) { throw new IllegalStateException("lab.t1.cache-refresh 값을 확인해 주세요: " + refresh); }
        if (!LOCAL_SYNC.contains(localSync)) { throw new IllegalStateException("lab.t1.local-sync 값을 확인해 주세요: " + localSync); }
        if ("kafka".equals(refresh) && !("redis".equals(cache) || "local-redis".equals(cache))) {
            throw new IllegalStateException("lab.t1.cache-refresh=kafka는 product-cache가 redis나 local-redis일 때만 씁니다: " + cache);
        }
        if ("replace-on-write".equals(refresh) && !("redis".equals(cache) || "local-redis".equals(cache))) {
            throw new IllegalStateException("lab.t1.cache-refresh=replace-on-write는 product-cache가 redis나 local-redis일 때만 씁니다: " + cache);
        }
        if ("kafka".equals(refresh) && !"cdc".equals(publish)) {
            throw new IllegalStateException("lab.t1.cache-refresh=kafka는 lab.t4.publish=cdc와 함께 씁니다: " + publish);
        }
        if (!"ttl".equals(localSync) && !("local-redis".equals(cache) && "kafka".equals(refresh))) {
            throw new IllegalStateException("lab.t1.local-sync=" + localSync + "는 product-cache=local-redis, cache-refresh=kafka와 함께 씁니다");
        }
    }

    @Bean
    Gauge productRefreshModeGauge(MeterRegistry registry,
            @Value("${lab.t1.product-cache:none}") String cache, @Value("${lab.t1.cache-refresh:evict-on-write}") String refresh,
            @Value("${lab.t1.local-sync:ttl}") String localSync, @Value("${lab.t4.publish:none}") String publish) {
        checkFlags(cache, refresh, localSync, publish);
        return Gauge.builder("lab.t1.refresh", () -> 1).tag("refresh", refresh).tag("local", localSync).register(registry);
    }

    // cdc 발행은 Kafka 연결을 만들지 않으므로 소비자가 쓸 Kafka 설정을 여기서 가져온다.
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnExpression("'${lab.t1.cache-refresh:evict-on-write}' == 'kafka'")
    @Import(KafkaAutoConfiguration.class)
    static class KafkaRefreshConfiguration {
        @Bean
        ProductCacheRefresher productCacheRefresher(ObjectMapper json, ProductRepository products, PlatformTransactionManager transactionManager,
                ProductCacheCodec codec, VersionedRedisWriter writer, RedisTemplate<String, byte[]> productRedisTemplate,
                @Value("${lab.t1.local-sync:ttl}") String localSync, MeterRegistry metrics) {
            return new ProductCacheRefresher(json, new DbProductReader(products, transactionManager), codec, writer,
                    productRedisTemplate, "redis-pubsub".equals(localSync), metrics);
        }
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnExpression("'${lab.t1.local-sync:ttl}' == 'kafka-replace' or '${lab.t1.local-sync:ttl}' == 'kafka-evict'")
    static class KafkaLocalSyncConfiguration {
        @Bean
        LocalSyncListener localSyncListener(ObjectMapper json, LocalProductCache local,
                @Value("${lab.t1.local-sync}") String localSync, MeterRegistry metrics) {
            return new LocalSyncListener(json, local, "kafka-replace".equals(localSync), metrics);
        }
    }

    // Redis를 갱신한 소비자가 채널에 "<상품 ID>:<버전>"을 알리면 받아서 지운다. 연결이 끊긴 동안의 알림은 잃는다.
    // 구독은 앱이 다 뜬 뒤에 열고, 실패하면 1초 간격으로 다시 시도한다. 시작할 때 바로 구독하면 Redis에 한 번 못 붙는 것만으로
    // 앱 시작이 실패했다.
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnExpression("'${lab.t1.local-sync:ttl}' == 'redis-pubsub'")
    static class PubSubLocalSyncConfiguration {
        private static final Logger log = LoggerFactory.getLogger(PubSubLocalSyncConfiguration.class);

        @Bean
        RedisMessageListenerContainer productLocalEvictListener(RedisConnectionFactory connections, LocalProductCache local, MeterRegistry metrics) {
            RedisMessageListenerContainer container = new RedisMessageListenerContainer();
            container.setConnectionFactory(connections);
            container.setAutoStartup(false);
            container.addMessageListener((message, pattern) -> {
                String body = new String(message.getBody(), StandardCharsets.UTF_8);
                local.evictLocal(Long.parseLong(body.substring(0, body.indexOf(':'))));
                metrics.counter("lab.t1.local-sync.events", "mode", "redis-pubsub").increment();
            }, new ChannelTopic(ProductCacheRefresher.EVICT_CHANNEL));
            return container;
        }

        @Bean
        ApplicationListener<ApplicationReadyEvent> productLocalEvictListenerStarter(RedisMessageListenerContainer productLocalEvictListener) {
            return event -> Thread.ofVirtual().name("local-evict-subscribe").start(() -> {
                // 구독에 실패해도 컨테이너는 실행 중(isRunning)으로 남는다. 실제로 구독하고 있는지(isListening)로 판단하고,
                // 실패하면 멈춘 뒤 다시 시작한다. isRunning으로 판단했을 때 인스턴스 하나가 구독 없이 남았다.
                for (int attempt = 1; !productLocalEvictListener.isListening(); attempt++) {
                    try {
                        productLocalEvictListener.start();
                        if (productLocalEvictListener.isListening()) {
                            log.info("Redis 채널 {} 구독 시작 ({}번째 시도)", ProductCacheRefresher.EVICT_CHANNEL, attempt);
                            return;
                        }
                    } catch (RuntimeException e) {
                        log.warn("Redis 채널 구독 실패, 1초 뒤 다시 시도 ({}번째): {}", attempt, e.getMessage());
                    }
                    productLocalEvictListener.stop();
                    try { Thread.sleep(1000); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); return; }
                }
            });
        }
    }
}
