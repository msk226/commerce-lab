package lab.commerce.productmeta.product.read.cache;

import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.micrometer.tagged.TaggedCircuitBreakerMetrics;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import java.util.function.Supplier;

// lab.t1.redis-circuit. 켜져 있으면 Redis 호출을 서킷 브레이커로 감싼다.
// 최근 100건 중 50% 이상 실패하면 5초 동안 Redis를 부르지 않고 CallNotPermittedException을 던진다.
// 호출하는 쪽은 다른 Redis 실패와 같이 DB로 넘어간다. 꺼져 있으면 그대로 부른다.
public class RedisCircuit {
    private final CircuitBreaker breaker;

    private RedisCircuit(CircuitBreaker breaker) { this.breaker = breaker; }

    public static RedisCircuit off() { return new RedisCircuit(null); }

    public static RedisCircuit on(MeterRegistry metrics) {
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .slidingWindowSize(100)
                .minimumNumberOfCalls(100)
                .failureRateThreshold(50)
                .waitDurationInOpenState(Duration.ofSeconds(5))
                .permittedNumberOfCallsInHalfOpenState(10)
                .build();
        CircuitBreakerRegistry registry = CircuitBreakerRegistry.of(config);
        TaggedCircuitBreakerMetrics.ofCircuitBreakerRegistry(registry).bindTo(metrics);
        return new RedisCircuit(registry.circuitBreaker("product-redis"));
    }

    public <T> T call(Supplier<T> redisCall) {
        return breaker == null ? redisCall.get() : breaker.executeSupplier(redisCall);
    }

    public void run(Runnable redisCall) {
        call(() -> {
            redisCall.run();
            return null;
        });
    }

    // 테스트와 측정 확인용. 꺼져 있으면 "DISABLED".
    public String state() { return breaker == null ? "DISABLED" : breaker.getState().name(); }
}
