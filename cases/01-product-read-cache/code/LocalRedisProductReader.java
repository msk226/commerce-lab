package lab.commerce.productmeta.product.read;

import com.github.benmanes.caffeine.cache.Cache;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import lab.commerce.productmeta.product.ProductResponse;
import lab.commerce.productmeta.product.read.cache.ProductCacheCodec;
import lab.commerce.productmeta.product.read.cache.ProductCacheMetrics;

public class LocalRedisProductReader implements ProductReader, LocalProductCache {
    private final RedisProductReader redis;
    private final Cache<Long, Optional<ProductResponse>> local;
    private final ProductCacheCodec codec;
    private final ProductCacheMetrics metrics;
    // 지금 로더가 돌고 있는 상품 ID. 묶인 로드(single-flight) 수를 근사로 세는 데만 쓴다.
    private final Set<Long> loading = ConcurrentHashMap.newKeySet();

    public LocalRedisProductReader(RedisProductReader redis, Cache<Long, Optional<ProductResponse>> local,
            ProductCacheCodec codec, ProductCacheMetrics metrics) {
        this.redis = redis;
        this.local = local;
        this.codec = codec;
        this.metrics = metrics;
    }

    @Override
    public void evictLocal(Long id) { local.invalidate(id); }

    @Override
    public void replaceLocal(Long id, long version) {
        byte[] value = redis.peekEncoded(id);
        if (value != null) {
            try {
                Optional<ProductResponse> product = codec.decode(value);
                if (product.map(ProductResponse::version).orElse(0L) >= version) {
                    local.put(id, product);
                    return;
                }
            } catch (RuntimeException e) {
                // 풀 수 없는 값이면 지우는 것으로 대신한다.
            }
        }
        local.invalidate(id);
    }

    @Override
    public Optional<ProductResponse> findById(Long id) {
        AtomicBoolean loaded = new AtomicBoolean();
        boolean sawLoading = loading.contains(id);
        Optional<ProductResponse> product;
        try {
            product = local.get(id, key -> {
                loaded.set(true);
                loading.add(key);
                try {
                    return redis.findById(key);
                } finally {
                    loading.remove(key);
                }
            });
        } catch (RuntimeException e) {
            metrics.record("local", "error");
            throw e;
        }
        metrics.record("local", loaded.get() ? "miss" : "hit");
        // 들어올 때 다른 요청이 같은 상품을 읽고 있었고 내가 로더를 돌리지 않았으면, 그 로드를 기다려 받은 것으로 센다.
        // 표시를 세우기 전·지운 뒤의 짧은 틈은 놓치므로 실제보다 적게 셀 수 있다 (근사).
        if (!loaded.get() && sawLoading) { metrics.coalesced(); }
        return product;
    }

    @Override
    public Map<Long, Optional<ProductResponse>> findAllById(Set<Long> ids) {
        Set<Long> missing = new HashSet<>();
        Map<Long, Optional<ProductResponse>> found;
        try {
            found = local.getAll(ids, keys -> {
                missing.addAll(keys);
                return redis.findAllById(new LinkedHashSet<>(keys));
            });
        } catch (RuntimeException e) {
            metrics.record("local", "error", ids.size());
            throw e;
        }
        metrics.record("local", "miss", missing.size());
        metrics.record("local", "hit", ids.size() - missing.size());
        return found;
    }

    @Override
    public void evict(Long id) {
        redis.evict(id);
        local.invalidate(id);
    }

    @Override
    public void replace(ProductResponse updated) {
        redis.replace(updated);
        local.invalidate(updated.id());
    }
}
