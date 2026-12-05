package lab.commerce.productmeta.product.read;

import java.util.*;
import java.util.function.Supplier;
import lab.commerce.productmeta.product.ProductResponse;
import lab.commerce.productmeta.product.read.cache.CacheErrorLog;
import lab.commerce.productmeta.product.read.cache.ProductCacheCodec;
import lab.commerce.productmeta.product.read.cache.ProductCacheMetrics;
import lab.commerce.productmeta.product.read.cache.RedisCircuit;
import lab.commerce.productmeta.product.read.cache.RedisMissLock;
import lab.commerce.productmeta.product.read.cache.VersionedRedisWriter;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.types.Expiration;
import org.springframework.data.redis.connection.RedisStringCommands.SetOption;

public class RedisProductReader implements ProductReader {
    private final ProductReader database;
    private final RedisTemplate<String, byte[]> redis;
    private final ProductCacheCodec codec;
    private final ProductCacheMetrics metrics;
    private final CacheErrorLog log;
    private final VersionedRedisWriter versioned;
    private final RedisCircuit circuit;
    private final RedisMissLock missLock;

    public RedisProductReader(ProductReader database, RedisTemplate<String, byte[]> redis,
            ProductCacheCodec codec, ProductCacheMetrics metrics, CacheErrorLog log) {
        this(database, redis, codec, metrics, log, null);
    }

    // versioned가 있으면(lab.t1.cache-refresh=kafka) 캐시 채우기도 버전 비교로 한다. 늦게 끝난 조회가 새 값을 덮지 못한다.
    public RedisProductReader(ProductReader database, RedisTemplate<String, byte[]> redis,
            ProductCacheCodec codec, ProductCacheMetrics metrics, CacheErrorLog log, VersionedRedisWriter versioned) {
        this(database, redis, codec, metrics, log, versioned, RedisCircuit.off());
    }

    // circuit이 켜져 있으면 Redis가 계속 실패할 때 Redis를 건너뛰고 바로 DB로 간다.
    public RedisProductReader(ProductReader database, RedisTemplate<String, byte[]> redis, ProductCacheCodec codec,
            ProductCacheMetrics metrics, CacheErrorLog log, VersionedRedisWriter versioned, RedisCircuit circuit) {
        this(database, redis, codec, metrics, log, versioned, circuit, null);
    }

    // missLock이 있으면(lab.t1.stampede=lock) Redis에 없을 때 락을 잡은 요청만 DB를 읽는다.
    public RedisProductReader(ProductReader database, RedisTemplate<String, byte[]> redis, ProductCacheCodec codec,
            ProductCacheMetrics metrics, CacheErrorLog log, VersionedRedisWriter versioned, RedisCircuit circuit, RedisMissLock missLock) {
        this.missLock = missLock;
        this.circuit = circuit;
        this.database = database;
        this.redis = redis;
        this.codec = codec;
        this.metrics = metrics;
        this.log = log;
        this.versioned = versioned;
    }

    private void store(Long id, Optional<ProductResponse> product, byte[] encoded) {
        if (versioned == null) {
            circuit.run(() -> redis.opsForValue().set(codec.key(id), encoded, codec.ttl(product)));
        } else {
            circuit.run(() -> versioned.write(codec.key(id), encoded, product.map(ProductResponse::version).orElse(0L), codec.ttl(product)));
        }
    }

    // Redis에 있는 값만 본다. DB로 넘어가지 않는다. 없거나 실패하면 null (로컬 캐시 교체용).
    public byte[] peekEncoded(Long id) {
        try {
            return circuit.call(() -> redis.opsForValue().get(codec.key(id)));
        } catch (RuntimeException e) {
            failure(e, 1);
            return null;
        }
    }

    @Override
    public Optional<ProductResponse> findById(Long id) {
        byte[] value;
        try {
            value = circuit.call(() -> redis.opsForValue().get(codec.key(id)));
        } catch (RuntimeException e) {
            failure(e, 1);
            return database.findById(id);
        }
        boolean error = false;
        if (value != null) {
            try {
                Optional<ProductResponse> product = codec.decode(value);
                metrics.record("redis", "hit");
                return product;
            } catch (RuntimeException e) {
                discard(id, e);
                error = true;
            }
        }
        boolean[] storeFailed = {false};
        Supplier<Optional<ProductResponse>> load = () -> {
            Optional<ProductResponse> loaded = database.findById(id);
            try {
                store(id, loaded, codec.encode(loaded));
            } catch (RuntimeException e) {
                log.warn("상품 Redis 캐시 저장 실패: id={}", e, id);
                storeFailed[0] = true;
            }
            return loaded;
        };
        Optional<ProductResponse> product = missLock == null || error ? load.get() : missLock.load(codec.key(id), codec::decode, load);
        metrics.record("redis", error || storeFailed[0] ? "error" : "miss");
        return product;
    }

    // 값을 풀지 않고 Redis 바이트를 그대로 돌려준다. 없는 상품은 표시값이다 (json 모드).
    public byte[] findEncodedById(Long id) {
        byte[] value;
        try {
            value = circuit.call(() -> redis.opsForValue().get(codec.key(id)));
        } catch (RuntimeException e) {
            failure(e, 1);
            return codec.encode(database.findById(id));
        }
        if (value != null) {
            metrics.record("redis", "hit");
            return value;
        }
        Optional<ProductResponse> product = database.findById(id);
        byte[] encoded = codec.encode(product);
        boolean error = false;
        try {
            store(id, product, encoded);
        } catch (RuntimeException e) {
            log.warn("상품 Redis 캐시 저장 실패: id={}", e, id);
            error = true;
        }
        metrics.record("redis", error ? "error" : "miss");
        return encoded;
    }

    @Override
    public Map<Long, Optional<ProductResponse>> findAllById(Set<Long> ids) {
        if (ids.isEmpty()) { return Map.of(); }
        List<Long> ordered = new ArrayList<>(ids);
        List<byte[]> values;
        try {
            values = circuit.call(() -> redis.opsForValue().multiGet(ordered.stream().map(codec::key).toList()));
        } catch (RuntimeException e) {
            failure(e, ids.size());
            return database.findAllById(ids);
        }
        Map<Long, Optional<ProductResponse>> found = new LinkedHashMap<>();
        Set<Long> missing = new LinkedHashSet<>();
        Set<Long> errors = new HashSet<>();
        for (int i = 0; i < ordered.size(); i++) {
            Long id = ordered.get(i);
            byte[] value = values.get(i);
            if (value != null) {
                try {
                    found.put(id, codec.decode(value));
                    metrics.record("redis", "hit");
                    continue;
                } catch (RuntimeException e) {
                    discard(id, e);
                    errors.add(id);
                }
            }
            missing.add(id);
        }
        if (!missing.isEmpty()) {
            Map<Long, Optional<ProductResponse>> loaded = database.findAllById(missing);
            found.putAll(loaded);
            try {
                if (versioned != null) {
                    loaded.forEach((id, product) -> store(id, product, codec.encode(product)));
                } else {
                    circuit.call(() -> redis.executePipelined((RedisCallback<Object>) connection -> {
                        loaded.forEach((id, product) -> connection.stringCommands().set(
                                redis.getStringSerializer().serialize(codec.key(id)), codec.encode(product),
                                Expiration.seconds(codec.ttl(product).toSeconds()), SetOption.UPSERT));
                        return null;
                    }));
                }
            } catch (RuntimeException e) {
                log.warn("상품 Redis 캐시 일괄 저장 실패", e);
                errors.addAll(missing);
            }
            metrics.record("redis", "miss", missing.size() - errors.size());
            metrics.record("redis", "error", errors.size());
        }
        return found;
    }

    // 버전 비교 쓰기가 있으면(kafka·replace-on-write) 지우지 않고 새 값을 넣는다. 지운 직후 늦게 끝난 조회가 옛 값을
    // 넣어도, 이미 있는 새 버전보다 작아 버전 비교에 막힌다. 없으면 지금처럼 지운다.
    @Override
    public void replace(ProductResponse updated) {
        if (versioned == null) {
            evict(updated.id());
            return;
        }
        Optional<ProductResponse> product = Optional.of(updated);
        try {
            store(updated.id(), product, codec.encode(product));
        } catch (RuntimeException e) {
            metrics.record("redis", "error");
            log.warn("상품 Redis 캐시 교체 실패: id={}", e, updated.id());
        }
    }

    @Override
    public void evict(Long id) {
        try {
            circuit.call(() -> redis.delete(codec.key(id)));
        } catch (RuntimeException e) {
            metrics.record("redis", "error");
            log.warn("상품 Redis 캐시 삭제 실패: id={}", e, id);
        }
    }

    private void discard(Long id, RuntimeException e) {
        log.warn("상품 캐시 역직렬화 실패: id={}", e, id);
        try {
            circuit.call(() -> redis.delete(codec.key(id)));
        } catch (RuntimeException deleteError) {
            log.warn("상품 Redis 캐시 삭제 실패: id={}", deleteError, id);
        }
    }

    private void failure(RuntimeException e, int count) {
        metrics.record("redis", "error", count);
        log.warn("상품 Redis 캐시 오류: DB 조회로 넘어갑니다", e);
    }
}
