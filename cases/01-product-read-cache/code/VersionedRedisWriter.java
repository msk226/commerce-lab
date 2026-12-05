package lab.commerce.productmeta.product.read.cache;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;

// 저장된 값의 version보다 클 때만 SET한다. lab.t1.cache-refresh=kafka에서 소비자와 조회 경로의 채우기가 함께 쓴다.
// 없는 상품 표시값(0x00)은 버전 0으로 보고, 풀 수 없는 값은 덮는다.
public class VersionedRedisWriter {
    static final String SCRIPT = """
            local current = redis.call('GET', KEYS[1])
            if current and current ~= '\\0' then
              local ok, decoded = pcall(cjson.decode, current)
              if ok and type(decoded) == 'table' and tonumber(decoded.version) and tonumber(decoded.version) >= tonumber(ARGV[2]) then
                return 0
              end
            end
            redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
            return 1
            """;
    private final RedisTemplate<String, byte[]> redis;
    private final DefaultRedisScript<Long> script = new DefaultRedisScript<>(SCRIPT, Long.class);

    public VersionedRedisWriter(RedisTemplate<String, byte[]> redis) { this.redis = redis; }

    // 썼으면 true, 이미 같거나 더 새 버전이 있어 건너뛰었으면 false.
    public boolean write(String key, byte[] value, long version, Duration ttl) {
        Long result = redis.execute(script, List.of(key), value, bytes(Long.toString(version)), bytes(Long.toString(Math.max(1, ttl.toSeconds()))));
        return result != null && result == 1L;
    }

    private static byte[] bytes(String value) { return value.getBytes(StandardCharsets.UTF_8); }
}
