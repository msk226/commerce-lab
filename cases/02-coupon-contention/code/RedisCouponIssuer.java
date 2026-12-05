package lab.commerce.order.coupon.issue;

import lab.commerce.order.common.ApiException;
import lab.commerce.order.contention.ContentionMetrics;
import lab.commerce.order.contention.ContentionRedis;
import lab.commerce.order.coupon.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

// Redis Lua: 트랜잭션 밖에서 Lua로 중복·수량을 한 번에 확인한다. 통과한 요청만 DB에 쓴다.
// DB 쓰기가 실패하면 되돌림 스크립트로 Redis를 원래대로 돌린다.
// 되돌리기 전에 앱이 죽으면 Redis와 DB가 어긋난다. 이 건수는 검사 SQL과 Redis 값 대조로 센다.
public class RedisCouponIssuer implements CouponIssuer {
    private static final Logger log = LoggerFactory.getLogger(RedisCouponIssuer.class);
    private final CouponRepository coupons;
    private final CouponIssueRepository issues;
    private final ContentionRedis redis;
    private final ContentionMetrics metrics;
    private final TransactionTemplate transaction;

    public RedisCouponIssuer(CouponRepository coupons, CouponIssueRepository issues, ContentionRedis redis,
            ContentionMetrics metrics, PlatformTransactionManager transactionManager) {
        this.coupons = coupons;
        this.issues = issues;
        this.redis = redis;
        this.metrics = metrics;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @Override
    public CouponIssue issue(Long couponId, Long userId) {
        switch (redis.issueCoupon(couponId, userId)) {
            case ContentionRedis.PASS -> { }
            case ContentionRedis.SOLD_OUT -> throw new ApiException(409, "COUPON_SOLD_OUT");
            case ContentionRedis.ALREADY_ISSUED -> throw new ApiException(409, "COUPON_ALREADY_ISSUED");
            default -> throw keyMissing(couponId);
        }
        try {
            return transaction.execute(status -> {
                if (coupons.increment(couponId) == 0) { throw new ApiException(404, "COUPON_NOT_FOUND"); }
                return CouponIssues.insert(issues, couponId, userId);
            });
        } catch (RuntimeException e) {
            compensate(couponId, userId);
            throw e;
        }
    }

    // Redis에 키가 없다. 쿠폰이 없으면 404, 있으면 Redis가 비었으니 503이다.
    private ApiException keyMissing(Long couponId) {
        if (!coupons.existsById(couponId)) { return new ApiException(404, "COUPON_NOT_FOUND"); }
        // Redis가 빈 것은 Redis 장애와 같은 성격이라 같은 code를 쓴다.
        return new ApiException(503, "CONTENTION_BACKEND_UNAVAILABLE");
    }

    private void compensate(Long couponId, Long userId) {
        try {
            redis.compensateCoupon(couponId, userId);
            metrics.compensation("coupon");
        } catch (RuntimeException e) {
            log.warn("쿠폰 Redis 되돌림 실패: couponId={}, userId={}", couponId, userId, e);
        }
    }
}
