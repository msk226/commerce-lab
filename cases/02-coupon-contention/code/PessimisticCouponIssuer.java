package lab.commerce.order.coupon.issue;

import lab.commerce.order.common.ApiException;
import lab.commerce.order.coupon.*;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

// 비관적 락: 쿠폰을 SELECT ... FOR UPDATE로 읽는다. 행 락을 읽는 순간부터 커밋까지 잡는다.
public class PessimisticCouponIssuer implements CouponIssuer {
    private final CouponRepository coupons;
    private final CouponIssueRepository issues;
    private final TransactionTemplate transaction;

    public PessimisticCouponIssuer(CouponRepository coupons, CouponIssueRepository issues, PlatformTransactionManager transactionManager) {
        this.coupons = coupons;
        this.issues = issues;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @Override
    public CouponIssue issue(Long couponId, Long userId) {
        return transaction.execute(status -> {
            Coupon coupon = coupons.findByIdForUpdate(couponId).orElseThrow(() -> new ApiException(404, "COUPON_NOT_FOUND"));
            CouponIssues.requireNotIssued(issues, couponId, userId);
            if (coupon.issuedCount >= coupon.totalQuantity) { throw new ApiException(409, "COUPON_SOLD_OUT"); }
            coupon.issuedCount++;
            return CouponIssues.insert(issues, couponId, userId);
        });
    }
}
