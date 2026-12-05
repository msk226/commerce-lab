package lab.commerce.order.coupon.issue;

import lab.commerce.order.common.ApiException;
import lab.commerce.order.coupon.*;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

// 조건부 UPDATE: 수량 조건을 UPDATE 안에 넣는다. 읽기와 비교가 없고, 바뀐 행이 0이면 매진이다.
public class ConditionalCouponIssuer implements CouponIssuer {
    private final CouponRepository coupons;
    private final CouponIssueRepository issues;
    private final TransactionTemplate transaction;

    public ConditionalCouponIssuer(CouponRepository coupons, CouponIssueRepository issues, PlatformTransactionManager transactionManager) {
        this.coupons = coupons;
        this.issues = issues;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @Override
    public CouponIssue issue(Long couponId, Long userId) {
        return transaction.execute(status -> {
            CouponIssues.requireNotIssued(issues, couponId, userId);
            if (coupons.incrementIfAvailable(couponId) == 0) {
                // 바뀐 행이 0이면 매진이거나 쿠폰이 없다.
                throw coupons.existsById(couponId) ? new ApiException(409, "COUPON_SOLD_OUT") : new ApiException(404, "COUPON_NOT_FOUND");
            }
            return CouponIssues.insert(issues, couponId, userId);
        });
    }
}
