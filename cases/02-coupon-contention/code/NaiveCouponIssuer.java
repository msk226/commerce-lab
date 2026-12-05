package lab.commerce.order.coupon.issue;

import lab.commerce.order.common.ApiException;
import lab.commerce.order.coupon.*;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

// 기준선: 중복 확인 → 읽기 → 수량 비교 → issuedCount++ (커밋 때 UPDATE) → INSERT. 락 없음.
public class NaiveCouponIssuer implements CouponIssuer {
    private final CouponRepository coupons;
    private final CouponIssueRepository issues;
    private final TransactionTemplate transaction;

    public NaiveCouponIssuer(CouponRepository coupons, CouponIssueRepository issues, PlatformTransactionManager transactionManager) {
        this.coupons = coupons;
        this.issues = issues;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @Override
    public CouponIssue issue(Long couponId, Long userId) {
        return transaction.execute(status -> {
            CouponIssues.requireNotIssued(issues, couponId, userId);
            Coupon coupon = coupons.findById(couponId).orElseThrow(() -> new ApiException(404, "COUPON_NOT_FOUND"));
            if (coupon.issuedCount >= coupon.totalQuantity) { throw new ApiException(409, "COUPON_SOLD_OUT"); }
            // INSERT를 먼저 내보낸다. issuedCount UPDATE는 커밋 때 나가서 쿠폰 행 락이 아주 짧다.
            CouponIssue issue = CouponIssues.insert(issues, couponId, userId);
            coupon.issuedCount++;
            return issue;
        });
    }
}
