package lab.commerce.order.coupon.issue;

import lab.commerce.order.common.ApiException;
import lab.commerce.order.contention.ConflictRetry;
import lab.commerce.order.contention.OptimisticConflictException;
import lab.commerce.order.coupon.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

// 낙관적 락: 쿠폰과 version을 읽고, version이 같을 때만 UPDATE한다. 0행이면 트랜잭션을 버리고 바깥에서 다시 한다.
// version은 엔티티에 @Version으로 매핑하지 않는다. 매핑하면 다른 단계의 UPDATE에도 버전 검사가 붙기 때문이다.
public class OptimisticCouponIssuer implements CouponIssuer {
    private record Row(int issuedCount, int totalQuantity, long version) {}

    private final CouponIssueRepository issues;
    private final JdbcTemplate jdbc;
    private final ConflictRetry retry;
    private final TransactionTemplate transaction;

    public OptimisticCouponIssuer(CouponIssueRepository issues, JdbcTemplate jdbc, ConflictRetry retry, PlatformTransactionManager transactionManager) {
        this.issues = issues;
        this.jdbc = jdbc;
        this.retry = retry;
        this.transaction = new TransactionTemplate(transactionManager);
    }

    @Override
    public CouponIssue issue(Long couponId, Long userId) {
        return retry.run("coupon", () -> transaction.execute(status -> attempt(couponId, userId)));
    }

    private CouponIssue attempt(Long couponId, Long userId) {
        Row row = jdbc.query("SELECT issued_count, total_quantity, version FROM coupon WHERE id = ?",
                rs -> rs.next() ? new Row(rs.getInt(1), rs.getInt(2), rs.getLong(3)) : null, couponId);
        if (row == null) { throw new ApiException(404, "COUPON_NOT_FOUND"); }
        CouponIssues.requireNotIssued(issues, couponId, userId);
        if (row.issuedCount() >= row.totalQuantity()) { throw new ApiException(409, "COUPON_SOLD_OUT"); }
        int updated = jdbc.update("UPDATE coupon SET issued_count = ?, version = version + 1 WHERE id = ? AND version = ?",
                row.issuedCount() + 1, couponId, row.version());
        if (updated == 0) { throw new OptimisticConflictException(); }
        return CouponIssues.insert(issues, couponId, userId);
    }
}
