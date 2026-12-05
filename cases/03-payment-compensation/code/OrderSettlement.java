package lab.commerce.order.placement;

import java.time.LocalDateTime;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;
import lab.commerce.order.client.CommerceClient;
import lab.commerce.order.common.ApiException;
import lab.commerce.order.contention.ContentionMetrics;
import lab.commerce.order.coupon.*;
import lab.commerce.order.order.Order;
import lab.commerce.order.order.OrderController;
import lab.commerce.order.order.OrderRepository;
import lab.commerce.order.stock.StockRepository;
import lab.commerce.order.stock.StockRestorer;
import lab.commerce.order.stock.decrement.StockDecrementer;

// split 흐름의 DB 쪽 단계. 각 메서드가 트랜잭션 하나다.
// 복구 작업이 자기 트랜잭션 안에서 부르면 그 트랜잭션에 합류한다.
@Component
public class OrderSettlement {
    private final OrderRepository orders;
    private final StockRepository stocks;
    private final StockRestorer restorer;
    private final CouponRepository coupons;
    private final CouponIssueRepository issues;
    private final StockDecrementer decrementer;
    private final ContentionMetrics metrics;

    public OrderSettlement(OrderRepository orders, StockRepository stocks, CouponRepository coupons,
            CouponIssueRepository issues, StockDecrementer decrementer, ContentionMetrics metrics, StockRestorer restorer) {
        this.restorer = restorer;
        this.orders = orders;
        this.stocks = stocks;
        this.coupons = coupons;
        this.issues = issues;
        this.decrementer = decrementer;
        this.metrics = metrics;
    }

    // 트랜잭션 1: 재고 차감, 쿠폰 사용, 주문 PENDING INSERT. 상품 API는 이 앞에서 이미 불렀다.
    @Transactional
    public Order reserve(Long userId, OrderController.Request request, CommerceClient.Product product) {
        try {
            decrementer.decrement(request.productId(), request.quantity());
        } catch (ApiException e) {
            if ("OUT_OF_STOCK".equals(e.code)) { metrics.attempt("stock", "sold_out"); }
            throw e;
        }
        metrics.attempt("stock", "success");
        long discount = 0;
        if (request.couponIssueId() != null) {
            CouponIssue issue = issues.findById(request.couponIssueId())
                    .filter(value -> value.userId.equals(userId))
                    .orElseThrow(() -> new ApiException(404, "COUPON_ISSUE_NOT_FOUND"));
            if (issue.usedAt != null) { throw new ApiException(409, "COUPON_ALREADY_USED"); }
            issue.usedAt = LocalDateTime.now();
            discount = coupons.findById(issue.couponId).orElseThrow().discountAmount;
        }
        long amount;
        try {
            amount = Math.subtractExact(Math.multiplyExact(product.price(), (long) request.quantity()), discount);
        } catch (ArithmeticException exception) {
            throw new ApiException(400, "INVALID_REQUEST");
        }
        if (amount < 1) { throw new ApiException(400, "INVALID_REQUEST"); }
        Order order = new Order();
        order.userId = userId;
        order.productId = request.productId();
        order.quantity = request.quantity();
        order.unitPrice = product.price();
        order.discountAmount = discount;
        order.paymentAmount = amount;
        order.couponIssueId = request.couponIssueId();
        order.status = "PENDING";
        order.createdAt = LocalDateTime.now();
        order.updatedAt = order.createdAt;
        return orders.save(order);
    }

    // 트랜잭션 2: 승인 반영. PENDING이 아니면 이미 누가 정리한 주문이라 그대로 돌려준다.
    @Transactional
    public Order markPaid(Long orderId, Long paymentId) {
        Order order = orders.findById(orderId).orElseThrow();
        if (!"PENDING".equals(order.status)) { return order; }
        order.paymentId = paymentId;
        order.status = "PAID";
        order.updatedAt = LocalDateTime.now();
        return order;
    }

    // 트랜잭션 2: 거절 또는 결제 없음 확인. 재고는 한 문장으로, 쿠폰은 used_at을 비워 되돌린다.
    // GAP-4: redis 경합 단계에서는 Redis 재고도 되돌려야 하나? 결제 측정은 conditional만 쓰므로 지금은 DB만 되돌린다.
    @Transactional
    public Order markFailed(Long orderId) {
        Order order = orders.findById(orderId).orElseThrow();
        if (!"PENDING".equals(order.status)) { return order; }
        restorer.restore(order.productId, order.quantity);
        if (order.couponIssueId != null) {
            issues.findById(order.couponIssueId).orElseThrow().usedAt = null;
        }
        order.status = "FAILED";
        order.updatedAt = LocalDateTime.now();
        return order;
    }
}
