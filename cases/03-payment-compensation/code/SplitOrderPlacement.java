package lab.commerce.order.placement;

import lab.commerce.order.client.CommerceClient;
import lab.commerce.order.common.ApiException;
import lab.commerce.order.order.Order;
import lab.commerce.order.order.OrderController;

// split·split-recover: PG를 트랜잭션 밖에서 부른다.
//   1. 상품 API (트랜잭션 밖)  2. 트랜잭션 1: 재고·쿠폰·PENDING  3. PG 승인 (멱등 키 = 주문 ID)
//   4. 트랜잭션 2: 승인 PAID / 거절 FAILED. 그 밖에는 PENDING으로 두고 복구 작업에 맡긴다.
public class SplitOrderPlacement implements OrderPlacement {
    private final CommerceClient client;
    private final OrderSettlement settlement;
    private final PlacementMetrics metrics;

    public SplitOrderPlacement(CommerceClient client, OrderSettlement settlement, PlacementMetrics metrics) {
        this.client = client;
        this.settlement = settlement;
        this.metrics = metrics;
    }

    @Override
    public Order place(Long userId, OrderController.Request request) {
        CommerceClient.Product product = client.product(request.productId());
        if (!"ON_SALE".equals(product.status())) { throw new ApiException(409, "PRODUCT_NOT_ON_SALE"); }
        Order order = settlement.reserve(userId, request, product);
        CommerceClient.Approval approval = client.tryApprove(order.id, order.paymentAmount);
        switch (approval.outcome()) {
            case APPROVED -> {
                try {
                    Order paid = settlement.markPaid(order.id, approval.paymentId());
                    metrics.placement("paid");
                    return paid;
                } catch (RuntimeException e) {
                    // 트랜잭션 2가 실패하면 주문은 PENDING으로 남고 복구 작업이 정리한다.
                    metrics.placement("unknown");
                    return order;
                }
            }
            case DECLINED -> {
                try {
                    settlement.markFailed(order.id);
                } catch (RuntimeException e) {
                    metrics.placement("unknown");
                    return order;
                }
                metrics.placement("declined");
                throw new ApiException(409, "PAYMENT_DECLINED");
            }
            default -> {
                // 5xx, 시간 초과, void된 주문 ID는 결과를 모른다. 아무것도 바꾸지 않고 202로 응답한다.
                metrics.placement("unknown");
                return order;
            }
        }
    }
}
