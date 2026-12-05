-- 주문·결제 불일치 검사. 측정이 끝난 뒤 DB에서 센다.
-- 사용: SET @product_id = 1; SET @initial_stock = 1000; SET @stale_seconds = 60; 를 먼저 실행하고 이 파일을 실행한다 (measure.sh가 한다).
-- 출력: 이름<TAB>값. payment_without_order, order_without_payment, double_payment, stale_pending, stock_gap, negative_stock이 0이어야 정상이다.
-- orders 스키마(주문)와 payments 스키마(가짜 PG)를 맞댄다. 회차마다 두 스키마를 새로 만들므로 결제는 상품으로 거르지 않는다.
-- GAP-5: stale_pending은 DB 시계(NOW)로 잰다. order-api 컨테이너와 MySQL이 같은 시간대(UTC)라는 가정이다.
--        시간대가 다르면 값이 어긋난다. 오차를 피하려면 앱이 주문 시각을 DB에 맡겨야 하는지 아직 정하지 않았다.
SELECT 'initial_stock', @initial_stock
UNION ALL
SELECT 'remaining_stock', quantity FROM orders.stock WHERE product_id = @product_id
UNION ALL
SELECT 'negative_stock', IF(quantity < 0, 1, 0) FROM orders.stock WHERE product_id = @product_id
UNION ALL
SELECT 'paid_orders', COUNT(*) FROM orders.orders WHERE product_id = @product_id AND status = 'PAID'
UNION ALL
SELECT 'pending_orders', COUNT(*) FROM orders.orders WHERE product_id = @product_id AND status = 'PENDING'
UNION ALL
SELECT 'failed_orders', COUNT(*) FROM orders.orders WHERE product_id = @product_id AND status = 'FAILED'
UNION ALL
SELECT 'approved_payments', COUNT(*) FROM payments.payment WHERE status = 'APPROVED'
UNION ALL
-- 주문 없는 결제: 승인된 결제가 있는데 주문이 없거나 PAID가 아니다
SELECT 'payment_without_order', COUNT(*)
FROM payments.payment p
LEFT JOIN orders.orders o ON o.id = p.order_id AND o.status = 'PAID'
WHERE p.status = 'APPROVED' AND o.id IS NULL
UNION ALL
-- 결제 없는 주문: 주문이 PAID인데 승인된 결제가 없다
SELECT 'order_without_payment', COUNT(*)
FROM orders.orders o
LEFT JOIN payments.payment p ON p.order_id = o.id AND p.status = 'APPROVED'
WHERE o.product_id = @product_id AND o.status = 'PAID' AND p.id IS NULL
UNION ALL
-- 두 번 결제: 한 주문에 승인된 결제가 둘 이상이다
SELECT 'double_payment', COUNT(*)
FROM (SELECT order_id FROM payments.payment WHERE status = 'APPROVED' GROUP BY order_id HAVING COUNT(*) > 1) d
UNION ALL
-- 정리 안 된 주문: 만든 지 @stale_seconds초가 지나도 PENDING이다
SELECT 'stale_pending', COUNT(*)
FROM orders.orders
WHERE product_id = @product_id AND status = 'PENDING' AND created_at < NOW(6) - INTERVAL @stale_seconds SECOND
UNION ALL
-- 재고 어긋남: (초기 재고 - 남은 재고) - (PAID와 PENDING 주문 수량 합). 0이 아니면 재고와 주문이 어긋났다
SELECT 'stock_gap',
    (@initial_stock - (SELECT quantity FROM orders.stock WHERE product_id = @product_id))
    - (SELECT COALESCE(SUM(quantity), 0) FROM orders.orders WHERE product_id = @product_id AND status IN ('PAID', 'PENDING'));
