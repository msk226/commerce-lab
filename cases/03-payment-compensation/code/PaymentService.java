package lab.commerce.fakepg.payment;

import java.time.LocalDateTime;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import lab.commerce.fakepg.common.ApiException;
import lab.commerce.fakepg.fault.FaultInjection;

@Service
public class PaymentService {
    /** 승인 결과. created가 true면 이번 요청으로 새로 만든 결제다. */
    public record Approval(Payment payment, boolean created) {}
    /** void 결과. voided가 false면 이미 있는 결제 때문에 막지 못한 것이다. */
    public record Voiding(Payment payment, boolean voided) {}

    private final PaymentRepository payments;
    private final FaultInjection fault;
    public PaymentService(PaymentRepository payments, FaultInjection fault) {
        this.payments = payments;
        this.fault = fault;
    }

    @Transactional(readOnly = true)
    public Payment get(Long id) {
        return payments.findById(id).orElseThrow(() -> new ApiException(404, "PAYMENT_NOT_FOUND"));
    }

    @Transactional(readOnly = true)
    public Payment getByOrderId(Long orderId) {
        return payments.findByOrderId(orderId).orElseThrow(() -> new ApiException(404, "PAYMENT_NOT_FOUND"));
    }

    // 클래스에 @Transactional을 두지 않는다. 유니크 위반이 난 트랜잭션은 롤백 전용이 되므로,
    // 저장은 리포지토리 호출 하나(자기 트랜잭션)로 끝내고 위반을 잡아 새로 읽는다.
    // 장애 판정 순서는 실패 → 거절 → 저장 → 유실이다.
    public Approval approve(PaymentController.Request request) {
        Payment existing = payments.findByOrderId(request.orderId()).orElse(null);
        if (existing != null) { return replay(existing); }
        fault.checkFailure();
        fault.checkApproval();
        Payment payment = newPayment(request.orderId(), request.amount(), "APPROVED");
        try {
            payment = payments.saveAndFlush(payment);
        } catch (DataIntegrityViolationException exception) {
            // 같은 주문 ID가 먼저 들어갔다. 이긴 쪽의 행을 읽고 규칙대로 응답한다.
            return replay(payments.findByOrderId(request.orderId()).orElseThrow(() -> exception));
        }
        fault.checkResponseLoss();
        return new Approval(payment, true);
    }

    public Voiding voidOrder(Long orderId) {
        Payment existing = payments.findByOrderId(orderId).orElse(null);
        if (existing != null) { return alreadyThere(existing); }
        try {
            return new Voiding(payments.saveAndFlush(newPayment(orderId, 0L, "VOIDED")), true);
        } catch (DataIntegrityViolationException exception) {
            return alreadyThere(payments.findByOrderId(orderId).orElseThrow(() -> exception));
        }
    }

    private Approval replay(Payment existing) {
        if (existing.isVoided()) { throw new ApiException(409, "PAYMENT_VOIDED"); }
        return new Approval(existing, false);
    }

    private Voiding alreadyThere(Payment existing) {
        return new Voiding(existing, existing.isVoided());
    }

    private Payment newPayment(Long orderId, Long amount, String status) {
        Payment payment = new Payment();
        payment.orderId = orderId;
        payment.amount = amount;
        payment.status = status;
        payment.createdAt = LocalDateTime.now();
        payment.updatedAt = payment.createdAt;
        return payment;
    }

    @Transactional
    public Payment cancel(Long id) {
        Payment payment = get(id);
        if (payment.isCancelled()) { throw new ApiException(409, "PAYMENT_ALREADY_CANCELLED"); }
        payment.status = "CANCELLED";
        payment.updatedAt = LocalDateTime.now();
        return payment;
    }
}
