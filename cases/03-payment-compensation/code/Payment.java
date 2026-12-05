package lab.commerce.fakepg.payment;

import jakarta.persistence.*;
import java.time.LocalDateTime;

@Entity
@Table(name = "payment", uniqueConstraints = @UniqueConstraint(name = "uk_payment_order", columnNames = "order_id"))
public class Payment {
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    public Long id;

    @Column(name = "order_id", nullable = false)
    public Long orderId;

    @Column(name = "amount", nullable = false)
    public Long amount;

    @Column(name = "status", nullable = false, length = 20)
    public String status;

    @Column(name = "created_at", nullable = false)
    public LocalDateTime createdAt;

    @Column(name = "updated_at", nullable = false)
    public LocalDateTime updatedAt;

    /** 승인을 막아 둔 결제인가. */
    public boolean isVoided() { return "VOIDED".equals(status); }

    /** 이미 취소된 결제인가. */
    public boolean isCancelled() { return "CANCELLED".equals(status); }
}
