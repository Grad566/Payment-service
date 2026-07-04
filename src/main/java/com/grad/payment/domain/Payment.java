package com.grad.payment.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Embedded;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.PrePersist;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Version;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.Instant;
import java.util.UUID;


@Entity
@Table(name = "payments")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
public class Payment {

    @Id
    private UUID id;

    @Column(name = "idempotency_key", nullable = false, unique = true)
    private UUID idempotencyKey;

    @Embedded
    private Money amount;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    private PaymentStatus status;

    @Version
    @Column(name = "version", nullable = false)
    private long version;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    private Payment(UUID id, UUID idempotencyKey, Money amount, PaymentStatus status) {
        this.id = id;
        this.idempotencyKey = idempotencyKey;
        this.amount = amount;
        this.status = status;
    }

    /**
     * Создает платеж и сразу автоматически авторизует его, симулируя
     * синхронный ответ платежного шлюза. Статус CREATED никогда не сохраняется
     * в БД — долговечными являются только AUTHORIZED (и последующие состояния).
     */
    public static Payment create(UUID idempotencyKey, Money amount) {
        Payment payment = new Payment(UUID.randomUUID(), idempotencyKey, amount, PaymentStatus.CREATED);
        payment.authorize();
        return payment;
    }

    private void authorize() {
        this.status = PaymentStatus.AUTHORIZED;
    }

    public void capture() {
        if (status == PaymentStatus.CAPTURED) {
            return;
        }
        if (status != PaymentStatus.AUTHORIZED) {
            throw new InvalidPaymentStateException(status, "capture");
        }
        this.status = PaymentStatus.CAPTURED;
    }

    public void refund() {
        if (status == PaymentStatus.CANCELLED || status == PaymentStatus.REFUNDED) {
            return;
        }
        if (status == PaymentStatus.AUTHORIZED) {
            this.status = PaymentStatus.CANCELLED;
        } else if (status == PaymentStatus.CAPTURED) {
            this.status = PaymentStatus.REFUNDED;
        } else {
            throw new InvalidPaymentStateException(status, "refund");
        }
    }

    @PrePersist
    void onCreate() {
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    void onUpdate() {
        this.updatedAt = Instant.now();
    }
}
