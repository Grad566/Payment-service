package com.grad.payment.outbox;

public enum OutboxEventType {
    PAYMENT_AUTHORIZED,
    PAYMENT_CAPTURED,
    PAYMENT_REFUNDED,
    PAYMENT_CANCELLED
}
