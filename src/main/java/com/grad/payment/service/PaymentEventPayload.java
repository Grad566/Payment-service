package com.grad.payment.service;

import com.grad.payment.domain.PaymentStatus;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record PaymentEventPayload(
        UUID paymentId,
        UUID idempotencyKey,
        PaymentStatus status,
        BigDecimal amount,
        String currency,
        Instant occurredAt) {
}
