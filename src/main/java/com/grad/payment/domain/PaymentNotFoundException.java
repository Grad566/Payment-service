package com.grad.payment.domain;

import lombok.Getter;

import java.util.UUID;

@Getter
public class PaymentNotFoundException extends RuntimeException {

    private final UUID paymentId;

    public PaymentNotFoundException(UUID paymentId) {
        super("Payment not found: " + paymentId);
        this.paymentId = paymentId;
    }
}
