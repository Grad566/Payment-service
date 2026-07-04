package com.grad.payment.domain;

import lombok.Getter;

@Getter
public class InvalidPaymentStateException extends RuntimeException {

    private final PaymentStatus currentStatus;
    private final String attemptedAction;

    public InvalidPaymentStateException(PaymentStatus currentStatus, String attemptedAction) {
        super("Cannot %s payment in status %s".formatted(attemptedAction, currentStatus));
        this.currentStatus = currentStatus;
        this.attemptedAction = attemptedAction;
    }
}
