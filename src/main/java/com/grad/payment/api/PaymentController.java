package com.grad.payment.api;

import com.grad.payment.domain.Money;
import com.grad.payment.service.PaymentService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@RestController
@RequestMapping("/payments")
public class PaymentController {

    private final PaymentService paymentService;

    public PaymentController(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public PaymentResponse createPayment(@RequestHeader("Idempotency-Key") UUID idempotencyKey,
                                          @Valid @RequestBody CreatePaymentRequest request) {
        Money amount = Money.of(request.amount(), request.currency());
        return PaymentResponse.from(paymentService.createPayment(idempotencyKey, amount));
    }

    @PostMapping("/{id}/capture")
    public PaymentResponse capturePayment(@PathVariable UUID id) {
        return PaymentResponse.from(paymentService.capturePayment(id));
    }

    @PostMapping("/{id}/refund")
    public PaymentResponse refundPayment(@PathVariable UUID id) {
        return PaymentResponse.from(paymentService.refundPayment(id));
    }
}
