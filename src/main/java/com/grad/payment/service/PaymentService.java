package com.grad.payment.service;

import com.grad.payment.domain.Money;
import com.grad.payment.domain.Payment;
import com.grad.payment.domain.PaymentNotFoundException;
import com.grad.payment.domain.PaymentRepository;
import com.grad.payment.domain.PaymentStatus;
import com.grad.payment.outbox.OutboxEvent;
import com.grad.payment.outbox.OutboxEventRepository;
import com.grad.payment.outbox.OutboxEventType;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.UUID;

@Service
public class PaymentService {

    private final PaymentRepository paymentRepository;
    private final OutboxEventRepository outboxEventRepository;
    private final ObjectMapper objectMapper;
    private final TransactionTemplate transactionTemplate;

    public PaymentService(PaymentRepository paymentRepository,
                           OutboxEventRepository outboxEventRepository,
                           ObjectMapper objectMapper,
                           PlatformTransactionManager transactionManager) {
        this.paymentRepository = paymentRepository;
        this.outboxEventRepository = outboxEventRepository;
        this.objectMapper = objectMapper;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.transactionTemplate.setPropagationBehavior(TransactionTemplate.PROPAGATION_REQUIRES_NEW);
    }

    public Payment createPayment(UUID idempotencyKey, Money amount) {
        return paymentRepository.findByIdempotencyKey(idempotencyKey)
                .orElseGet(() -> createNew(idempotencyKey, amount));
    }

    private Payment createNew(UUID idempotencyKey, Money amount) {
        try {
            return transactionTemplate.execute(status -> {
                Payment payment = Payment.create(idempotencyKey, amount);
                paymentRepository.saveAndFlush(payment);
                recordOutboxEvent(payment, OutboxEventType.PAYMENT_AUTHORIZED);
                return payment;
            });
        } catch (DataIntegrityViolationException e) {
            return paymentRepository.findByIdempotencyKey(idempotencyKey).orElseThrow(() -> e);
        }
    }

    @Transactional
    public Payment capturePayment(UUID paymentId) {
        Payment payment = getPaymentOrThrow(paymentId);
        PaymentStatus before = payment.getStatus();
        payment.capture();
        if (payment.getStatus() != before) {
            recordOutboxEvent(payment, OutboxEventType.PAYMENT_CAPTURED);
        }
        return payment;
    }

    @Transactional
    public Payment refundPayment(UUID paymentId) {
        Payment payment = getPaymentOrThrow(paymentId);
        PaymentStatus before = payment.getStatus();
        payment.refund();
        if (payment.getStatus() != before) {
            OutboxEventType type = payment.getStatus() == PaymentStatus.REFUNDED
                    ? OutboxEventType.PAYMENT_REFUNDED
                    : OutboxEventType.PAYMENT_CANCELLED;
            recordOutboxEvent(payment, type);
        }
        return payment;
    }

    private Payment getPaymentOrThrow(UUID paymentId) {
        return paymentRepository.findById(paymentId)
                .orElseThrow(() -> new PaymentNotFoundException(paymentId));
    }

    private void recordOutboxEvent(Payment payment, OutboxEventType type) {
        PaymentEventPayload payload = new PaymentEventPayload(
                payment.getId(),
                payment.getIdempotencyKey(),
                payment.getStatus(),
                payment.getAmount().getAmount(),
                payment.getAmount().getCurrency(),
                Instant.now());
        outboxEventRepository.save(OutboxEvent.of(payment.getId(), type, objectMapper.writeValueAsString(payload)));
    }
}
