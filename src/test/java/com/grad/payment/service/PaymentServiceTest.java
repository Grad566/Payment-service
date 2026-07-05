package com.grad.payment.service;

import com.grad.payment.domain.InvalidPaymentStateException;
import com.grad.payment.domain.Money;
import com.grad.payment.domain.Payment;
import com.grad.payment.domain.PaymentNotFoundException;
import com.grad.payment.domain.PaymentRepository;
import com.grad.payment.domain.PaymentStatus;
import com.grad.payment.outbox.OutboxEvent;
import com.grad.payment.outbox.OutboxEventRepository;
import com.grad.payment.outbox.OutboxEventType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionStatus;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class PaymentServiceTest {

    private final PaymentRepository paymentRepository = mock(PaymentRepository.class);
    private final OutboxEventRepository outboxEventRepository = mock(OutboxEventRepository.class);
    private PaymentService paymentService;

    @BeforeEach
    void setUp() {
        PlatformTransactionManager transactionManager = mock(PlatformTransactionManager.class);
        when(transactionManager.getTransaction(any())).thenReturn(mock(TransactionStatus.class));
        paymentService = new PaymentService(paymentRepository, outboxEventRepository, new ObjectMapper(), transactionManager);
    }

    private Money money(String amount) {
        return Money.of(new BigDecimal(amount), "RUB");
    }

    @Test
    void createsNewPaymentAndRecordsAuthorizedEventWhenIdempotencyKeyUnseen() {
        UUID idempotencyKey = UUID.randomUUID();
        when(paymentRepository.findByIdempotencyKey(idempotencyKey)).thenReturn(Optional.empty());

        Payment created = paymentService.createPayment(idempotencyKey, money("10.00"));

        assertThat(created.getStatus()).isEqualTo(PaymentStatus.AUTHORIZED);
        assertThat(created.getIdempotencyKey()).isEqualTo(idempotencyKey);
        verify(paymentRepository).saveAndFlush(created);

        ArgumentCaptor<OutboxEvent> eventCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().getEventType()).isEqualTo(OutboxEventType.PAYMENT_AUTHORIZED);
        assertThat(eventCaptor.getValue().getAggregateId()).isEqualTo(created.getId());
    }

    @Test
    void returnsExistingPaymentWithoutInsertingOrPublishingWhenIdempotencyKeyAlreadyExists() {
        UUID idempotencyKey = UUID.randomUUID();
        Payment existing = Payment.create(idempotencyKey, money("10.00"));
        when(paymentRepository.findByIdempotencyKey(idempotencyKey)).thenReturn(Optional.of(existing));

        Payment result = paymentService.createPayment(idempotencyKey, money("10.00"));

        assertThat(result).isSameAs(existing);
        verify(paymentRepository, never()).saveAndFlush(any());
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void fallsBackToWinningPaymentWhenConcurrentInsertRacesOnIdempotencyKey() {
        UUID idempotencyKey = UUID.randomUUID();
        Payment winner = Payment.create(idempotencyKey, money("10.00"));
        when(paymentRepository.findByIdempotencyKey(idempotencyKey))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(winner));
        when(paymentRepository.saveAndFlush(any(Payment.class)))
                .thenThrow(new DataIntegrityViolationException("duplicate idempotency_key"));

        Payment result = paymentService.createPayment(idempotencyKey, money("10.00"));

        assertThat(result).isSameAs(winner);
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void capturesAuthorizedPaymentAndRecordsCapturedEvent() {
        UUID paymentId = UUID.randomUUID();
        Payment payment = Payment.create(UUID.randomUUID(), money("10.00"));
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.of(payment));

        Payment result = paymentService.capturePayment(paymentId);

        assertThat(result.getStatus()).isEqualTo(PaymentStatus.CAPTURED);
        ArgumentCaptor<OutboxEvent> eventCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().getEventType()).isEqualTo(OutboxEventType.PAYMENT_CAPTURED);
    }

    @Test
    void captureIsNoOpAndPublishesNoEventWhenAlreadyCaptured() {
        UUID paymentId = UUID.randomUUID();
        Payment payment = Payment.create(UUID.randomUUID(), money("10.00"));
        payment.capture();
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.of(payment));

        Payment result = paymentService.capturePayment(paymentId);

        assertThat(result.getStatus()).isEqualTo(PaymentStatus.CAPTURED);
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void captureOnInvalidStateThrows() {
        UUID paymentId = UUID.randomUUID();
        Payment payment = Payment.create(UUID.randomUUID(), money("10.00"));
        payment.capture();
        payment.refund();
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.of(payment));

        assertThatExceptionOfType(InvalidPaymentStateException.class)
                .isThrownBy(() -> paymentService.capturePayment(paymentId));
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void captureOnUnknownPaymentThrowsNotFound() {
        UUID paymentId = UUID.randomUUID();
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.empty());

        assertThatExceptionOfType(PaymentNotFoundException.class)
                .isThrownBy(() -> paymentService.capturePayment(paymentId));
    }

    @Test
    void refundOnUnknownPaymentThrowsNotFound() {
        UUID paymentId = UUID.randomUUID();
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.empty());

        assertThatExceptionOfType(PaymentNotFoundException.class)
                .isThrownBy(() -> paymentService.refundPayment(paymentId));
    }

    @Test
    void refundsAuthorizedPaymentAsCancelledAndRecordsCancelledEvent() {
        UUID paymentId = UUID.randomUUID();
        Payment payment = Payment.create(UUID.randomUUID(), money("10.00"));
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.of(payment));

        Payment result = paymentService.refundPayment(paymentId);

        assertThat(result.getStatus()).isEqualTo(PaymentStatus.CANCELLED);
        ArgumentCaptor<OutboxEvent> eventCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().getEventType()).isEqualTo(OutboxEventType.PAYMENT_CANCELLED);
    }

    @Test
    void refundsCapturedPaymentAsRefundedAndRecordsRefundedEvent() {
        UUID paymentId = UUID.randomUUID();
        Payment payment = Payment.create(UUID.randomUUID(), money("10.00"));
        payment.capture();
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.of(payment));

        Payment result = paymentService.refundPayment(paymentId);

        assertThat(result.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        ArgumentCaptor<OutboxEvent> eventCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(eventCaptor.capture());
        assertThat(eventCaptor.getValue().getEventType()).isEqualTo(OutboxEventType.PAYMENT_REFUNDED);
    }

    @Test
    void refundIsNoOpAndPublishesNoEventWhenAlreadyRefunded() {
        UUID paymentId = UUID.randomUUID();
        Payment payment = Payment.create(UUID.randomUUID(), money("10.00"));
        payment.capture();
        payment.refund();
        when(paymentRepository.findById(paymentId)).thenReturn(Optional.of(payment));

        Payment result = paymentService.refundPayment(paymentId);

        assertThat(result.getStatus()).isEqualTo(PaymentStatus.REFUNDED);
        verify(outboxEventRepository, never()).save(any());
    }
}
