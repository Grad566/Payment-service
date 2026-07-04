package com.grad.payment.domain;

import com.grad.payment.AbstractRepositoryTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jpa.test.autoconfigure.TestEntityManager;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.orm.ObjectOptimisticLockingFailureException;

import java.math.BigDecimal;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;

class PaymentRepositoryTest extends AbstractRepositoryTest {

    @Autowired
    private PaymentRepository paymentRepository;

    @Autowired
    private TestEntityManager entityManager;

    @Test
    void savesAndFindsPaymentByIdWithoutLosingMoneyPrecision() {
        Payment payment = Payment.create(UUID.randomUUID(), Money.of(new BigDecimal("19.9"), "usd"));

        Payment saved = paymentRepository.saveAndFlush(payment);
        entityManager.clear();

        Payment found = paymentRepository.findById(saved.getId()).orElseThrow();
        assertThat(found.getAmount().getAmount()).isEqualByComparingTo("19.90");
        assertThat(found.getAmount().getCurrency()).isEqualTo("USD");
        assertThat(found.getStatus()).isEqualTo(PaymentStatus.AUTHORIZED);
    }

    @Test
    void findsPaymentByIdempotencyKey() {
        UUID idempotencyKey = UUID.randomUUID();
        Payment payment = Payment.create(idempotencyKey, Money.of(BigDecimal.TEN, "USD"));
        paymentRepository.saveAndFlush(payment);
        entityManager.clear();

        Optional<Payment> found = paymentRepository.findByIdempotencyKey(idempotencyKey);

        assertThat(found).isPresent();
        assertThat(found.get().getIdempotencyKey()).isEqualTo(idempotencyKey);
    }

    @Test
    void returnsEmptyWhenIdempotencyKeyUnknown() {
        Optional<Payment> found = paymentRepository.findByIdempotencyKey(UUID.randomUUID());

        assertThat(found).isEmpty();
    }

    @Test
    void rejectsDuplicateIdempotencyKey() {
        UUID idempotencyKey = UUID.randomUUID();
        paymentRepository.saveAndFlush(Payment.create(idempotencyKey, Money.of(BigDecimal.TEN, "USD")));

        Payment duplicate = Payment.create(idempotencyKey, Money.of(BigDecimal.ONE, "USD"));

        assertThatExceptionOfType(DataIntegrityViolationException.class)
                .isThrownBy(() -> paymentRepository.saveAndFlush(duplicate));
    }

    @Test
    void concurrentUpdatesConflictViaOptimisticLocking() {
        Payment payment = paymentRepository.saveAndFlush(Payment.create(UUID.randomUUID(), Money.of(BigDecimal.TEN, "USD")));
        UUID id = payment.getId();
        entityManager.clear();

        Payment firstView = paymentRepository.findById(id).orElseThrow();
        entityManager.detach(firstView);
        Payment secondView = paymentRepository.findById(id).orElseThrow();
        entityManager.detach(secondView);

        firstView.capture();
        paymentRepository.saveAndFlush(firstView);
        entityManager.clear();

        secondView.refund();
        assertThatExceptionOfType(ObjectOptimisticLockingFailureException.class)
                .isThrownBy(() -> paymentRepository.saveAndFlush(secondView));
    }
}
