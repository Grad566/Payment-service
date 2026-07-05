package com.grad.payment.api;

import com.grad.payment.AbstractIntegrationTest;
import com.grad.payment.domain.PaymentStatus;
import com.grad.payment.service.PaymentEventPayload;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentLifecycleIntegrationTest extends AbstractIntegrationTest {

    private PaymentResponse createPayment(UUID idempotencyKey, String amount, String currency) {
        return restTestClient.post()
                .uri("/payments")
                .header("Idempotency-Key", idempotencyKey.toString())
                .contentType(MediaType.APPLICATION_JSON)
                .body(new CreatePaymentRequest(new BigDecimal(amount), currency))
                .exchange()
                .expectStatus().isCreated()
                .expectBody(PaymentResponse.class)
                .returnResult()
                .getResponseBody();
    }

    @Test
    void createsPaymentAndPublishesAuthorizedEvent() {
        UUID idempotencyKey = UUID.randomUUID();
        PaymentResponse created = createPayment(idempotencyKey, "25.00", "usd");

        assertThat(created.status()).isEqualTo(PaymentStatus.AUTHORIZED);

        ConsumerRecord<String, String> record = awaitKafkaMessage(r ->
                created.id().toString().equals(r.key())
                        && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")));

        PaymentEventPayload payload = objectMapper.readValue(record.value(), PaymentEventPayload.class);
        assertThat(payload.paymentId()).isEqualTo(created.id());
        assertThat(payload.idempotencyKey()).isEqualTo(idempotencyKey);
        assertThat(payload.status()).isEqualTo(PaymentStatus.AUTHORIZED);
        assertThat(payload.amount()).isEqualByComparingTo("25.00");
        assertThat(payload.currency()).isEqualTo("USD");
    }

    @Test
    void capturesPaymentAndPublishesCapturedEvent() {
        PaymentResponse created = createPayment(UUID.randomUUID(), "10.00", "USD");
        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")));

        PaymentResponse captured = restTestClient.post()
                .uri("/payments/{id}/capture", created.id())
                .exchange()
                .expectStatus().isOk()
                .expectBody(PaymentResponse.class)
                .returnResult()
                .getResponseBody();

        assertThat(captured.status()).isEqualTo(PaymentStatus.CAPTURED);
        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CAPTURED".equals(headerValue(r, "eventType")));
    }

    @Test
    void captureIsNoOpAndDoesNotDuplicateEventWhenAlreadyCaptured() {
        PaymentResponse created = createPayment(UUID.randomUUID(), "10.00", "USD");
        restTestClient.post().uri("/payments/{id}/capture", created.id()).exchange().expectStatus().isOk();
        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CAPTURED".equals(headerValue(r, "eventType")));

        restTestClient.post().uri("/payments/{id}/capture", created.id())
                .exchange().expectStatus().isOk()
                .expectBody(PaymentResponse.class)
                .value(p -> assertThat(p.status()).isEqualTo(PaymentStatus.CAPTURED));

        assertNoKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CAPTURED".equals(headerValue(r, "eventType")), Duration.ofSeconds(1));
    }

    @Test
    void refundsCapturedPaymentAndPublishesRefundedEvent() {
        PaymentResponse created = createPayment(UUID.randomUUID(), "10.00", "USD");
        restTestClient.post().uri("/payments/{id}/capture", created.id()).exchange().expectStatus().isOk();
        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CAPTURED".equals(headerValue(r, "eventType")));

        restTestClient.post().uri("/payments/{id}/refund", created.id())
                .exchange().expectStatus().isOk()
                .expectBody(PaymentResponse.class)
                .value(p -> assertThat(p.status()).isEqualTo(PaymentStatus.REFUNDED));

        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_REFUNDED".equals(headerValue(r, "eventType")));
    }

    @Test
    void refundsAuthorizedPaymentAndPublishesCancelledEvent() {
        PaymentResponse created = createPayment(UUID.randomUUID(), "10.00", "USD");
        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")));

        restTestClient.post().uri("/payments/{id}/refund", created.id())
                .exchange().expectStatus().isOk()
                .expectBody(PaymentResponse.class)
                .value(p -> assertThat(p.status()).isEqualTo(PaymentStatus.CANCELLED));

        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CANCELLED".equals(headerValue(r, "eventType")));
    }

    @Test
    void refundIsNoOpAndDoesNotDuplicateEventWhenAlreadyCancelled() {
        PaymentResponse created = createPayment(UUID.randomUUID(), "10.00", "USD");
        restTestClient.post().uri("/payments/{id}/refund", created.id()).exchange().expectStatus().isOk();
        awaitKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CANCELLED".equals(headerValue(r, "eventType")));

        restTestClient.post().uri("/payments/{id}/refund", created.id())
                .exchange().expectStatus().isOk()
                .expectBody(PaymentResponse.class)
                .value(p -> assertThat(p.status()).isEqualTo(PaymentStatus.CANCELLED));

        assertNoKafkaMessage(r -> created.id().toString().equals(r.key())
                && "PAYMENT_CANCELLED".equals(headerValue(r, "eventType")), Duration.ofSeconds(1));
    }

    @Test
    void returns404WhenCapturingUnknownPayment() {
        UUID unknownId = UUID.randomUUID();
        restTestClient.post().uri("/payments/{id}/capture", unknownId)
                .exchange()
                .expectStatus().isNotFound()
                .expectBody()
                .jsonPath("$.paymentId").isEqualTo(unknownId.toString());
    }

    @Test
    void returns404WhenRefundingUnknownPayment() {
        UUID unknownId = UUID.randomUUID();
        restTestClient.post().uri("/payments/{id}/refund", unknownId)
                .exchange()
                .expectStatus().isNotFound()
                .expectBody()
                .jsonPath("$.paymentId").isEqualTo(unknownId.toString());
    }

    @Test
    void returns409WhenCapturingCancelledPayment() {
        PaymentResponse created = createPayment(UUID.randomUUID(), "10.00", "USD");
        restTestClient.post().uri("/payments/{id}/refund", created.id()).exchange().expectStatus().isOk();

        restTestClient.post().uri("/payments/{id}/capture", created.id())
                .exchange()
                .expectStatus().isEqualTo(HttpStatus.CONFLICT)
                .expectBody()
                .jsonPath("$.currentStatus").isEqualTo("CANCELLED")
                .jsonPath("$.attemptedAction").isEqualTo("capture");
    }
}
