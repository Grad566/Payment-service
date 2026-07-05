package com.grad.payment.api;

import com.grad.payment.AbstractIntegrationTest;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

class PaymentIdempotencyIntegrationTest extends AbstractIntegrationTest {

    @Test
    void returnsSamePaymentAndPublishesEventOnlyOnceWhenIdempotencyKeyPostedTwice() {
        UUID idempotencyKey = UUID.randomUUID();
        CreatePaymentRequest request = new CreatePaymentRequest(new BigDecimal("15.00"), "USD");

        PaymentResponse first = restTestClient.post().uri("/payments")
                .header("Idempotency-Key", idempotencyKey.toString())
                .contentType(MediaType.APPLICATION_JSON).body(request)
                .exchange().expectStatus().isCreated()
                .expectBody(PaymentResponse.class).returnResult().getResponseBody();

        awaitKafkaMessage(r -> first.id().toString().equals(r.key())
                && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")));

        PaymentResponse second = restTestClient.post().uri("/payments")
                .header("Idempotency-Key", idempotencyKey.toString())
                .contentType(MediaType.APPLICATION_JSON).body(request)
                .exchange().expectStatus().isCreated()
                .expectBody(PaymentResponse.class).returnResult().getResponseBody();

        assertThat(second.id()).isEqualTo(first.id());

        assertNoKafkaMessage(r -> first.id().toString().equals(r.key())
                && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")), Duration.ofSeconds(1));
    }

    @Test
    void resultsInOnlyOnePaymentWhenTwoConcurrentRequestsShareIdempotencyKey() throws Exception {
        UUID idempotencyKey = UUID.randomUUID();
        CreatePaymentRequest request = new CreatePaymentRequest(new BigDecimal("5.00"), "EUR");

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            List<Future<UUID>> futures = IntStream.range(0, 2)
                    .mapToObj(i -> executor.submit(() -> restTestClient.post().uri("/payments")
                            .header("Idempotency-Key", idempotencyKey.toString())
                            .contentType(MediaType.APPLICATION_JSON).body(request)
                            .exchange().expectStatus().isCreated()
                            .expectBody(PaymentResponse.class).returnResult().getResponseBody().id()))
                    .toList();

            List<UUID> ids = futures.stream().map(f -> {
                try {
                    return f.get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).distinct().toList();

            assertThat(ids).hasSize(1);
        }
    }
}
