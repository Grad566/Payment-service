package com.grad.payment.api;

import com.grad.payment.AbstractIntegrationTest;
import com.grad.payment.domain.PaymentRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

@TestPropertySource(properties = {
        "server.tomcat.threads.max=500",
        "server.tomcat.accept-count=500"
})
class PaymentLoadTest extends AbstractIntegrationTest {

    private static final int CONCURRENT_REQUESTS = 500;
    private static final int WORKER_THREADS = 64;

    @Autowired
    private PaymentRepository paymentRepository;

    @Test
    @Timeout(value = 60, unit = TimeUnit.SECONDS)
    void balanceDoesNotDivergeWhen500ConcurrentRequestsShareIdempotencyKey() throws Exception {
        UUID idempotencyKey = UUID.randomUUID();
        CreatePaymentRequest request = new CreatePaymentRequest(new BigDecimal("42.00"), "USD");
        long paymentsBefore = paymentRepository.count();

        List<PaymentResponse> responses;
        try (ExecutorService executor = Executors.newFixedThreadPool(WORKER_THREADS)) {
            List<Future<PaymentResponse>> futures = IntStream.range(0, CONCURRENT_REQUESTS)
                    .mapToObj(i -> executor.submit(() -> restTestClient.post().uri("/payments")
                            .header("Idempotency-Key", idempotencyKey.toString())
                            .contentType(MediaType.APPLICATION_JSON).body(request)
                            .exchange().expectStatus().isCreated()
                            .expectBody(PaymentResponse.class).returnResult().getResponseBody()))
                    .toList();

            responses = futures.stream().map(f -> {
                try {
                    return f.get(30, TimeUnit.SECONDS);
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).toList();
        }

        assertThat(responses).hasSize(CONCURRENT_REQUESTS);
        assertThat(responses.stream().map(PaymentResponse::id).distinct().toList()).hasSize(1);
        assertThat(responses.stream().map(PaymentResponse::amount).distinct().toList())
                .containsExactly(new BigDecimal("42.00"));

        UUID paymentId = responses.getFirst().id();
        assertThat(paymentRepository.count() - paymentsBefore)
                .as("exactly one payment row must be created for a single idempotency key")
                .isEqualTo(1);

        awaitKafkaMessage(r -> paymentId.toString().equals(r.key())
                && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")));
        assertNoKafkaMessage(r -> paymentId.toString().equals(r.key())
                && "PAYMENT_AUTHORIZED".equals(headerValue(r, "eventType")), Duration.ofSeconds(1));
    }
}
