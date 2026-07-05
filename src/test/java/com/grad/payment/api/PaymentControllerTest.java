package com.grad.payment.api;

import com.grad.payment.domain.InvalidPaymentStateException;
import com.grad.payment.domain.Money;
import com.grad.payment.domain.Payment;
import com.grad.payment.domain.PaymentNotFoundException;
import com.grad.payment.domain.PaymentStatus;
import com.grad.payment.service.PaymentService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(PaymentController.class)
class PaymentControllerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private PaymentService paymentService;

    private Payment authorizedPayment(UUID idempotencyKey) {
        return Payment.create(idempotencyKey, Money.of(new BigDecimal("10.00"), "USD"));
    }

    // --- POST /payments ---

    @Test
    void createsPaymentAndReturns201WithBody() throws Exception {
        UUID idempotencyKey = UUID.randomUUID();
        Payment created = authorizedPayment(idempotencyKey);
        when(paymentService.createPayment(eq(idempotencyKey), eq(Money.of(new BigDecimal("10.00"), "USD"))))
                .thenReturn(created);

        mockMvc.perform(post("/payments")
                        .header("Idempotency-Key", idempotencyKey.toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"amount": 10.00, "currency": "USD"}
                                """))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.id").value(created.getId().toString()))
                .andExpect(jsonPath("$.idempotencyKey").value(idempotencyKey.toString()))
                .andExpect(jsonPath("$.amount").value(10.00))
                .andExpect(jsonPath("$.currency").value("USD"))
                .andExpect(jsonPath("$.status").value("AUTHORIZED"));
    }

    @Test
    void returns400WhenIdempotencyKeyHeaderIsMissing() throws Exception {
        mockMvc.perform(post("/payments")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"amount": 10.00, "currency": "USD"}
                                """))
                .andExpect(status().isBadRequest());

        verify(paymentService, never()).createPayment(any(), any());
    }

    @Test
    void returns400WhenIdempotencyKeyHeaderIsMalformed() throws Exception {
        mockMvc.perform(post("/payments")
                        .header("Idempotency-Key", "not-a-uuid")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"amount": 10.00, "currency": "USD"}
                                """))
                .andExpect(status().isBadRequest());

        verify(paymentService, never()).createPayment(any(), any());
    }

    @Test
    void returns400WhenAmountIsNotPositive() throws Exception {
        mockMvc.perform(post("/payments")
                        .header("Idempotency-Key", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"amount": 0, "currency": "USD"}
                                """))
                .andExpect(status().isBadRequest());

        verify(paymentService, never()).createPayment(any(), any());
    }

    @Test
    void returns400WhenCurrencyIsInvalid() throws Exception {
        mockMvc.perform(post("/payments")
                        .header("Idempotency-Key", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("""
                                {"amount": 10.00, "currency": "US"}
                                """))
                .andExpect(status().isBadRequest());

        verify(paymentService, never()).createPayment(any(), any());
    }

    @Test
    void returns400WhenRequestBodyIsMalformed() throws Exception {
        mockMvc.perform(post("/payments")
                        .header("Idempotency-Key", UUID.randomUUID().toString())
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("not-json"))
                .andExpect(status().isBadRequest());

        verify(paymentService, never()).createPayment(any(), any());
    }

    // --- POST /payments/{id}/capture ---

    @Test
    void capturesPaymentAndReturns200WithUpdatedStatus() throws Exception {
        UUID id = UUID.randomUUID();
        Payment captured = authorizedPayment(UUID.randomUUID());
        captured.capture();
        when(paymentService.capturePayment(id)).thenReturn(captured);

        mockMvc.perform(post("/payments/{id}/capture", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CAPTURED"));
    }

    @Test
    void returns404WhenCapturingUnknownPayment() throws Exception {
        UUID id = UUID.randomUUID();
        when(paymentService.capturePayment(id)).thenThrow(new PaymentNotFoundException(id));

        mockMvc.perform(post("/payments/{id}/capture", id))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404))
                .andExpect(jsonPath("$.detail").value("Payment not found: " + id));
    }

    @Test
    void returns409WhenCaptureIsInInvalidState() throws Exception {
        UUID id = UUID.randomUUID();
        when(paymentService.capturePayment(id))
                .thenThrow(new InvalidPaymentStateException(PaymentStatus.CANCELLED, "capture"));

        mockMvc.perform(post("/payments/{id}/capture", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409));
    }

    @Test
    void returns400WhenPaymentIdPathVariableIsMalformed() throws Exception {
        mockMvc.perform(post("/payments/{id}/capture", "not-a-uuid"))
                .andExpect(status().isBadRequest());
    }

    // --- POST /payments/{id}/refund ---

    @Test
    void refundsPaymentAndReturns200WithUpdatedStatus() throws Exception {
        UUID id = UUID.randomUUID();
        Payment refunded = authorizedPayment(UUID.randomUUID());
        when(paymentService.refundPayment(id)).thenReturn(refunded);
        refunded.refund();

        mockMvc.perform(post("/payments/{id}/refund", id))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("CANCELLED"));
    }

    @Test
    void returns404WhenRefundingUnknownPayment() throws Exception {
        UUID id = UUID.randomUUID();
        when(paymentService.refundPayment(id)).thenThrow(new PaymentNotFoundException(id));

        mockMvc.perform(post("/payments/{id}/refund", id))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.status").value(404));
    }

    @Test
    void returns409WhenRefundIsInInvalidState() throws Exception {
        UUID id = UUID.randomUUID();
        when(paymentService.refundPayment(id))
                .thenThrow(new InvalidPaymentStateException(PaymentStatus.SETTLED, "refund"));

        mockMvc.perform(post("/payments/{id}/refund", id))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.status").value(409));
    }
}
