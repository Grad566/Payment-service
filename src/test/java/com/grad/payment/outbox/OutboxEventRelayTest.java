package com.grad.payment.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.springframework.data.domain.Pageable;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.inOrder;

@SuppressWarnings("unchecked")
class OutboxEventRelayTest {

    private static final String TOPIC = "payment-events";
    private static final int BATCH_SIZE = 100;

    private final OutboxEventRepository outboxEventRepository = mock(OutboxEventRepository.class);
    private final KafkaTemplate<String, String> kafkaTemplate = mock(KafkaTemplate.class);
    private OutboxEventRelay relay;

    @BeforeEach
    void setUp() {
        relay = new OutboxEventRelay(outboxEventRepository, kafkaTemplate, TOPIC, BATCH_SIZE);
    }

    private OutboxEvent event(OutboxEventType type) {
        return OutboxEvent.of(UUID.randomUUID(), type, "{\"status\":\"AUTHORIZED\"}");
    }

    private CompletableFuture<SendResult<String, String>> successfulSend() {
        return CompletableFuture.completedFuture(mock(SendResult.class));
    }

    private CompletableFuture<SendResult<String, String>> failedSend() {
        CompletableFuture<SendResult<String, String>> future = new CompletableFuture<>();
        future.completeExceptionally(new RuntimeException("broker unreachable"));
        return future;
    }

    @Test
    void relayIsNoOpWhenNoUnprocessedEventsExist() {
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of());

        relay.publishUnprocessedEvents();

        verify(kafkaTemplate, never()).send(any(ProducerRecord.class));
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void publishesUnprocessedEventAndMarksItProcessedOnSuccessfulSend() {
        OutboxEvent event = event(OutboxEventType.PAYMENT_AUTHORIZED);
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(successfulSend());

        relay.publishUnprocessedEvents();

        ArgumentCaptor<ProducerRecord<String, String>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        ProducerRecord<String, String> record = recordCaptor.getValue();
        assertThat(record.topic()).isEqualTo(TOPIC);
        assertThat(record.key()).isEqualTo(event.getAggregateId().toString());
        assertThat(record.value()).isEqualTo(event.getPayload());

        ArgumentCaptor<OutboxEvent> savedCaptor = ArgumentCaptor.forClass(OutboxEvent.class);
        verify(outboxEventRepository).save(savedCaptor.capture());
        assertThat(savedCaptor.getValue().isProcessed()).isTrue();
    }

    @Test
    void includesEventTypeAsKafkaHeader() {
        OutboxEvent event = event(OutboxEventType.PAYMENT_CAPTURED);
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(successfulSend());

        relay.publishUnprocessedEvents();

        ArgumentCaptor<ProducerRecord<String, String>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(recordCaptor.capture());
        byte[] headerValue = recordCaptor.getValue().headers().lastHeader("eventType").value();
        assertThat(new String(headerValue)).isEqualTo(OutboxEventType.PAYMENT_CAPTURED.name());
    }

    @Test
    void leavesEventUnprocessedWhenKafkaSendFails() {
        OutboxEvent event = event(OutboxEventType.PAYMENT_AUTHORIZED);
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of(event));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedSend());

        assertThatCode(() -> relay.publishUnprocessedEvents()).doesNotThrowAnyException();

        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void stopsProcessingRemainingBatchAfterFirstFailure() {
        OutboxEvent first = event(OutboxEventType.PAYMENT_AUTHORIZED);
        OutboxEvent second = event(OutboxEventType.PAYMENT_CAPTURED);
        OutboxEvent third = event(OutboxEventType.PAYMENT_REFUNDED);
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of(first, second, third));
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(failedSend());

        relay.publishUnprocessedEvents();

        verify(kafkaTemplate, times(1)).send(any(ProducerRecord.class));
        verify(outboxEventRepository, never()).save(any());
    }

    @Test
    void publishesEventsInOrderReturnedByRepository() {
        OutboxEvent first = event(OutboxEventType.PAYMENT_AUTHORIZED);
        OutboxEvent second = event(OutboxEventType.PAYMENT_CAPTURED);
        OutboxEvent third = event(OutboxEventType.PAYMENT_REFUNDED);
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of(first, second, third));
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(successfulSend(), successfulSend(), successfulSend());

        relay.publishUnprocessedEvents();

        InOrder inOrder = inOrder(kafkaTemplate);
        ArgumentCaptor<ProducerRecord<String, String>> recordCaptor = ArgumentCaptor.forClass(ProducerRecord.class);
        inOrder.verify(kafkaTemplate, times(3)).send(recordCaptor.capture());
        assertThat(recordCaptor.getAllValues())
                .extracting(ProducerRecord::key)
                .containsExactly(
                        first.getAggregateId().toString(),
                        second.getAggregateId().toString(),
                        third.getAggregateId().toString());
    }

    @Test
    void respectsConfiguredBatchSizeViaPageable() {
        when(outboxEventRepository.findByProcessedAtIsNullOrderByCreatedAtAsc(any(Pageable.class)))
                .thenReturn(List.of());

        relay.publishUnprocessedEvents();

        ArgumentCaptor<Pageable> pageableCaptor = ArgumentCaptor.forClass(Pageable.class);
        verify(outboxEventRepository).findByProcessedAtIsNullOrderByCreatedAtAsc(pageableCaptor.capture());
        assertThat(pageableCaptor.getValue().getPageNumber()).isEqualTo(0);
        assertThat(pageableCaptor.getValue().getPageSize()).isEqualTo(BATCH_SIZE);
    }
}
