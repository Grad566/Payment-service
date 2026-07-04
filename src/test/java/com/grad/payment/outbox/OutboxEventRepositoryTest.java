package com.grad.payment.outbox;

import com.grad.payment.AbstractRepositoryTest;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jpa.test.autoconfigure.TestEntityManager;
import org.springframework.data.domain.PageRequest;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxEventRepositoryTest extends AbstractRepositoryTest {

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private TestEntityManager entityManager;

    @Test
    void findsOnlyUnprocessedEventsOrderedByCreatedAt() {
        OutboxEvent older = OutboxEvent.of(UUID.randomUUID(), OutboxEventType.PAYMENT_AUTHORIZED, "{}");
        outboxEventRepository.saveAndFlush(older);

        OutboxEvent newer = OutboxEvent.of(UUID.randomUUID(), OutboxEventType.PAYMENT_CAPTURED, "{}");
        outboxEventRepository.saveAndFlush(newer);

        OutboxEvent processed = OutboxEvent.of(UUID.randomUUID(), OutboxEventType.PAYMENT_REFUNDED, "{}");
        processed.markProcessed();
        outboxEventRepository.saveAndFlush(processed);

        entityManager.clear();

        List<OutboxEvent> unprocessed = outboxEventRepository
                .findByProcessedAtIsNullOrderByCreatedAtAsc(PageRequest.of(0, 10));

        assertThat(unprocessed)
                .extracting(OutboxEvent::getId)
                .containsExactly(older.getId(), newer.getId());
        assertThat(unprocessed).allMatch(event -> !event.isProcessed());
    }
}
