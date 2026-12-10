package dev.hooklane.api.service;

import dev.hooklane.api.config.ApiProperties;
import dev.hooklane.api.domain.DomainRecords.OutboxRow;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.OutboxRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import dev.hooklane.common.kafka.WebhookTopics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OutboxRelayServiceTest {

    @Mock
    private OutboxRepository outboxRepository;
    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    private OutboxRelayService relayService;

    @BeforeEach
    void setUp() {
        TransactionTemplate txTemplate = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(mock(TransactionStatus.class));
            }
        };
        ApiProperties props = new ApiProperties(false, 200, 50, 7, 300, 12, 1);
        relayService = new OutboxRelayService(outboxRepository, kafkaTemplate, txTemplate, props, new ApiMetrics(new SimpleMeterRegistry()));
    }

    @Test
    void relaysClaimedBatchAndMarksPublishedOnlyAfterKafkaAck() {
        UUID row1Id = UUID.randomUUID();
        UUID row2Id = UUID.randomUUID();
        OutboxRow row1 = new OutboxRow(row1Id, UUID.randomUUID(), WebhookTopics.DELIVERIES_MAIN, "ep-1", "{\"a\":1}", Instant.now(), null);
        OutboxRow row2 = new OutboxRow(row2Id, UUID.randomUUID(), WebhookTopics.DELIVERIES_MAIN, "ep-2", "{\"a\":2}", Instant.now(), null);

        when(outboxRepository.claimUnpublishedBatch(50)).thenReturn(List.of(row1, row2));
        CompletableFuture<SendResult<String, String>> okFuture = CompletableFuture.completedFuture(null);
        CompletableFuture<SendResult<String, String>> failedFuture = CompletableFuture.failedFuture(new RuntimeException("broker down"));

        when(kafkaTemplate.send(WebhookTopics.DELIVERIES_MAIN, "ep-1", "{\"a\":1}")).thenReturn(okFuture);
        when(kafkaTemplate.send(WebhookTopics.DELIVERIES_MAIN, "ep-2", "{\"a\":2}")).thenReturn(failedFuture);

        int count = relayService.relayBatch();

        assertThat(count).isEqualTo(1);
        verify(outboxRepository).markPublished(eq(row1Id), any(Instant.class));
        verify(outboxRepository, never()).markPublished(eq(row2Id), any(Instant.class));
    }

    @Test
    void cleansUpOldPublishedOutboxRows() {
        when(outboxRepository.deletePublishedBefore(any(Instant.class))).thenReturn(15);
        assertThat(relayService.cleanupOldPublishedRows()).isEqualTo(15);
    }
}
