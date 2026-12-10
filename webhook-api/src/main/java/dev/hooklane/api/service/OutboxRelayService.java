package dev.hooklane.api.service;

import dev.hooklane.api.config.ApiProperties;
import dev.hooklane.api.domain.DomainRecords.OutboxRow;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.concurrent.TimeUnit;

@Service
public class OutboxRelayService {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayService.class);

    private final OutboxRepository outboxRepository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final TransactionTemplate transactionTemplate;
    private final ApiProperties properties;
    private final ApiMetrics apiMetrics;

    public OutboxRelayService(
            OutboxRepository outboxRepository,
            KafkaTemplate<String, String> kafkaTemplate,
            TransactionTemplate transactionTemplate,
            ApiProperties properties,
            ApiMetrics apiMetrics
    ) {
        this.outboxRepository = outboxRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.transactionTemplate = transactionTemplate;
        this.properties = properties;
        this.apiMetrics = apiMetrics;
    }

    /**
     * Polls unpublished outbox rows using {@code FOR UPDATE SKIP LOCKED}, publishes each to Kafka
     * awaiting broker ack, and marks {@code published_at} only after ack succeeds.
     */
    @Scheduled(fixedDelayString = "${hooklane.api.outbox-poll-interval-ms:200}")
    public int relayBatch() {
        Integer relayed = transactionTemplate.execute(status -> {
            List<OutboxRow> rows = outboxRepository.claimUnpublishedBatch(properties.outboxBatchSize());
            if (rows.isEmpty()) {
                return 0;
            }
            int publishedCount = 0;
            for (OutboxRow row : rows) {
                try {
                    kafkaTemplate.send(row.topic(), row.partitionKey(), row.payload())
                            .get(5, TimeUnit.SECONDS);
                    outboxRepository.markPublished(row.id(), Instant.now());
                    publishedCount++;
                } catch (Exception ex) {
                    apiMetrics.recordOutboxRelayError();
                    log.error("Failed to relay outbox row {} to topic {}: {}", row.id(), row.topic(), ex.getMessage());
                    // Leave row unpublished so the next poll retries it cleanly
                    break;
                }
            }
            apiMetrics.recordOutboxRelayed(publishedCount);
            return publishedCount;
        });
        apiMetrics.updateOutboxPending(outboxRepository.countUnpublished());
        return relayed == null ? 0 : relayed;
    }

    /**
     * Periodically deletes old published outbox rows so the table stays compact.
     */
    @Scheduled(cron = "${hooklane.api.outbox-cleanup-cron:0 0 * * * *}")
    public int cleanupOldPublishedRows() {
        Instant cutoff = Instant.now().minus(properties.outboxRetentionDays(), ChronoUnit.DAYS);
        int deleted = outboxRepository.deletePublishedBefore(cutoff);
        if (deleted > 0) {
            log.info("Cleaned up {} published outbox rows older than {}", deleted, cutoff);
        }
        return deleted;
    }
}
