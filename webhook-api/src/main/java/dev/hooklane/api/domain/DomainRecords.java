package dev.hooklane.api.domain;

import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryStatus;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class DomainRecords {

    private DomainRecords() {
    }

    public record ApplicationRecord(
            UUID id,
            String name,
            String apiKeyHash,
            String apiKeyPrefix,
            Instant createdAt
    ) {
    }

    public record EndpointRecord(
            UUID id,
            UUID applicationId,
            String url,
            String description,
            String signingSecret,
            String previousSigningSecret,
            Instant secretRotationExpiresAt,
            boolean enabled,
            int rateLimitPerSec,
            int maxConcurrency,
            List<String> eventTypes,
            long nextSequence,
            Instant createdAt,
            Instant updatedAt
    ) {
        public boolean matchesEventType(String eventType) {
            return eventTypes == null || eventTypes.isEmpty() || eventTypes.contains("*") || eventTypes.contains(eventType);
        }
    }

    public record EventRecord(
            UUID id,
            UUID applicationId,
            String eventType,
            String idempotencyKey,
            String payload,
            Instant createdAt
    ) {
    }

    public record DeliveryRecord(
            UUID id,
            UUID eventId,
            UUID applicationId,
            UUID endpointId,
            long seq,
            DeliveryStatus status,
            int attemptCount,
            Instant nextRetryAt,
            Integer lastHttpStatus,
            String lastError,
            UUID replayOfId,
            Instant createdAt,
            Instant updatedAt,
            Instant completedAt
    ) {
    }

    public record DeliveryAttemptRecord(
            UUID id,
            UUID deliveryId,
            UUID endpointId,
            int attemptNumber,
            AttemptOutcome outcome,
            Integer httpStatus,
            long latencyMs,
            String responseBodySnippet,
            String errorMessage,
            Instant attemptedAt
    ) {
    }

    public record OutboxRow(
            UUID id,
            UUID aggregateId,
            String topic,
            String partitionKey,
            String payload,
            Instant createdAt,
            Instant publishedAt
    ) {
    }
}
