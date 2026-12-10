package dev.hooklane.common.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Real-time delivery status update published over Redis Pub/Sub for SSE clients.
 */
public record DeliveryEventUpdate(
        UUID applicationId,
        UUID deliveryId,
        UUID eventId,
        UUID endpointId,
        DeliveryStatus status,
        AttemptOutcome outcome,
        Integer httpStatus,
        int attemptNumber,
        long latencyMs,
        String errorMessage,
        Instant timestamp
) {
}
