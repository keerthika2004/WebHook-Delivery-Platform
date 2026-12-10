package dev.hooklane.common.model;

import java.time.Instant;
import java.util.UUID;

/**
 * Kafka message contract representing a webhook delivery job.
 */
public record DeliveryJob(
        UUID deliveryId,
        UUID eventId,
        UUID applicationId,
        UUID endpointId,
        String eventType,
        String payload,
        long sequence,
        int attempt,
        Instant createdAt,
        Instant notBefore,
        boolean replay
) {
    public DeliveryJob withNextAttempt(int nextAttempt, Instant nextNotBefore) {
        return new DeliveryJob(
                deliveryId,
                eventId,
                applicationId,
                endpointId,
                eventType,
                payload,
                sequence,
                nextAttempt,
                createdAt,
                nextNotBefore,
                replay
        );
    }

    public static DeliveryJob initial(
            UUID deliveryId,
            UUID eventId,
            UUID applicationId,
            UUID endpointId,
            String eventType,
            String payload,
            long sequence,
            Instant createdAt,
            boolean replay
    ) {
        return new DeliveryJob(
                deliveryId,
                eventId,
                applicationId,
                endpointId,
                eventType,
                payload,
                sequence,
                0,
                createdAt,
                createdAt,
                replay
        );
    }
}
