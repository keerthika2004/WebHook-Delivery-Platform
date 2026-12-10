package dev.hooklane.api.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.DeliveryRepository;
import dev.hooklane.api.repository.EndpointRepository;
import dev.hooklane.api.repository.EventRepository;
import dev.hooklane.api.repository.OutboxRepository;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.DeliveryJob;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Service
public class EventIngestionService {

    public record IngestResult(EventRecord event, List<DeliveryRecord> deliveries, boolean deduplicated) {
    }

    private final EventRepository eventRepository;
    private final EndpointRepository endpointRepository;
    private final DeliveryRepository deliveryRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final ApiMetrics apiMetrics;

    public EventIngestionService(
            EventRepository eventRepository,
            EndpointRepository endpointRepository,
            DeliveryRepository deliveryRepository,
            OutboxRepository outboxRepository,
            ObjectMapper objectMapper,
            ApiMetrics apiMetrics
    ) {
        this.eventRepository = eventRepository;
        this.endpointRepository = endpointRepository;
        this.deliveryRepository = deliveryRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.apiMetrics = apiMetrics;
    }

    /**
     * Atomically writes the event, per-endpoint delivery rows, and transactional outbox rows
     * inside a single PostgreSQL ACID transaction — eliminating dual-write loss.
     */
    @Transactional
    public IngestResult ingest(UUID applicationId, String eventType, String idempotencyKey, String payload) {
        if (eventType == null || eventType.isBlank()) {
            throw new IllegalArgumentException("eventType must not be blank");
        }
        if (payload == null || payload.isBlank()) {
            throw new IllegalArgumentException("payload must not be blank");
        }

        String normalizedKey = (idempotencyKey == null || idempotencyKey.isBlank()) ? null : idempotencyKey.trim();
        if (normalizedKey != null) {
            Optional<EventRecord> existing = eventRepository.findByApplicationIdAndIdempotencyKey(applicationId, normalizedKey);
            if (existing.isPresent()) {
                List<DeliveryRecord> existingDeliveries = deliveryRepository.findByEventId(existing.get().id());
                apiMetrics.recordEventIngested(true);
                return new IngestResult(existing.get(), existingDeliveries, true);
            }
        }

        Instant now = Instant.now();
        EventRecord event = eventRepository.insert(
                UUID.randomUUID(), applicationId, eventType.trim(), normalizedKey, payload, now
        );

        List<EndpointRecord> matchingEndpoints = endpointRepository.findEnabledByApplicationId(applicationId)
                .stream()
                .filter(ep -> ep.matchesEventType(event.eventType()))
                .toList();

        List<DeliveryRecord> deliveries = new ArrayList<>(matchingEndpoints.size());
        for (EndpointRecord endpoint : matchingEndpoints) {
            long seq = endpointRepository.nextSequence(endpoint.id());
            UUID deliveryId = UUID.randomUUID();
            DeliveryRecord delivery = deliveryRepository.insert(
                    deliveryId, event.id(), applicationId, endpoint.id(), seq, null, now
            );
            deliveries.add(delivery);

            DeliveryJob job = DeliveryJob.initial(
                    deliveryId, event.id(), applicationId, endpoint.id(),
                    event.eventType(), event.payload(), seq, now, false
            );
            outboxRepository.insert(
                    UUID.randomUUID(),
                    deliveryId,
                    WebhookTopics.DELIVERIES_MAIN,
                    endpoint.id().toString(),
                    serializeJob(job),
                    now
            );
        }
        apiMetrics.recordEventIngested(false);
        return new IngestResult(event, deliveries, false);
    }

    public Optional<EventRecord> findEvent(UUID applicationId, UUID eventId) {
        return eventRepository.findByIdAndApplicationId(eventId, applicationId);
    }

    private String serializeJob(DeliveryJob job) {
        try {
            return objectMapper.writeValueAsString(job);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize DeliveryJob", ex);
        }
    }
}
