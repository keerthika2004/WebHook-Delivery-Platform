package dev.hooklane.api.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.DeliveryRepository;
import dev.hooklane.api.repository.EndpointRepository;
import dev.hooklane.api.repository.EventRepository;
import dev.hooklane.api.repository.OutboxRepository;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.model.DeliveryStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

/**
 * Replays failed {@code DEAD} deliveries safely using a rate-limited batch mechanism
 * so recovering customer servers are never self-DDoSed and live traffic is never starved.
 */
@Service
public class DlqReplayService {

    private static final Logger log = LoggerFactory.getLogger(DlqReplayService.class);
    public static final int DEFAULT_REPLAY_RATE_PER_SEC = 50;
    public static final int MAX_REPLAY_RATE_PER_SEC = 200;

    public record BulkReplayResult(
            UUID endpointId,
            int replayedCount,
            int ratePerSec,
            List<UUID> newDeliveryIds
    ) {
    }

    private final DeliveryRepository deliveryRepository;
    private final EventRepository eventRepository;
    private final EndpointRepository endpointRepository;
    private final OutboxRepository outboxRepository;
    private final TransactionTemplate transactionTemplate;
    private final ObjectMapper objectMapper;
    private final ApiMetrics apiMetrics;

    public DlqReplayService(
            DeliveryRepository deliveryRepository,
            EventRepository eventRepository,
            EndpointRepository endpointRepository,
            OutboxRepository outboxRepository,
            TransactionTemplate transactionTemplate,
            ObjectMapper objectMapper,
            ApiMetrics apiMetrics
    ) {
        this.deliveryRepository = deliveryRepository;
        this.eventRepository = eventRepository;
        this.endpointRepository = endpointRepository;
        this.outboxRepository = outboxRepository;
        this.transactionTemplate = transactionTemplate;
        this.objectMapper = objectMapper;
        this.apiMetrics = apiMetrics;
    }

    public DeliveryRecord replaySingle(UUID applicationId, UUID deliveryId) {
        DeliveryRecord original = deliveryRepository.findByIdAndApplicationId(deliveryId, applicationId)
                .orElseThrow(() -> new NoSuchElementException("Delivery not found: " + deliveryId));
        if (original.status() != DeliveryStatus.DEAD) {
            throw new IllegalArgumentException("Only DEAD deliveries can be replayed; current status=" + original.status());
        }
        DeliveryRecord replayed = enqueueReplayTransaction(applicationId, original);
        apiMetrics.recordDlqReplayed(1);
        return replayed;
    }

    /**
     * Replays up to {@code maxCount} DEAD deliveries for an endpoint, throttled to {@code ratePerSec}
     * (capped at {@value #MAX_REPLAY_RATE_PER_SEC}/sec) to protect the recovering customer endpoint.
     */
    public BulkReplayResult replayDeadForEndpoint(
            UUID applicationId,
            UUID endpointId,
            Instant since,
            int maxCount,
            Integer ratePerSec
    ) {
        int safeRate = ratePerSec == null || ratePerSec <= 0
                ? DEFAULT_REPLAY_RATE_PER_SEC
                : Math.min(ratePerSec, MAX_REPLAY_RATE_PER_SEC);
        int safeMax = Math.max(1, Math.min(maxCount <= 0 ? 100 : maxCount, 500));

        List<DeliveryRecord> deadDeliveries = deliveryRepository.findDeadDeliveriesForEndpoint(
                applicationId, endpointId, since, safeMax
        );
        long intervalMs = Math.max(1L, 1000L / safeRate);
        List<UUID> replayedIds = new ArrayList<>(deadDeliveries.size());

        for (int i = 0; i < deadDeliveries.size(); i++) {
            DeliveryRecord replayed = enqueueReplayTransaction(applicationId, deadDeliveries.get(i));
            replayedIds.add(replayed.id());
            if (i < deadDeliveries.size() - 1) {
                throttleSleep(intervalMs);
            }
        }
        apiMetrics.recordDlqReplayed(replayedIds.size());
        log.info("Throttled DLQ replay enqueued {} deliveries for endpoint {} at {} events/sec",
                replayedIds.size(), endpointId, safeRate);
        return new BulkReplayResult(endpointId, replayedIds.size(), safeRate, replayedIds);
    }

    protected void throttleSleep(long intervalMs) {
        if (intervalMs <= 0) {
            return;
        }
        try {
            Thread.sleep(intervalMs);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private DeliveryRecord enqueueReplayTransaction(UUID applicationId, DeliveryRecord original) {
        return transactionTemplate.execute(status -> {
            EventRecord event = eventRepository.findByIdAndApplicationId(original.eventId(), applicationId)
                    .orElseThrow(() -> new NoSuchElementException("Event not found: " + original.eventId()));
            Instant now = Instant.now();
            long seq = endpointRepository.nextSequence(original.endpointId());
            UUID newDeliveryId = UUID.randomUUID();

            DeliveryRecord replayDelivery = deliveryRepository.insert(
                    newDeliveryId, event.id(), applicationId, original.endpointId(), seq, original.id(), now
            );
            DeliveryJob job = DeliveryJob.initial(
                    newDeliveryId, event.id(), applicationId, original.endpointId(),
                    event.eventType(), event.payload(), seq, now, true
            );
            outboxRepository.insert(
                    UUID.randomUUID(),
                    newDeliveryId,
                    WebhookTopics.DELIVERIES_MAIN,
                    original.endpointId().toString(),
                    serializeJob(job),
                    now
            );
            return replayDelivery;
        });
    }

    private String serializeJob(DeliveryJob job) {
        try {
            return objectMapper.writeValueAsString(job);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize replay DeliveryJob", ex);
        }
    }
}
