package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.DeliveryJob;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;

/**
 * Non-blocking Kafka retry tier consumers ({@code retry-0} through {@code retry-4}).
 *
 * <p>Each tier carries messages with uniform exponential backoff ({@code 5s, 15s, 45s, 2m15s, 6m45s}),
 * keeping slow/failing endpoints completely isolated from the main {@code webhook.deliveries} topic.
 */
@Component
public class RetryTopicConsumer {

    private static final Logger log = LoggerFactory.getLogger(RetryTopicConsumer.class);

    private final ObjectMapper objectMapper;
    private final DeliveryProcessor deliveryProcessor;

    public RetryTopicConsumer(ObjectMapper objectMapper, DeliveryProcessor deliveryProcessor) {
        this.objectMapper = objectMapper;
        this.deliveryProcessor = deliveryProcessor;
    }

    @KafkaListener(id = "retryTier0Listener", topics = WebhookTopics.DELIVERIES_RETRY_0, groupId = "${hooklane.worker.consumer-group:hooklane-workers}-retry-0")
    public void onRetry0(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handleRetryRecord(record, ack);
    }

    @KafkaListener(id = "retryTier1Listener", topics = WebhookTopics.DELIVERIES_RETRY_1, groupId = "${hooklane.worker.consumer-group:hooklane-workers}-retry-1")
    public void onRetry1(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handleRetryRecord(record, ack);
    }

    @KafkaListener(id = "retryTier2Listener", topics = WebhookTopics.DELIVERIES_RETRY_2, groupId = "${hooklane.worker.consumer-group:hooklane-workers}-retry-2")
    public void onRetry2(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handleRetryRecord(record, ack);
    }

    @KafkaListener(id = "retryTier3Listener", topics = WebhookTopics.DELIVERIES_RETRY_3, groupId = "${hooklane.worker.consumer-group:hooklane-workers}-retry-3")
    public void onRetry3(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handleRetryRecord(record, ack);
    }

    @KafkaListener(id = "retryTier4Listener", topics = WebhookTopics.DELIVERIES_RETRY_4, groupId = "${hooklane.worker.consumer-group:hooklane-workers}-retry-4")
    public void onRetry4(ConsumerRecord<String, String> record, Acknowledgment ack) {
        handleRetryRecord(record, ack);
    }

    void handleRetryRecord(ConsumerRecord<String, String> record, Acknowledgment ack) {
        DeliveryJob job;
        try {
            if (record.value() == null || record.value().isBlank()) {
                throw new IllegalArgumentException("Empty retry payload");
            }
            job = objectMapper.readValue(record.value(), DeliveryJob.class);
            if (job.deliveryId() == null || job.endpointId() == null || job.payload() == null) {
                throw new IllegalArgumentException("Retry DeliveryJob missing required fields");
            }
        } catch (JsonProcessingException | IllegalArgumentException badData) {
            deliveryProcessor.publishPoisonPillToDlt(record.key(), record.value(), badData.getMessage());
            ack.acknowledge();
            return;
        }

        waitUntilNotBefore(job.notBefore());
        deliveryProcessor.process(job);
        ack.acknowledge();
        log.debug("Processed retry attempt {} for delivery {} from {}", job.attempt(), job.deliveryId(), record.topic());
    }

    protected void waitUntilNotBefore(Instant notBefore) {
        if (notBefore == null) {
            return;
        }
        long remainingMs = Duration.between(Instant.now(), notBefore).toMillis();
        if (remainingMs > 0) {
            try {
                // Cap single sleep under max.poll.interval.ms safety margin
                Thread.sleep(Math.min(remainingMs, 60_000L));
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
