package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.DeliveryEventUpdate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

/**
 * Publishes real-time delivery attempt updates to Redis Pub/Sub so {@code webhook-api}
 * can push live SSE updates to connected dashboards without polling Postgres.
 */
@Component
public class DeliveryEventPublisher {

    private static final Logger log = LoggerFactory.getLogger(DeliveryEventPublisher.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;

    public DeliveryEventPublisher(StringRedisTemplate redisTemplate, ObjectMapper objectMapper) {
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
    }

    public void publish(DeliveryEventUpdate update) {
        try {
            String channel = WebhookTopics.sseChannelForApplication(update.applicationId().toString());
            String json = objectMapper.writeValueAsString(update);
            redisTemplate.convertAndSend(channel, json);
        } catch (Exception ex) {
            log.debug("Unable to publish live SSE update for delivery {}: {}", update.deliveryId(), ex.getMessage());
        }
    }
}
