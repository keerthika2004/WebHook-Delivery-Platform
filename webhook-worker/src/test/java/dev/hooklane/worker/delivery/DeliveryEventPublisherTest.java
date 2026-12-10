package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryEventUpdate;
import dev.hooklane.common.model.DeliveryStatus;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.time.Instant;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class DeliveryEventPublisherTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Test
    void publishesToApplicationChannelAndSwallowsRedisErrors() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        DeliveryEventPublisher publisher = new DeliveryEventPublisher(redisTemplate, mapper);
        UUID appId = UUID.randomUUID();
        DeliveryEventUpdate update = new DeliveryEventUpdate(
                appId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                DeliveryStatus.SUCCEEDED, AttemptOutcome.SUCCEEDED, 200, 1, 18L, null, Instant.now()
        );

        publisher.publish(update);
        verify(redisTemplate).convertAndSend(eq(WebhookTopics.sseChannelForApplication(appId.toString())), anyString());

        doThrow(new RuntimeException("redis down")).when(redisTemplate).convertAndSend(anyString(), anyString());
        publisher.publish(update); // must not throw
    }
}
