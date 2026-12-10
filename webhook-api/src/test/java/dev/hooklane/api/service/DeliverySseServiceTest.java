package dev.hooklane.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryEventUpdate;
import dev.hooklane.common.model.DeliveryStatus;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.DefaultMessage;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DeliverySseServiceTest {

    @Test
    void subscribesAndHandlesRedisPubSubBroadcasts() throws Exception {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        DeliverySseService sseService = new DeliverySseService(mapper);
        UUID appId = UUID.randomUUID();

        var emitter = sseService.subscribe(appId);
        assertThat(sseService.activeSubscribers(appId)).isEqualTo(1);

        DeliveryEventUpdate update = new DeliveryEventUpdate(
                appId, UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                DeliveryStatus.SUCCEEDED, AttemptOutcome.SUCCEEDED, 200, 1, 25L, null, Instant.now()
        );
        byte[] body = mapper.writeValueAsString(update).getBytes(StandardCharsets.UTF_8);
        sseService.onMessage(new DefaultMessage("hooklane:sse:app:x".getBytes(StandardCharsets.UTF_8), body), null);

        emitter.complete();
        assertThat(sseService.activeSubscribers(UUID.randomUUID())).isZero();
    }
}
