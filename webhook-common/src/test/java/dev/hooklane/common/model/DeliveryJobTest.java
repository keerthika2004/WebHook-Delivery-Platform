package dev.hooklane.common.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DeliveryJobTest {

    @Test
    void serializesAndAdvancesAttemptsCleanly() throws Exception {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        Instant created = Instant.parse("2026-01-01T10:00:00Z");

        DeliveryJob job = DeliveryJob.initial(
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                UUID.randomUUID(),
                "invoice.paid",
                "{\"id\":\"inv_1\"}",
                42L,
                created,
                false
        );

        String json = mapper.writeValueAsString(job);
        DeliveryJob restored = mapper.readValue(json, DeliveryJob.class);
        assertThat(restored).isEqualTo(job);

        DeliveryJob next = restored.withNextAttempt(1, created.plusSeconds(5));
        assertThat(next.attempt()).isEqualTo(1);
        assertThat(next.notBefore()).isEqualTo(created.plusSeconds(5));
        assertThat(next.deliveryId()).isEqualTo(job.deliveryId());
    }
}
