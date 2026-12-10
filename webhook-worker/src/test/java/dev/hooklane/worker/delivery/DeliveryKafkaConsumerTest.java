package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.DeliveryJob;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import java.time.Instant;
import java.util.UUID;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class DeliveryKafkaConsumerTest {

    @Mock
    private DeliveryProcessor deliveryProcessor;
    @Mock
    private Acknowledgment acknowledgment;

    private ObjectMapper objectMapper;
    private DeliveryKafkaConsumer consumer;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        consumer = new DeliveryKafkaConsumer(objectMapper, deliveryProcessor);
    }

    @Test
    void routesPoisonPillToDltAndCommitsOffsetSoQueueDoesNotStall() {
        ConsumerRecord<String, String> badRecord = new ConsumerRecord<>(
                WebhookTopics.DELIVERIES_MAIN, 0, 10L, "ep-1", "{corrupted-json"
        );

        consumer.onMessage(badRecord, acknowledgment);

        verify(deliveryProcessor).publishPoisonPillToDlt(eq("ep-1"), eq("{corrupted-json"), anyString());
        verify(deliveryProcessor, never()).process(any());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void processesValidJobAndAcknowledgesOffset() throws Exception {
        DeliveryJob job = DeliveryJob.initial(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "invoice.paid", "{\"id\":1}", 3L, Instant.now(), false
        );
        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                WebhookTopics.DELIVERIES_MAIN, 1, 20L, job.endpointId().toString(), objectMapper.writeValueAsString(job)
        );

        consumer.onMessage(record, acknowledgment);

        verify(deliveryProcessor).process(job);
        verify(acknowledgment).acknowledge();
    }
}
