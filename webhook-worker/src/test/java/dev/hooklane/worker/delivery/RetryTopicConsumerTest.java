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
class RetryTopicConsumerTest {

    @Mock
    private DeliveryProcessor deliveryProcessor;
    @Mock
    private Acknowledgment ack;

    private ObjectMapper mapper;
    private RetryTopicConsumer consumer;

    @BeforeEach
    void setUp() {
        mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        consumer = new RetryTopicConsumer(mapper, deliveryProcessor) {
            @Override
            protected void waitUntilNotBefore(Instant notBefore) {
                // Skip real wall-clock sleep in unit test
            }
        };
    }

    @Test
    void processesValidRetryMessageAndAcks() throws Exception {
        DeliveryJob job = DeliveryJob.initial(
                UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                "order.created", "{}", 1L, Instant.now(), false
        ).withNextAttempt(1, Instant.now().plusSeconds(5));

        ConsumerRecord<String, String> record = new ConsumerRecord<>(
                WebhookTopics.DELIVERIES_RETRY_0, 0, 1L, job.endpointId().toString(), mapper.writeValueAsString(job)
        );
        consumer.onRetry0(record, ack);

        verify(deliveryProcessor).process(job);
        verify(ack).acknowledge();
    }

    @Test
    void routesPoisonRetryMessageToDlt() {
        ConsumerRecord<String, String> bad = new ConsumerRecord<>(
                WebhookTopics.DELIVERIES_RETRY_1, 0, 2L, "ep-bad", "not-json"
        );
        consumer.onRetry1(bad, ack);

        verify(deliveryProcessor).publishPoisonPillToDlt(eq("ep-bad"), eq("not-json"), anyString());
        verify(deliveryProcessor, never()).process(any());
        verify(ack).acknowledge();
    }
}
