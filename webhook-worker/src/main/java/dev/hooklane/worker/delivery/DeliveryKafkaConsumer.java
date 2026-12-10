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

@Component
public class DeliveryKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(DeliveryKafkaConsumer.class);

    private final ObjectMapper objectMapper;
    private final DeliveryProcessor deliveryProcessor;

    public DeliveryKafkaConsumer(ObjectMapper objectMapper, DeliveryProcessor deliveryProcessor) {
        this.objectMapper = objectMapper;
        this.deliveryProcessor = deliveryProcessor;
    }

    @KafkaListener(
            id = "deliveriesMainListener",
            topics = WebhookTopics.DELIVERIES_MAIN,
            groupId = "${hooklane.worker.consumer-group:hooklane-workers}"
    )
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment acknowledgment) {
        DeliveryJob job;
        try {
            job = parseAndValidate(record.value());
        } catch (JsonProcessingException | IllegalArgumentException badData) {
            // Poison-pill guard: send malformed payload straight to DLT and commit offset so healthy traffic proceeds
            deliveryProcessor.publishPoisonPillToDlt(record.key(), record.value(), badData.getMessage());
            acknowledgment.acknowledge();
            return;
        }

        deliveryProcessor.process(job);
        acknowledgment.acknowledge();
        log.debug("Acknowledged delivery {} (partition={}, offset={})",
                job.deliveryId(), record.partition(), record.offset());
    }

    private DeliveryJob parseAndValidate(String rawJson) throws JsonProcessingException {
        if (rawJson == null || rawJson.isBlank()) {
            throw new IllegalArgumentException("Empty Kafka message payload");
        }
        DeliveryJob job = objectMapper.readValue(rawJson, DeliveryJob.class);
        if (job.deliveryId() == null || job.endpointId() == null || job.payload() == null) {
            throw new IllegalArgumentException("DeliveryJob missing required fields (deliveryId/endpointId/payload)");
        }
        return job;
    }
}
