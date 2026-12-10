package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.model.DeliveryStatus;
import dev.hooklane.worker.domain.EndpointSnapshot;
import dev.hooklane.worker.repository.WorkerRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

@Service
public class DeliveryProcessor {

    private static final Logger log = LoggerFactory.getLogger(DeliveryProcessor.class);

    private final WorkerRepository workerRepository;
    private final HttpWebhookDispatcher dispatcher;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    public DeliveryProcessor(
            WorkerRepository workerRepository,
            HttpWebhookDispatcher dispatcher,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper
    ) {
        this.workerRepository = workerRepository;
        this.dispatcher = dispatcher;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
    }

    public HttpWebhookDispatcher.DispatchResult process(DeliveryJob job) {
        int attemptNumber = job.attempt() + 1;
        Instant now = Instant.now();

        Optional<EndpointSnapshot> endpointOpt = workerRepository.findEndpointById(job.endpointId());
        if (endpointOpt.isEmpty() || !endpointOpt.get().enabled()) {
            String reason = endpointOpt.isEmpty() ? "Endpoint deleted" : "Endpoint disabled";
            workerRepository.recordAttempt(
                    job.deliveryId(), job.endpointId(), attemptNumber,
                    AttemptOutcome.PERMANENT_FAILURE, null, 0L, null, reason, now
            );
            workerRepository.updateDeliveryStatus(
                    job.deliveryId(), DeliveryStatus.DEAD, attemptNumber, null, null, reason, now
            );
            publishToTopic(WebhookTopics.DELIVERIES_DLT, job.endpointId().toString(), serializeJob(job));
            return new HttpWebhookDispatcher.DispatchResult(AttemptOutcome.PERMANENT_FAILURE, null, 0L, null, reason);
        }

        EndpointSnapshot endpoint = endpointOpt.get();
        HttpWebhookDispatcher.DispatchResult result = dispatcher.dispatch(job, endpoint);

        workerRepository.recordAttempt(
                job.deliveryId(),
                job.endpointId(),
                attemptNumber,
                result.outcome(),
                result.httpStatus(),
                result.latencyMs(),
                result.responseBodySnippet(),
                result.errorMessage(),
                Instant.now()
        );

        if (result.outcome() == AttemptOutcome.SUCCEEDED) {
            workerRepository.updateDeliveryStatus(
                    job.deliveryId(), DeliveryStatus.SUCCEEDED, attemptNumber, null,
                    result.httpStatus(), null, Instant.now()
            );
            return result;
        }

        // Permanent failure or SSRF blocked -> straight to DEAD + DLT
        workerRepository.updateDeliveryStatus(
                job.deliveryId(), DeliveryStatus.DEAD, attemptNumber, null,
                result.httpStatus(), result.errorMessage(), Instant.now()
        );
        publishToTopic(WebhookTopics.DELIVERIES_DLT, job.endpointId().toString(), serializeJob(job));
        return result;
    }

    public void publishPoisonPillToDlt(String key, String rawPayload, String errorReason) {
        log.error("Poison-pill message routed to DLT (key={}): {}", key, errorReason);
        publishToTopic(WebhookTopics.DELIVERIES_DLT, key == null ? "poison-pill" : key, rawPayload == null ? "" : rawPayload);
    }

    protected void publishToTopic(String topic, String key, String payload) {
        try {
            kafkaTemplate.send(topic, key, payload).get(5, TimeUnit.SECONDS);
        } catch (Exception ex) {
            throw new IllegalStateException("Failed to publish to Kafka topic " + topic, ex);
        }
    }

    protected String serializeJob(DeliveryJob job) {
        try {
            return objectMapper.writeValueAsString(job);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize DeliveryJob", ex);
        }
    }
}
