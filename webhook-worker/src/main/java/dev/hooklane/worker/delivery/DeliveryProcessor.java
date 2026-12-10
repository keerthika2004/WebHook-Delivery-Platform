package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryEventUpdate;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.model.DeliveryStatus;
import dev.hooklane.worker.config.WorkerProperties;
import dev.hooklane.worker.domain.EndpointSnapshot;
import dev.hooklane.worker.metrics.WorkerMetrics;
import dev.hooklane.worker.repository.WorkerRepository;
import dev.hooklane.worker.resilience.EndpointBulkhead;
import dev.hooklane.worker.resilience.RedisCircuitBreaker;
import dev.hooklane.worker.resilience.RedisTokenBucketRateLimiter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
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
    private final RedisCircuitBreaker circuitBreaker;
    private final RedisTokenBucketRateLimiter rateLimiter;
    private final EndpointBulkhead bulkhead;
    private final WorkerProperties properties;
    private final DeliveryEventPublisher eventPublisher;
    private final WorkerMetrics workerMetrics;
    private final GracefulShutdownCoordinator shutdownCoordinator;

    public DeliveryProcessor(
            WorkerRepository workerRepository,
            HttpWebhookDispatcher dispatcher,
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper,
            RedisCircuitBreaker circuitBreaker,
            RedisTokenBucketRateLimiter rateLimiter,
            EndpointBulkhead bulkhead,
            WorkerProperties properties,
            DeliveryEventPublisher eventPublisher,
            WorkerMetrics workerMetrics,
            GracefulShutdownCoordinator shutdownCoordinator
    ) {
        this.workerRepository = workerRepository;
        this.dispatcher = dispatcher;
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.circuitBreaker = circuitBreaker;
        this.rateLimiter = rateLimiter;
        this.bulkhead = bulkhead;
        this.properties = properties;
        this.eventPublisher = eventPublisher;
        this.workerMetrics = workerMetrics;
        this.shutdownCoordinator = shutdownCoordinator;
    }

    public HttpWebhookDispatcher.DispatchResult process(DeliveryJob job) {
        shutdownCoordinator.beginDelivery();
        try {
            return processInternal(job);
        } finally {
            shutdownCoordinator.endDelivery();
        }
    }

    private HttpWebhookDispatcher.DispatchResult processInternal(DeliveryJob job) {
        int attemptNumber = job.attempt() + 1;
        Instant now = Instant.now();

        Optional<EndpointSnapshot> endpointOpt = workerRepository.findEndpointById(job.endpointId());
        if (endpointOpt.isEmpty() || !endpointOpt.get().enabled()) {
            String reason = endpointOpt.isEmpty() ? "Endpoint deleted" : "Endpoint disabled";
            return markDead(job, attemptNumber, AttemptOutcome.PERMANENT_FAILURE, null, 0L, null, reason, now);
        }

        EndpointSnapshot endpoint = endpointOpt.get();

        // Layer 1: Shared Redis Circuit Breaker across all worker pods
        RedisCircuitBreaker.State cbState = circuitBreaker.checkAndPermit(endpoint.id());
        if (cbState == RedisCircuitBreaker.State.OPEN) {
            return scheduleRetryOrDead(
                    job, attemptNumber, AttemptOutcome.CIRCUIT_OPEN,
                    null, 0L, null, "Circuit breaker OPEN for endpoint " + endpoint.id(), now
            );
        }

        // Layer 2: Per-endpoint Redis Token-Bucket rate limiter
        if (!rateLimiter.tryConsume(endpoint.id(), endpoint.rateLimitPerSec())) {
            return scheduleRetryOrDead(
                    job, attemptNumber, AttemptOutcome.RATE_LIMITED,
                    429, 0L, null, "Endpoint rate limit exceeded (" + endpoint.rateLimitPerSec() + "/s)", now
            );
        }

        // Layer 3: Per-endpoint concurrency bulkhead so hanging endpoints never starve healthy traffic
        int maxConc = endpoint.maxConcurrency() > 0
                ? endpoint.maxConcurrency()
                : properties.defaultMaxConcurrencyPerEndpoint();
        if (!bulkhead.tryAcquire(endpoint.id(), maxConc)) {
            return scheduleRetryOrDead(
                    job, attemptNumber, AttemptOutcome.RATE_LIMITED,
                    null, 0L, null, "Per-endpoint concurrency bulkhead saturated (" + maxConc + ")", now
            );
        }

        HttpWebhookDispatcher.DispatchResult result;
        try {
            result = dispatcher.dispatch(job, endpoint);
        } finally {
            bulkhead.release(endpoint.id());
        }

        Instant finishedAt = Instant.now();
        if (result.outcome() == AttemptOutcome.SUCCEEDED) {
            circuitBreaker.recordSuccess(endpoint.id());
            workerRepository.recordAttempt(
                    job.deliveryId(), job.endpointId(), attemptNumber,
                    AttemptOutcome.SUCCEEDED, result.httpStatus(), result.latencyMs(),
                    result.responseBodySnippet(), null, finishedAt
            );
            workerRepository.updateDeliveryStatus(
                    job.deliveryId(), DeliveryStatus.SUCCEEDED, attemptNumber, null,
                    result.httpStatus(), null, finishedAt
            );
            workerMetrics.recordAttempt(AttemptOutcome.SUCCEEDED, result.httpStatus(), result.latencyMs(), e2eMs(job, finishedAt));
            publishUpdate(job, DeliveryStatus.SUCCEEDED, AttemptOutcome.SUCCEEDED, result.httpStatus(), attemptNumber, result.latencyMs(), null, finishedAt);
            return result;
        }

        if (result.outcome() == AttemptOutcome.RETRYABLE_FAILURE) {
            if (circuitBreaker.recordFailure(endpoint.id()) == RedisCircuitBreaker.State.OPEN) {
                workerMetrics.recordCircuitBreakerOpened();
            }
            return scheduleRetryOrDead(
                    job, attemptNumber, AttemptOutcome.RETRYABLE_FAILURE,
                    result.httpStatus(), result.latencyMs(), result.responseBodySnippet(),
                    result.errorMessage(), finishedAt
            );
        }

        // Permanent 4xx / SSRF blocked -> straight to DEAD + DLT without wasting retries
        return markDead(
                job, attemptNumber, result.outcome(),
                result.httpStatus(), result.latencyMs(), result.responseBodySnippet(),
                result.errorMessage(), finishedAt
        );
    }

    public void publishPoisonPillToDlt(String key, String rawPayload, String errorReason) {
        log.error("Poison-pill message routed to DLT (key={}): {}", key, errorReason);
        workerMetrics.recordDlt("poison_pill");
        publishToTopic(WebhookTopics.DELIVERIES_DLT, key == null ? "poison-pill" : key, rawPayload == null ? "" : rawPayload);
    }

    private HttpWebhookDispatcher.DispatchResult scheduleRetryOrDead(
            DeliveryJob job,
            int attemptNumber,
            AttemptOutcome outcome,
            Integer httpStatus,
            long latencyMs,
            String snippet,
            String errorMessage,
            Instant now
    ) {
        workerRepository.recordAttempt(
                job.deliveryId(), job.endpointId(), attemptNumber,
                outcome, httpStatus, latencyMs, snippet, errorMessage, now
        );
        workerMetrics.recordAttempt(outcome, httpStatus, latencyMs, e2eMs(job, now));

        int retryTier = job.attempt();
        if (retryTier < WebhookTopics.MAX_RETRY_TIERS) {
            Duration delay = WebhookTopics.retryDelayForTier(retryTier);
            Instant nextRetryAt = now.plus(delay);
            String retryTopic = WebhookTopics.retryTopicForTier(retryTier);
            DeliveryJob nextJob = job.withNextAttempt(attemptNumber, nextRetryAt);

            workerRepository.updateDeliveryStatus(
                    job.deliveryId(), DeliveryStatus.RETRYING, attemptNumber,
                    nextRetryAt, httpStatus, errorMessage, now
            );
            publishToTopic(retryTopic, job.endpointId().toString(), serializeJob(nextJob));
            workerMetrics.recordRetryScheduled(retryTier);
            publishUpdate(job, DeliveryStatus.RETRYING, outcome, httpStatus, attemptNumber, latencyMs, errorMessage, now);
            log.info("Routed delivery {} (attempt={}) to {} (nextRetryAt={})",
                    job.deliveryId(), attemptNumber, retryTopic, nextRetryAt);
        } else {
            workerRepository.updateDeliveryStatus(
                    job.deliveryId(), DeliveryStatus.DEAD, attemptNumber,
                    null, httpStatus, errorMessage, now
            );
            publishToTopic(WebhookTopics.DELIVERIES_DLT, job.endpointId().toString(), serializeJob(job));
            workerMetrics.recordDlt("retries_exhausted");
            publishUpdate(job, DeliveryStatus.DEAD, outcome, httpStatus, attemptNumber, latencyMs, errorMessage, now);
            log.warn("Delivery {} exhausted all {} retry tiers; moved to DLT",
                    job.deliveryId(), WebhookTopics.MAX_RETRY_TIERS);
        }
        return new HttpWebhookDispatcher.DispatchResult(outcome, httpStatus, latencyMs, snippet, errorMessage);
    }

    private HttpWebhookDispatcher.DispatchResult markDead(
            DeliveryJob job,
            int attemptNumber,
            AttemptOutcome outcome,
            Integer httpStatus,
            long latencyMs,
            String snippet,
            String errorMessage,
            Instant now
    ) {
        workerRepository.recordAttempt(
                job.deliveryId(), job.endpointId(), attemptNumber,
                outcome, httpStatus, latencyMs, snippet, errorMessage, now
        );
        workerMetrics.recordAttempt(outcome, httpStatus, latencyMs, e2eMs(job, now));
        workerRepository.updateDeliveryStatus(
                job.deliveryId(), DeliveryStatus.DEAD, attemptNumber,
                null, httpStatus, errorMessage, now
        );
        publishToTopic(WebhookTopics.DELIVERIES_DLT, job.endpointId().toString(), serializeJob(job));
        workerMetrics.recordDlt(outcome.name().toLowerCase());
        publishUpdate(job, DeliveryStatus.DEAD, outcome, httpStatus, attemptNumber, latencyMs, errorMessage, now);
        return new HttpWebhookDispatcher.DispatchResult(outcome, httpStatus, latencyMs, snippet, errorMessage);
    }

    private long e2eMs(DeliveryJob job, Instant now) {
        if (job.createdAt() == null) {
            return -1L;
        }
        return Math.max(0L, Duration.between(job.createdAt(), now).toMillis());
    }

    private void publishUpdate(
            DeliveryJob job,
            DeliveryStatus status,
            AttemptOutcome outcome,
            Integer httpStatus,
            int attemptNumber,
            long latencyMs,
            String errorMessage,
            Instant timestamp
    ) {
        eventPublisher.publish(new DeliveryEventUpdate(
                job.applicationId(),
                job.deliveryId(),
                job.eventId(),
                job.endpointId(),
                status,
                outcome,
                httpStatus,
                attemptNumber,
                latencyMs,
                errorMessage,
                timestamp
        ));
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
