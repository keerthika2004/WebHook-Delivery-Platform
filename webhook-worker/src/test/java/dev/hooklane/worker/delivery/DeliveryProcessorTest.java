package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.model.DeliveryStatus;
import dev.hooklane.worker.config.WorkerProperties;
import dev.hooklane.worker.domain.EndpointSnapshot;
import dev.hooklane.worker.metrics.WorkerMetrics;
import dev.hooklane.worker.repository.WorkerRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import dev.hooklane.worker.resilience.EndpointBulkhead;
import dev.hooklane.worker.resilience.RedisCircuitBreaker;
import dev.hooklane.worker.resilience.RedisTokenBucketRateLimiter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DeliveryProcessorTest {

    @Mock
    private WorkerRepository workerRepository;
    @Mock
    private HttpWebhookDispatcher dispatcher;
    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;
    @Mock
    private RedisCircuitBreaker circuitBreaker;
    @Mock
    private RedisTokenBucketRateLimiter rateLimiter;
    @Mock
    private DeliveryEventPublisher eventPublisher;

    private EndpointBulkhead bulkhead;
    private DeliveryProcessor processor;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        bulkhead = new EndpointBulkhead();
        WorkerProperties props = new WorkerProperties(2000, 5000, 200, 10, true, 1024, 10);
        processor = new DeliveryProcessor(
                workerRepository, dispatcher, kafkaTemplate, mapper,
                circuitBreaker, rateLimiter, bulkhead, props, eventPublisher,
                new WorkerMetrics(new SimpleMeterRegistry()),
                new GracefulShutdownCoordinator(null)
        );
    }

    @Test
    void marksDeliverySucceededAndResetsCircuitBreakerOn2xx() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot ep = new EndpointSnapshot(epId, appId, "https://ok.example.com", "whsec_1", null, null, true, 100, 5);
        DeliveryJob job = DeliveryJob.initial(UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L, Instant.now(), false);

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(ep));
        when(circuitBreaker.checkAndPermit(epId)).thenReturn(RedisCircuitBreaker.State.CLOSED);
        when(rateLimiter.tryConsume(epId, 100)).thenReturn(true);
        when(dispatcher.dispatch(job, ep))
                .thenReturn(new HttpWebhookDispatcher.DispatchResult(AttemptOutcome.SUCCEEDED, 200, 35L, "ok", null));

        var result = processor.process(job);

        assertThat(result.outcome()).isEqualTo(AttemptOutcome.SUCCEEDED);
        verify(circuitBreaker).recordSuccess(epId);
        verify(workerRepository).updateDeliveryStatus(eq(job.deliveryId()), eq(DeliveryStatus.SUCCEEDED), eq(1), eq(null), eq(200), eq(null), any());
        assertThat(bulkhead.availablePermits(epId)).isEqualTo(5);
    }

    @Test
    void routesRetryableFailureToRetryTopicAndRecordsCircuitFailure() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot ep = new EndpointSnapshot(epId, appId, "https://flaky.example.com", "whsec_1", null, null, true, 100, 5);
        DeliveryJob job = DeliveryJob.initial(UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L, Instant.now(), false);

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(ep));
        when(circuitBreaker.checkAndPermit(epId)).thenReturn(RedisCircuitBreaker.State.CLOSED);
        when(rateLimiter.tryConsume(epId, 100)).thenReturn(true);
        when(dispatcher.dispatch(job, ep))
                .thenReturn(new HttpWebhookDispatcher.DispatchResult(AttemptOutcome.RETRYABLE_FAILURE, 503, 120L, "err", "HTTP 503"));
        when(kafkaTemplate.send(eq(WebhookTopics.DELIVERIES_RETRY_0), eq(epId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        var result = processor.process(job);

        assertThat(result.outcome()).isEqualTo(AttemptOutcome.RETRYABLE_FAILURE);
        verify(circuitBreaker).recordFailure(epId);
        verify(workerRepository).updateDeliveryStatus(eq(job.deliveryId()), eq(DeliveryStatus.RETRYING), eq(1), any(Instant.class), eq(503), eq("HTTP 503"), any());
        verify(kafkaTemplate).send(eq(WebhookTopics.DELIVERIES_RETRY_0), eq(epId.toString()), anyString());
    }

    @Test
    void skipsHttpDispatchWhenCircuitBreakerIsOpen() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot ep = new EndpointSnapshot(epId, appId, "https://down.example.com", "whsec_1", null, null, true, 100, 5);
        DeliveryJob job = DeliveryJob.initial(UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L, Instant.now(), false);

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(ep));
        when(circuitBreaker.checkAndPermit(epId)).thenReturn(RedisCircuitBreaker.State.OPEN);
        when(kafkaTemplate.send(eq(WebhookTopics.DELIVERIES_RETRY_0), eq(epId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        var result = processor.process(job);

        assertThat(result.outcome()).isEqualTo(AttemptOutcome.CIRCUIT_OPEN);
        verify(dispatcher, never()).dispatch(any(), any());
        verify(kafkaTemplate).send(eq(WebhookTopics.DELIVERIES_RETRY_0), eq(epId.toString()), anyString());
    }

    @Test
    void movesToDltWhenAllRetryTiersExhaustedOrEndpointDisabled() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot ep = new EndpointSnapshot(epId, appId, "https://down.example.com", "whsec_1", null, null, true, 100, 5);
        DeliveryJob exhausted = new DeliveryJob(
                UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L,
                WebhookTopics.MAX_RETRY_TIERS, Instant.now(), Instant.now(), false
        );

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(ep));
        when(circuitBreaker.checkAndPermit(epId)).thenReturn(RedisCircuitBreaker.State.CLOSED);
        when(rateLimiter.tryConsume(epId, 100)).thenReturn(true);
        when(dispatcher.dispatch(exhausted, ep))
                .thenReturn(new HttpWebhookDispatcher.DispatchResult(AttemptOutcome.RETRYABLE_FAILURE, 502, 50L, null, "HTTP 502"));
        when(kafkaTemplate.send(eq(WebhookTopics.DELIVERIES_DLT), eq(epId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        processor.process(exhausted);

        verify(workerRepository).updateDeliveryStatus(eq(exhausted.deliveryId()), eq(DeliveryStatus.DEAD), eq(6), eq(null), eq(502), eq("HTTP 502"), any());
        verify(kafkaTemplate).send(eq(WebhookTopics.DELIVERIES_DLT), eq(epId.toString()), anyString());
    }

    @Test
    void routesToRetryWhenRateLimitedOrBulkheadSaturated() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot ep = new EndpointSnapshot(epId, appId, "https://busy.example.com", "whsec_1", null, null, true, 10, 1);
        DeliveryJob job = DeliveryJob.initial(UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L, Instant.now(), false);

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(ep));
        when(circuitBreaker.checkAndPermit(epId)).thenReturn(RedisCircuitBreaker.State.CLOSED);
        when(rateLimiter.tryConsume(epId, 10)).thenReturn(false);
        when(kafkaTemplate.send(eq(WebhookTopics.DELIVERIES_RETRY_0), eq(epId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        assertThat(processor.process(job).outcome()).isEqualTo(AttemptOutcome.RATE_LIMITED);
        verify(dispatcher, never()).dispatch(any(), any());

        // Now allow rate limit, saturate bulkhead
        when(rateLimiter.tryConsume(epId, 10)).thenReturn(true);
        assertThat(bulkhead.tryAcquire(epId, 1)).isTrue();
        assertThat(processor.process(job).outcome()).isEqualTo(AttemptOutcome.RATE_LIMITED);
        bulkhead.release(epId);
    }
}
