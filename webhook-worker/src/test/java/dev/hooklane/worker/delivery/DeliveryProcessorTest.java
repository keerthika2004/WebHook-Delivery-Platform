package dev.hooklane.worker.delivery;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.model.DeliveryStatus;
import dev.hooklane.worker.domain.EndpointSnapshot;
import dev.hooklane.worker.repository.WorkerRepository;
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
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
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

    private DeliveryProcessor processor;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        processor = new DeliveryProcessor(workerRepository, dispatcher, kafkaTemplate, mapper);
    }

    @Test
    void marksDeliverySucceededOn2xxResponse() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot ep = new EndpointSnapshot(epId, appId, "https://ok.example.com", "whsec_1", null, null, true, 100, 10);
        DeliveryJob job = DeliveryJob.initial(UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L, Instant.now(), false);

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(ep));
        when(dispatcher.dispatch(job, ep))
                .thenReturn(new HttpWebhookDispatcher.DispatchResult(AttemptOutcome.SUCCEEDED, 200, 42L, "ok", null));

        var result = processor.process(job);

        assertThat(result.outcome()).isEqualTo(AttemptOutcome.SUCCEEDED);
        verify(workerRepository).recordAttempt(eq(job.deliveryId()), eq(epId), eq(1), eq(AttemptOutcome.SUCCEEDED), eq(200), eq(42L), eq("ok"), eq(null), any());
        verify(workerRepository).updateDeliveryStatus(eq(job.deliveryId()), eq(DeliveryStatus.SUCCEEDED), eq(1), eq(null), eq(200), eq(null), any());
    }

    @Test
    void marksDeliveryDeadAndSendsToDltWhenEndpointDisabled() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        EndpointSnapshot disabled = new EndpointSnapshot(epId, appId, "https://off.example.com", "whsec_1", null, null, false, 100, 10);
        DeliveryJob job = DeliveryJob.initial(UUID.randomUUID(), UUID.randomUUID(), appId, epId, "order.paid", "{}", 1L, Instant.now(), false);

        when(workerRepository.findEndpointById(epId)).thenReturn(Optional.of(disabled));
        when(kafkaTemplate.send(eq(WebhookTopics.DELIVERIES_DLT), eq(epId.toString()), anyString()))
                .thenReturn(CompletableFuture.completedFuture(null));

        var result = processor.process(job);

        assertThat(result.outcome()).isEqualTo(AttemptOutcome.PERMANENT_FAILURE);
        verify(workerRepository).updateDeliveryStatus(eq(job.deliveryId()), eq(DeliveryStatus.DEAD), eq(1), eq(null), eq(null), eq("Endpoint disabled"), any());
        verify(kafkaTemplate).send(eq(WebhookTopics.DELIVERIES_DLT), eq(epId.toString()), anyString());
    }
}
