package dev.hooklane.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.DeliveryRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import dev.hooklane.api.repository.EndpointRepository;
import dev.hooklane.api.repository.EventRepository;
import dev.hooklane.api.repository.OutboxRepository;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.DeliveryStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.transaction.TransactionStatus;
import org.springframework.transaction.support.TransactionCallback;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DlqReplayServiceTest {

    @Mock
    private DeliveryRepository deliveryRepository;
    @Mock
    private EventRepository eventRepository;
    @Mock
    private EndpointRepository endpointRepository;
    @Mock
    private OutboxRepository outboxRepository;

    private DlqReplayService service;

    @BeforeEach
    void setUp() {
        TransactionTemplate tx = new TransactionTemplate() {
            @Override
            public <T> T execute(TransactionCallback<T> action) {
                return action.doInTransaction(mock(TransactionStatus.class));
            }
        };
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        service = new DlqReplayService(deliveryRepository, eventRepository, endpointRepository, outboxRepository, tx, mapper, new ApiMetrics(new SimpleMeterRegistry())) {
            @Override
            protected void throttleSleep(long intervalMs) {
                // Avoid real sleep in unit tests
            }
        };
    }

    @Test
    void replaysDeadDeliveryAndRejectsNonDeadDelivery() {
        UUID appId = UUID.randomUUID();
        UUID epId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID deadId = UUID.randomUUID();
        UUID okId = UUID.randomUUID();
        Instant now = Instant.now();

        DeliveryRecord dead = new DeliveryRecord(deadId, eventId, appId, epId, 1L, DeliveryStatus.DEAD, 6, null, 503, "HTTP 503", null, now, now, now);
        DeliveryRecord ok = new DeliveryRecord(okId, eventId, appId, epId, 2L, DeliveryStatus.SUCCEEDED, 1, null, 200, null, null, now, now, now);
        EventRecord event = new EventRecord(eventId, appId, "payment.succeeded", null, "{\"amount\":10}", now);

        when(deliveryRepository.findByIdAndApplicationId(deadId, appId)).thenReturn(Optional.of(dead));
        when(deliveryRepository.findByIdAndApplicationId(okId, appId)).thenReturn(Optional.of(ok));
        when(eventRepository.findByIdAndApplicationId(eventId, appId)).thenReturn(Optional.of(event));
        when(endpointRepository.nextSequence(epId)).thenReturn(3L);
        when(deliveryRepository.insert(any(), eq(eventId), eq(appId), eq(epId), eq(3L), eq(deadId), any()))
                .thenAnswer(inv -> new DeliveryRecord(inv.getArgument(0), eventId, appId, epId, 3L, DeliveryStatus.PENDING, 0, null, null, null, deadId, now, now, null));

        DeliveryRecord replayed = service.replaySingle(appId, deadId);
        assertThat(replayed.replayOfId()).isEqualTo(deadId);
        assertThat(replayed.seq()).isEqualTo(3L);
        verify(outboxRepository).insert(any(), eq(replayed.id()), eq(WebhookTopics.DELIVERIES_MAIN), eq(epId.toString()), anyString(), any());

        assertThatThrownBy(() -> service.replaySingle(appId, okId))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void replaysBulkDeadDeliveriesWithCappedRate() {
        UUID appId = UUID.randomUUID();
        UUID epId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        Instant now = Instant.now();

        DeliveryRecord d1 = new DeliveryRecord(UUID.randomUUID(), eventId, appId, epId, 1L, DeliveryStatus.DEAD, 6, null, 503, "err", null, now, now, now);
        DeliveryRecord d2 = new DeliveryRecord(UUID.randomUUID(), eventId, appId, epId, 2L, DeliveryStatus.DEAD, 6, null, 503, "err", null, now, now, now);
        EventRecord event = new EventRecord(eventId, appId, "payment.failed", null, "{}", now);

        when(deliveryRepository.findDeadDeliveriesForEndpoint(appId, epId, null, 100)).thenReturn(List.of(d1, d2));
        when(eventRepository.findByIdAndApplicationId(eventId, appId)).thenReturn(Optional.of(event));
        when(endpointRepository.nextSequence(epId)).thenReturn(10L, 11L);
        when(deliveryRepository.insert(any(), eq(eventId), eq(appId), eq(epId), anyLong(), any(), any()))
                .thenAnswer(inv -> new DeliveryRecord(inv.getArgument(0), eventId, appId, epId, inv.getArgument(4), DeliveryStatus.PENDING, 0, null, null, null, inv.getArgument(5), now, now, null));

        // Request 9999/sec -> should cap safely to MAX_REPLAY_RATE_PER_SEC (200/sec)
        DlqReplayService.BulkReplayResult result = service.replayDeadForEndpoint(appId, epId, null, 100, 9999);

        assertThat(result.replayedCount()).isEqualTo(2);
        assertThat(result.ratePerSec()).isEqualTo(DlqReplayService.MAX_REPLAY_RATE_PER_SEC);
        verify(outboxRepository, times(2)).insert(any(), any(), eq(WebhookTopics.DELIVERIES_MAIN), eq(epId.toString()), anyString(), any());
    }
}
