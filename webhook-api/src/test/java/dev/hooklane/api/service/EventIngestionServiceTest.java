package dev.hooklane.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.api.metrics.ApiMetrics;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import dev.hooklane.api.repository.DeliveryRepository;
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
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EventIngestionServiceTest {

    @Mock
    private EventRepository eventRepository;
    @Mock
    private EndpointRepository endpointRepository;
    @Mock
    private DeliveryRepository deliveryRepository;
    @Mock
    private OutboxRepository outboxRepository;

    private EventIngestionService service;

    @BeforeEach
    void setUp() {
        ObjectMapper mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        service = new EventIngestionService(eventRepository, endpointRepository, deliveryRepository, outboxRepository, mapper, new ApiMetrics(new SimpleMeterRegistry()));
    }

    @Test
    void ingestsEventAndCreatesDeliveriesAndOutboxRowsForMatchingEndpointsOnly() {
        UUID appId = UUID.randomUUID();
        UUID epMatch = UUID.randomUUID();
        UUID epOther = UUID.randomUUID();
        Instant now = Instant.now();

        when(eventRepository.findByApplicationIdAndIdempotencyKey(appId, "idem-1")).thenReturn(Optional.empty());
        when(eventRepository.insert(any(), eq(appId), eq("payment.succeeded"), eq("idem-1"), eq("{\"ok\":true}"), any()))
                .thenAnswer(inv -> new EventRecord(inv.getArgument(0), appId, "payment.succeeded", "idem-1", "{\"ok\":true}", now));

        EndpointRecord matching = new EndpointRecord(
                epMatch, appId, "https://a.example.com/hook", null, "whsec_1", null, null,
                true, 100, 10, List.of("payment.succeeded"), 0L, now, now
        );
        EndpointRecord nonMatching = new EndpointRecord(
                epOther, appId, "https://b.example.com/hook", null, "whsec_2", null, null,
                true, 100, 10, List.of("order.created"), 0L, now, now
        );
        when(endpointRepository.findEnabledByApplicationId(appId)).thenReturn(List.of(matching, nonMatching));
        when(endpointRepository.nextSequence(epMatch)).thenReturn(1L);
        when(deliveryRepository.insert(any(), any(), eq(appId), eq(epMatch), eq(1L), eq(null), any()))
                .thenAnswer(inv -> new DeliveryRecord(
                        inv.getArgument(0), inv.getArgument(1), appId, epMatch, 1L,
                        DeliveryStatus.PENDING, 0, null, null, null, null, now, now, null
                ));

        EventIngestionService.IngestResult result = service.ingest(appId, "payment.succeeded", "idem-1", "{\"ok\":true}");

        assertThat(result.deduplicated()).isFalse();
        assertThat(result.deliveries()).hasSize(1);
        assertThat(result.deliveries().getFirst().endpointId()).isEqualTo(epMatch);
        verify(outboxRepository).insert(
                any(UUID.class), eq(result.deliveries().getFirst().id()),
                eq(WebhookTopics.DELIVERIES_MAIN), eq(epMatch.toString()), anyString(), any(Instant.class)
        );
    }

    @Test
    void deduplicatesEventWhenIdempotencyKeyAlreadyExists() {
        UUID appId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        Instant now = Instant.now();
        EventRecord existing = new EventRecord(eventId, appId, "payment.succeeded", "idem-dup", "{}", now);
        DeliveryRecord del = new DeliveryRecord(
                UUID.randomUUID(), eventId, appId, UUID.randomUUID(), 1L,
                DeliveryStatus.SUCCEEDED, 1, null, 200, null, null, now, now, now
        );

        when(eventRepository.findByApplicationIdAndIdempotencyKey(appId, "idem-dup")).thenReturn(Optional.of(existing));
        when(deliveryRepository.findByEventId(eventId)).thenReturn(List.of(del));

        EventIngestionService.IngestResult result = service.ingest(appId, "payment.succeeded", "idem-dup", "{}");

        assertThat(result.deduplicated()).isTrue();
        assertThat(result.deliveries()).containsExactly(del);
        verify(eventRepository, never()).insert(any(), any(), any(), any(), any(), any());
        verify(outboxRepository, never()).insert(any(), any(), any(), any(), any(), any());
    }

    @Test
    void rejectsBlankEventTypeOrPayload() {
        UUID appId = UUID.randomUUID();
        assertThatThrownBy(() -> service.ingest(appId, " ", null, "{}")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> service.ingest(appId, "order.paid", null, " ")).isInstanceOf(IllegalArgumentException.class);
    }
}
