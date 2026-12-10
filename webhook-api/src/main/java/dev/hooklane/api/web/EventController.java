package dev.hooklane.api.web;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.api.security.ApiKeyAuthFilter;
import dev.hooklane.api.service.EventIngestionService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/events")
public class EventController {

    public record IngestEventRequest(
            @NotBlank String eventType,
            String idempotencyKey,
            @NotNull JsonNode payload
    ) {
    }

    public record IngestEventResponse(
            UUID eventId,
            String eventType,
            boolean deduplicated,
            int enqueuedDeliveries,
            List<UUID> deliveryIds,
            Instant createdAt
    ) {
    }

    private final EventIngestionService eventIngestionService;
    private final ObjectMapper objectMapper;

    public EventController(EventIngestionService eventIngestionService, ObjectMapper objectMapper) {
        this.eventIngestionService = eventIngestionService;
        this.objectMapper = objectMapper;
    }

    @PostMapping
    public ResponseEntity<IngestEventResponse> ingest(
            HttpServletRequest request,
            @RequestHeader(value = "Idempotency-Key", required = false) String idempotencyHeader,
            @Valid @RequestBody IngestEventRequest body
    ) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        String idemKey = body.idempotencyKey() != null && !body.idempotencyKey().isBlank()
                ? body.idempotencyKey()
                : idempotencyHeader;
        String payloadJson = serializePayload(body.payload());
        EventIngestionService.IngestResult result = eventIngestionService.ingest(
                appId, body.eventType(), idemKey, payloadJson
        );
        List<UUID> deliveryIds = result.deliveries().stream().map(DeliveryRecord::id).toList();
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(new IngestEventResponse(
                result.event().id(),
                result.event().eventType(),
                result.deduplicated(),
                deliveryIds.size(),
                deliveryIds,
                result.event().createdAt()
        ));
    }

    @GetMapping("/{id}")
    public EventRecord getEvent(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return eventIngestionService.findEvent(appId, id)
                .orElseThrow(() -> new NoSuchElementException("Event not found: " + id));
    }

    private String serializePayload(JsonNode payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException ex) {
            throw new IllegalArgumentException("Invalid JSON payload", ex);
        }
    }
}
