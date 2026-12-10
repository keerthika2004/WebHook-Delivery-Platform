package dev.hooklane.api.web;

import dev.hooklane.api.domain.DomainRecords.DeliveryAttemptRecord;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.repository.DeliveryAttemptRepository;
import dev.hooklane.api.repository.DeliveryRepository;
import dev.hooklane.api.security.ApiKeyAuthFilter;
import dev.hooklane.api.service.DeliverySseService;
import dev.hooklane.api.service.DlqReplayService;
import dev.hooklane.common.model.DeliveryStatus;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/deliveries")
public class DeliveryController {

    public record BulkReplayRequest(
            @NotNull UUID endpointId,
            Instant since,
            Integer maxCount,
            Integer ratePerSec
    ) {
    }

    private final DeliveryRepository deliveryRepository;
    private final DeliveryAttemptRepository deliveryAttemptRepository;
    private final DlqReplayService dlqReplayService;
    private final DeliverySseService deliverySseService;

    public DeliveryController(
            DeliveryRepository deliveryRepository,
            DeliveryAttemptRepository deliveryAttemptRepository,
            DlqReplayService dlqReplayService,
            DeliverySseService deliverySseService
    ) {
        this.deliveryRepository = deliveryRepository;
        this.deliveryAttemptRepository = deliveryAttemptRepository;
        this.dlqReplayService = dlqReplayService;
        this.deliverySseService = deliverySseService;
    }

    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream(HttpServletRequest request) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return deliverySseService.subscribe(appId);
    }

    @GetMapping
    public List<DeliveryRecord> list(
            HttpServletRequest request,
            @RequestParam(required = false) DeliveryStatus status,
            @RequestParam(required = false) UUID endpointId,
            @RequestParam(defaultValue = "50") int limit
    ) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return deliveryRepository.findByApplicationId(appId, status, endpointId, limit);
    }

    @GetMapping("/{id}")
    public DeliveryRecord get(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return deliveryRepository.findByIdAndApplicationId(id, appId)
                .orElseThrow(() -> new NoSuchElementException("Delivery not found: " + id));
    }

    @GetMapping("/{id}/attempts")
    public List<DeliveryAttemptRecord> attempts(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        deliveryRepository.findByIdAndApplicationId(id, appId)
                .orElseThrow(() -> new NoSuchElementException("Delivery not found: " + id));
        return deliveryAttemptRepository.findByDeliveryId(id);
    }

    @PostMapping("/{id}/replay")
    public ResponseEntity<DeliveryRecord> replaySingle(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(dlqReplayService.replaySingle(appId, id));
    }

    @PostMapping("/replay-dlq")
    public ResponseEntity<DlqReplayService.BulkReplayResult> replayBulk(
            HttpServletRequest request,
            @Valid @RequestBody BulkReplayRequest body
    ) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        DlqReplayService.BulkReplayResult result = dlqReplayService.replayDeadForEndpoint(
                appId,
                body.endpointId(),
                body.since(),
                body.maxCount() == null ? 100 : body.maxCount(),
                body.ratePerSec()
        );
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(result);
    }
}
