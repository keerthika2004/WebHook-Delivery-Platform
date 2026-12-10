package dev.hooklane.api.web;

import dev.hooklane.api.domain.DomainRecords.DeliveryAttemptRecord;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.repository.DeliveryAttemptRepository;
import dev.hooklane.api.repository.DeliveryRepository;
import dev.hooklane.api.security.ApiKeyAuthFilter;
import dev.hooklane.common.model.DeliveryStatus;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/deliveries")
public class DeliveryController {

    private final DeliveryRepository deliveryRepository;
    private final DeliveryAttemptRepository deliveryAttemptRepository;

    public DeliveryController(
            DeliveryRepository deliveryRepository,
            DeliveryAttemptRepository deliveryAttemptRepository
    ) {
        this.deliveryRepository = deliveryRepository;
        this.deliveryAttemptRepository = deliveryAttemptRepository;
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
}
