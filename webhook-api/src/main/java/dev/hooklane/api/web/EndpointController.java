package dev.hooklane.api.web;

import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.security.ApiKeyAuthFilter;
import dev.hooklane.api.service.EndpointService;
import dev.hooklane.api.service.RootCauseAnalysisService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/endpoints")
public class EndpointController {

    public record CreateEndpointRequest(
            @NotBlank String url,
            String description,
            Integer rateLimitPerSec,
            Integer maxConcurrency,
            List<String> eventTypes
    ) {
    }

    public record UpdateEndpointRequest(
            String url,
            String description,
            Boolean enabled,
            Integer rateLimitPerSec,
            Integer maxConcurrency,
            List<String> eventTypes
    ) {
    }

    public record RotateSecretRequest(Integer gracePeriodHours) {
    }

    public record EndpointResponse(
            UUID id,
            String url,
            String description,
            String signingSecret,
            Instant secretRotationExpiresAt,
            boolean enabled,
            int rateLimitPerSec,
            int maxConcurrency,
            List<String> eventTypes,
            Instant createdAt,
            Instant updatedAt
    ) {
        public static EndpointResponse from(EndpointRecord ep, boolean includeSecret) {
            return new EndpointResponse(
                    ep.id(),
                    ep.url(),
                    ep.description(),
                    includeSecret ? ep.signingSecret() : null,
                    ep.secretRotationExpiresAt(),
                    ep.enabled(),
                    ep.rateLimitPerSec(),
                    ep.maxConcurrency(),
                    ep.eventTypes(),
                    ep.createdAt(),
                    ep.updatedAt()
            );
        }
    }

    private final EndpointService endpointService;
    private final RootCauseAnalysisService rcaService;

    public EndpointController(EndpointService endpointService, RootCauseAnalysisService rcaService) {
        this.endpointService = endpointService;
        this.rcaService = rcaService;
    }

    @PostMapping
    public ResponseEntity<EndpointResponse> create(
            HttpServletRequest request,
            @Valid @RequestBody CreateEndpointRequest body
    ) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        EndpointRecord created = endpointService.create(
                appId, body.url(), body.description(),
                body.rateLimitPerSec(), body.maxConcurrency(), body.eventTypes()
        );
        return ResponseEntity.status(HttpStatus.CREATED).body(EndpointResponse.from(created, true));
    }

    @GetMapping
    public List<EndpointResponse> list(HttpServletRequest request) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return endpointService.list(appId).stream().map(ep -> EndpointResponse.from(ep, false)).toList();
    }

    @GetMapping("/{id}")
    public EndpointResponse get(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return EndpointResponse.from(endpointService.get(appId, id), false);
    }

    @PatchMapping("/{id}")
    public EndpointResponse update(
            HttpServletRequest request,
            @PathVariable UUID id,
            @RequestBody UpdateEndpointRequest body
    ) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        EndpointRecord updated = endpointService.update(
                appId, id, body.url(), body.description(), body.enabled(),
                body.rateLimitPerSec(), body.maxConcurrency(), body.eventTypes()
        );
        return EndpointResponse.from(updated, false);
    }

    @PostMapping("/{id}/rotate-secret")
    public EndpointResponse rotateSecret(
            HttpServletRequest request,
            @PathVariable UUID id,
            @RequestBody(required = false) RotateSecretRequest body
    ) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        Integer graceHours = body == null ? null : body.gracePeriodHours();
        EndpointRecord rotated = endpointService.rotateSecret(appId, id, graceHours);
        return EndpointResponse.from(rotated, true);
    }

    @PostMapping("/{id}/diagnose")
    public RootCauseAnalysisService.DiagnosisResult diagnose(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        return rcaService.diagnoseEndpoint(appId, id);
    }

    @DeleteMapping("/{id}")
    public ResponseEntity<Void> delete(HttpServletRequest request, @PathVariable UUID id) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        endpointService.delete(appId, id);
        return ResponseEntity.noContent().build();
    }
}
