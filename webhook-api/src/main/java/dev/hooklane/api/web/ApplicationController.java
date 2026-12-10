package dev.hooklane.api.web;

import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.security.ApiKeyAuthFilter;
import dev.hooklane.api.service.ApplicationService;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.NoSuchElementException;
import java.util.UUID;

@RestController
@RequestMapping("/api/v1/applications")
public class ApplicationController {

    public record CreateApplicationRequest(@NotBlank String name) {
    }

    public record CreateApplicationResponse(
            UUID id,
            String name,
            String apiKey,
            String apiKeyPrefix,
            Instant createdAt
    ) {
    }

    public record ApplicationResponse(
            UUID id,
            String name,
            String apiKeyPrefix,
            Instant createdAt
    ) {
    }

    private final ApplicationService applicationService;

    public ApplicationController(ApplicationService applicationService) {
        this.applicationService = applicationService;
    }

    @PostMapping
    public ResponseEntity<CreateApplicationResponse> create(@Valid @RequestBody CreateApplicationRequest request) {
        ApplicationService.CreatedApplication created = applicationService.create(request.name());
        ApplicationRecord app = created.application();
        return ResponseEntity.status(HttpStatus.CREATED).body(new CreateApplicationResponse(
                app.id(), app.name(), created.rawApiKey(), app.apiKeyPrefix(), app.createdAt()
        ));
    }

    @GetMapping("/me")
    public ApplicationResponse me(HttpServletRequest request) {
        UUID appId = (UUID) request.getAttribute(ApiKeyAuthFilter.ATTR_APPLICATION_ID);
        ApplicationRecord app = applicationService.findById(appId)
                .orElseThrow(() -> new NoSuchElementException("Application not found"));
        return new ApplicationResponse(app.id(), app.name(), app.apiKeyPrefix(), app.createdAt());
    }
}
