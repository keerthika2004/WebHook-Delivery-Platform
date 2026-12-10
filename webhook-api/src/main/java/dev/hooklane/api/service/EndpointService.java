package dev.hooklane.api.service;

import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.repository.EndpointRepository;
import dev.hooklane.common.security.ApiKeyHasher;
import dev.hooklane.common.security.UrlSafetyValidator;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@Service
public class EndpointService {

    public static final int DEFAULT_ROTATION_GRACE_HOURS = 24;
    public static final int MAX_ROTATION_GRACE_HOURS = 168;

    private final EndpointRepository endpointRepository;
    private final UrlSafetyValidator urlSafetyValidator;

    public EndpointService(EndpointRepository endpointRepository, UrlSafetyValidator urlSafetyValidator) {
        this.endpointRepository = endpointRepository;
        this.urlSafetyValidator = urlSafetyValidator;
    }

    public EndpointRecord create(
            UUID applicationId,
            String url,
            String description,
            Integer rateLimitPerSec,
            Integer maxConcurrency,
            List<String> eventTypes
    ) {
        validateUrl(url);
        int safeRate = rateLimitPerSec == null || rateLimitPerSec <= 0 ? 100 : rateLimitPerSec;
        int safeConc = maxConcurrency == null || maxConcurrency <= 0 ? 10 : maxConcurrency;
        String signingSecret = ApiKeyHasher.generateSigningSecret();
        return endpointRepository.insert(
                UUID.randomUUID(),
                applicationId,
                url.trim(),
                description,
                signingSecret,
                safeRate,
                safeConc,
                eventTypes == null ? List.of() : eventTypes,
                Instant.now()
        );
    }

    public List<EndpointRecord> list(UUID applicationId) {
        return endpointRepository.findByApplicationId(applicationId);
    }

    public EndpointRecord get(UUID applicationId, UUID endpointId) {
        return endpointRepository.findByIdAndApplicationId(endpointId, applicationId)
                .orElseThrow(() -> new NoSuchElementException("Endpoint not found: " + endpointId));
    }

    public EndpointRecord update(
            UUID applicationId,
            UUID endpointId,
            String url,
            String description,
            Boolean enabled,
            Integer rateLimitPerSec,
            Integer maxConcurrency,
            List<String> eventTypes
    ) {
        if (url != null) {
            validateUrl(url);
        }
        int updated = endpointRepository.updateEndpoint(
                endpointId, applicationId, url, description, enabled,
                rateLimitPerSec, maxConcurrency, eventTypes, Instant.now()
        );
        if (updated == 0) {
            throw new NoSuchElementException("Endpoint not found: " + endpointId);
        }
        return get(applicationId, endpointId);
    }

    /**
     * Zero-downtime HMAC secret rotation: generates a fresh secret and keeps the previous secret active
     * during the grace window so workers emit dual signatures ({@code v1,<new> v1,<old>}) until expiry.
     */
    public EndpointRecord rotateSecret(UUID applicationId, UUID endpointId, Integer gracePeriodHours) {
        int hours = gracePeriodHours == null || gracePeriodHours <= 0
                ? DEFAULT_ROTATION_GRACE_HOURS
                : Math.min(gracePeriodHours, MAX_ROTATION_GRACE_HOURS);
        Instant now = Instant.now();
        Instant expiresAt = now.plus(hours, ChronoUnit.HOURS);
        String newSecret = ApiKeyHasher.generateSigningSecret();

        int updated = endpointRepository.rotateSecret(endpointId, applicationId, newSecret, expiresAt, now);
        if (updated == 0) {
            throw new NoSuchElementException("Endpoint not found: " + endpointId);
        }
        return get(applicationId, endpointId);
    }

    public void delete(UUID applicationId, UUID endpointId) {
        int deleted = endpointRepository.delete(endpointId, applicationId);
        if (deleted == 0) {
            throw new NoSuchElementException("Endpoint not found: " + endpointId);
        }
    }

    private void validateUrl(String url) {
        UrlSafetyValidator.ValidationResult result = urlSafetyValidator.validate(url);
        if (!result.valid()) {
            throw new IllegalArgumentException(result.reason());
        }
    }
}
