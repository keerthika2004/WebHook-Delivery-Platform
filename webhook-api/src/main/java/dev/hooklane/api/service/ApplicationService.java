package dev.hooklane.api.service;

import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.repository.ApplicationRepository;
import dev.hooklane.common.security.ApiKeyHasher;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class ApplicationService {

    public record CreatedApplication(ApplicationRecord application, String rawApiKey) {
    }

    private final ApplicationRepository applicationRepository;

    public ApplicationService(ApplicationRepository applicationRepository) {
        this.applicationRepository = applicationRepository;
    }

    public CreatedApplication create(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("Application name must not be blank");
        }
        String rawKey = ApiKeyHasher.generateApiKey();
        String hash = ApiKeyHasher.sha256Hex(rawKey);
        String prefix = ApiKeyHasher.prefixOf(rawKey);
        ApplicationRecord record = applicationRepository.insert(
                UUID.randomUUID(), name.trim(), hash, prefix, Instant.now()
        );
        return new CreatedApplication(record, rawKey);
    }

    public Optional<ApplicationRecord> findById(UUID id) {
        return applicationRepository.findById(id);
    }
}
