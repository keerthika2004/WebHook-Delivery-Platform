package dev.hooklane.api.security;

import dev.hooklane.api.config.ApiProperties;
import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.repository.ApplicationRepository;
import dev.hooklane.common.security.ApiKeyHasher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;
import java.util.UUID;

@Service
public class ApiKeyAuthService {

    private static final Logger log = LoggerFactory.getLogger(ApiKeyAuthService.class);
    private static final String CACHE_PREFIX = "hooklane:apikey:";

    private final ApplicationRepository applicationRepository;
    private final StringRedisTemplate redisTemplate;
    private final ApiProperties properties;

    public ApiKeyAuthService(
            ApplicationRepository applicationRepository,
            StringRedisTemplate redisTemplate,
            ApiProperties properties
    ) {
        this.applicationRepository = applicationRepository;
        this.redisTemplate = redisTemplate;
        this.properties = properties;
    }

    public Optional<UUID> authenticate(String rawApiKey) {
        if (rawApiKey == null || rawApiKey.isBlank()) {
            return Optional.empty();
        }
        String hash = ApiKeyHasher.sha256Hex(rawApiKey.trim());
        String cacheKey = CACHE_PREFIX + hash;

        try {
            String cachedAppId = redisTemplate.opsForValue().get(cacheKey);
            if (cachedAppId != null && !cachedAppId.isBlank()) {
                return Optional.of(UUID.fromString(cachedAppId));
            }
        } catch (Exception ex) {
            log.warn("Redis unavailable during API key cache read; falling back to PostgreSQL: {}", ex.getMessage());
        }

        Optional<ApplicationRecord> app = applicationRepository.findByApiKeyHash(hash);
        app.ifPresent(record -> {
            try {
                redisTemplate.opsForValue().set(
                        cacheKey,
                        record.id().toString(),
                        Duration.ofSeconds(properties.apiKeyCacheTtlSeconds())
                );
            } catch (Exception ex) {
                log.warn("Redis unavailable during API key cache write: {}", ex.getMessage());
            }
        });
        return app.map(ApplicationRecord::id);
    }
}
