package dev.hooklane.api.security;

import dev.hooklane.api.config.ApiProperties;
import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.repository.ApplicationRepository;
import dev.hooklane.common.security.ApiKeyHasher;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ApiKeyAuthServiceTest {

    @Mock
    private ApplicationRepository applicationRepository;
    @Mock
    private StringRedisTemplate redisTemplate;
    @Mock
    private ValueOperations<String, String> valueOps;

    private ApiKeyAuthService authService;

    @BeforeEach
    void setUp() {
        ApiProperties props = new ApiProperties(false, 200, 100, 7, 300, 12, 1);
        authService = new ApiKeyAuthService(applicationRepository, redisTemplate, props);
    }

    @Test
    void returnsCachedApplicationIdWithoutHittingDatabase() {
        String key = ApiKeyHasher.generateApiKey();
        String hash = ApiKeyHasher.sha256Hex(key);
        UUID appId = UUID.randomUUID();

        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("hooklane:apikey:" + hash)).thenReturn(appId.toString());

        assertThat(authService.authenticate(key)).contains(appId);
        verify(applicationRepository, never()).findByApiKeyHash(anyString());
    }

    @Test
    void fallsBackToDatabaseOnCacheMissOrRedisOutageAndPopulatesCache() {
        String key = ApiKeyHasher.generateApiKey();
        String hash = ApiKeyHasher.sha256Hex(key);
        UUID appId = UUID.randomUUID();

        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get("hooklane:apikey:" + hash)).thenReturn(null);
        when(applicationRepository.findByApiKeyHash(hash))
                .thenReturn(Optional.of(new ApplicationRecord(appId, "demo", hash, ApiKeyHasher.prefixOf(key), Instant.now())));

        assertThat(authService.authenticate(key)).contains(appId);
        verify(valueOps).set(eq("hooklane:apikey:" + hash), eq(appId.toString()), eq(Duration.ofSeconds(300)));

        // Blank key -> empty
        assertThat(authService.authenticate("   ")).isEmpty();
    }

    @Test
    void degradesGracefullyWhenRedisThrows() {
        String key = ApiKeyHasher.generateApiKey();
        String hash = ApiKeyHasher.sha256Hex(key);
        UUID appId = UUID.randomUUID();

        when(redisTemplate.opsForValue()).thenThrow(new RuntimeException("redis down"));
        when(applicationRepository.findByApiKeyHash(hash))
                .thenReturn(Optional.of(new ApplicationRecord(appId, "demo", hash, ApiKeyHasher.prefixOf(key), Instant.now())));

        assertThat(authService.authenticate(key)).contains(appId);
    }
}
