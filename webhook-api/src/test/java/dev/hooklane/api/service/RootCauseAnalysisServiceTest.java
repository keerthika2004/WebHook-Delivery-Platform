package dev.hooklane.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.hooklane.api.domain.DomainRecords.DeliveryAttemptRecord;
import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.DeliveryAttemptRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import dev.hooklane.common.model.AttemptOutcome;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RootCauseAnalysisServiceTest {

    @Mock
    private EndpointService endpointService;
    @Mock
    private DeliveryAttemptRepository attemptRepository;
    @Mock
    private StringRedisTemplate redisTemplate;
    @Mock
    private ValueOperations<String, String> valueOps;
    @Mock
    private ObjectProvider<ChatModel> chatModelProvider;
    @Mock
    private ChatModel chatModel;

    private ObjectMapper mapper;
    private RootCauseAnalysisService service;
    private UUID appId;
    private UUID epId;
    private EndpointRecord endpoint;

    @BeforeEach
    void setUp() {
        mapper = new ObjectMapper().registerModule(new JavaTimeModule());
        service = new RootCauseAnalysisService(endpointService, attemptRepository, redisTemplate, mapper, chatModelProvider, new ApiMetrics(new SimpleMeterRegistry()));
        appId = UUID.randomUUID();
        epId = UUID.randomUUID();
        endpoint = new EndpointRecord(epId, appId, "https://customer.example.com/hook", null, "whsec_1", null, null, true, 100, 10, List.of(), 0L, Instant.now(), Instant.now());
    }

    @Test
    void returnsCachedDiagnosisFromRedisWithoutCallingAi() throws Exception {
        when(endpointService.get(appId, epId)).thenReturn(endpoint);
        when(attemptRepository.findRecentFailuresByEndpointId(epId, 10))
                .thenReturn(List.of(attempt(AttemptOutcome.RETRYABLE_FAILURE, 503, "HTTP 503")));
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        RootCauseAnalysisService.DiagnosisResult cached = new RootCauseAnalysisService.DiagnosisResult(
                epId, "Cached summary", "Cached cause", "Cached fix", "SPRING_AI", false, 1
        );
        when(valueOps.get(anyString())).thenReturn(mapper.writeValueAsString(cached));

        var result = service.diagnoseEndpoint(appId, epId);

        assertThat(result.cached()).isTrue();
        assertThat(result.summary()).isEqualTo("Cached summary");
        verify(chatModelProvider, never()).getIfAvailable();
    }

    @Test
    void usesSpringAiWhenAvailableAndCachesResult() {
        when(endpointService.get(appId, epId)).thenReturn(endpoint);
        when(attemptRepository.findRecentFailuresByEndpointId(epId, 10))
                .thenReturn(List.of(attempt(AttemptOutcome.RETRYABLE_FAILURE, 500, "HTTP 500")));
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenReturn(null);
        when(chatModelProvider.getIfAvailable()).thenReturn(chatModel);
        when(chatModel.call(anyString())).thenReturn("Customer backend threw 500 due to DB outage. Replay once resolved.");

        var result = service.diagnoseEndpoint(appId, epId);

        assertThat(result.source()).isEqualTo("SPRING_AI");
        assertThat(result.cached()).isFalse();
        assertThat(result.summary()).contains("DB outage");
        verify(valueOps).set(anyString(), anyString(), any(Duration.class));
    }

    @Test
    void fallsBackToRuleBasedEngineAcrossFailureTypesWhenAiFailsOrDisabled() {
        when(endpointService.get(appId, epId)).thenReturn(endpoint);
        when(redisTemplate.opsForValue()).thenReturn(valueOps);
        when(valueOps.get(anyString())).thenReturn(null);
        when(chatModelProvider.getIfAvailable()).thenReturn(chatModel);
        when(chatModel.call(anyString())).thenThrow(new RuntimeException("AI provider down"));

        when(attemptRepository.findRecentFailuresByEndpointId(epId, 10))
                .thenReturn(List.of(attempt(AttemptOutcome.PERMANENT_FAILURE, 401, "HTTP 401")));
        var r401 = service.diagnoseEndpoint(appId, epId);
        assertThat(r401.source()).isEqualTo("RULE_BASED");
        assertThat(r401.likelyRootCause()).contains("HMAC");

        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.RETRYABLE_FAILURE, null, "SSLHandshakeException: PKIX"))).summary())
                .contains("TLS/SSL");
        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.RETRYABLE_FAILURE, null, "SocketTimeoutException: read timed out"))).summary())
                .contains("timeout");
        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.RETRYABLE_FAILURE, 429, "HTTP 429"))).summary())
                .contains("rate-limiting");
        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.SSRF_BLOCKED, null, "Blocked IP"))).summary())
                .contains("SSRF");
        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.CIRCUIT_OPEN, null, "OPEN"))).summary())
                .contains("Circuit breaker");
        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.PERMANENT_FAILURE, 404, "HTTP 404"))).summary())
                .contains("404");
        assertThat(service.runRuleBasedFallback(endpoint, List.of(attempt(AttemptOutcome.RETRYABLE_FAILURE, 503, "HTTP 503"))).summary())
                .contains("503");
    }

    private DeliveryAttemptRecord attempt(AttemptOutcome outcome, Integer status, String error) {
        return new DeliveryAttemptRecord(
                UUID.randomUUID(), UUID.randomUUID(), epId, 1, outcome, status, 45L, "", error, Instant.now()
        );
    }
}
