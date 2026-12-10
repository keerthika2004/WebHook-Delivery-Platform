package dev.hooklane.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.api.domain.DomainRecords.DeliveryAttemptRecord;
import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.metrics.ApiMetrics;
import dev.hooklane.api.repository.DeliveryAttemptRepository;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.security.ApiKeyHasher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.ai.chat.model.ChatModel;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Root-Cause Analysis (RCA) for failing webhook endpoints powered by Spring AI,
 * backed by a Redis TTL cache and a deterministic rule-based Java fallback.
 */
@Service
public class RootCauseAnalysisService {

    private static final Logger log = LoggerFactory.getLogger(RootCauseAnalysisService.class);
    private static final String CACHE_PREFIX = "hooklane:rca:";
    private static final Duration CACHE_TTL = Duration.ofMinutes(10);
    private static final long AI_TIMEOUT_SECONDS = 4L;

    public record DiagnosisResult(
            UUID endpointId,
            String summary,
            String likelyRootCause,
            String recommendedAction,
            String source,
            boolean cached,
            int analyzedFailures
    ) {
    }

    private final EndpointService endpointService;
    private final DeliveryAttemptRepository attemptRepository;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final ObjectProvider<ChatModel> chatModelProvider;
    private final ApiMetrics apiMetrics;

    public RootCauseAnalysisService(
            EndpointService endpointService,
            DeliveryAttemptRepository attemptRepository,
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            ObjectProvider<ChatModel> chatModelProvider,
            ApiMetrics apiMetrics
    ) {
        this.endpointService = endpointService;
        this.attemptRepository = attemptRepository;
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.chatModelProvider = chatModelProvider;
        this.apiMetrics = apiMetrics;
    }

    public DiagnosisResult diagnoseEndpoint(UUID applicationId, UUID endpointId) {
        EndpointRecord endpoint = endpointService.get(applicationId, endpointId);
        List<DeliveryAttemptRecord> failures = attemptRepository.findRecentFailuresByEndpointId(endpointId, 10);

        if (failures.isEmpty()) {
            return new DiagnosisResult(
                    endpointId,
                    "No recent delivery failures found for this endpoint.",
                    "Endpoint is currently healthy.",
                    "No action needed.",
                    "RULE_BASED",
                    false,
                    0
            );
        }

        String cacheKey = buildCacheKey(endpointId, failures);
        DiagnosisResult cached = readFromCache(cacheKey);
        if (cached != null) {
            apiMetrics.recordRcaDiagnosis(cached.source(), true);
            return new DiagnosisResult(
                    cached.endpointId(),
                    cached.summary(),
                    cached.likelyRootCause(),
                    cached.recommendedAction(),
                    cached.source(),
                    true,
                    cached.analyzedFailures()
            );
        }

        DiagnosisResult result = trySpringAiDiagnosis(endpoint, failures);
        if (result == null) {
            result = runRuleBasedFallback(endpoint, failures);
        }

        writeToCache(cacheKey, result);
        apiMetrics.recordRcaDiagnosis(result.source(), false);
        return result;
    }

    private DiagnosisResult trySpringAiDiagnosis(EndpointRecord endpoint, List<DeliveryAttemptRecord> failures) {
        ChatModel chatModel = chatModelProvider.getIfAvailable();
        if (chatModel == null) {
            return null;
        }
        String prompt = buildPrompt(endpoint, failures);
        try {
            String aiText = CompletableFuture.supplyAsync(() -> chatModel.call(prompt))
                    .get(AI_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            if (aiText == null || aiText.isBlank()) {
                return null;
            }
            return new DiagnosisResult(
                    endpoint.id(),
                    aiText.trim(),
                    "AI-synthesized root cause from recent webhook attempts",
                    "Follow remediation guidance above and replay DEAD deliveries once resolved.",
                    "SPRING_AI",
                    false,
                    failures.size()
            );
        } catch (Exception ex) {
            log.warn("Spring AI diagnosis unavailable or timed out for endpoint {}; using rule-based fallback: {}",
                    endpoint.id(), ex.getMessage());
            return null;
        }
    }

    DiagnosisResult runRuleBasedFallback(EndpointRecord endpoint, List<DeliveryAttemptRecord> failures) {
        DeliveryAttemptRecord latest = failures.getFirst();
        Integer status = latest.httpStatus();
        String err = latest.errorMessage() == null ? "" : latest.errorMessage().toLowerCase(Locale.ROOT);
        AttemptOutcome outcome = latest.outcome();

        if (outcome == AttemptOutcome.SSRF_BLOCKED) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Delivery blocked by Hooklane SSRF protection.",
                    "Destination URL resolved to a private, loopback, or cloud metadata IP address.",
                    "Update endpoint URL to a publicly reachable HTTPS host.",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (outcome == AttemptOutcome.CIRCUIT_OPEN) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Circuit breaker is currently OPEN for this endpoint.",
                    "Repeated consecutive failures triggered shared Redis circuit isolation.",
                    "Fix the upstream server error; Hooklane will automatically send a HALF_OPEN probe after cooldown.",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (status != null && (status == 401 || status == 403)) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Customer endpoint rejected webhook with HTTP " + status + ".",
                    "Authentication failure or HMAC webhook-signature secret mismatch.",
                    "Verify the customer is validating webhook-signature using the current signing secret (or rotate secret with a grace window).",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (status != null && (status == 404 || status == 410)) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Customer endpoint returned HTTP " + status + " (Not Found / Gone).",
                    "Webhook target path does not exist on the receiver server.",
                    "Confirm the endpoint URL path with the customer and update or disable the endpoint.",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (status != null && status == 429) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Customer endpoint is rate-limiting Hooklane (HTTP 429).",
                    "Incoming webhook volume exceeds the receiver's request quota.",
                    "Lower endpoint rateLimitPerSec in Hooklane and replay any DEAD deliveries at a throttled rate.",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (err.contains("ssl") || err.contains("tls") || err.contains("certificate") || err.contains("pkix")) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "TLS/SSL handshake failed when connecting to customer endpoint.",
                    "Expired, self-signed, or misconfigured SSL certificate on the customer's host.",
                    "Renew or fix the TLS certificate chain on the customer server, then replay failed deliveries.",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (err.contains("timeout") || err.contains("connect") || err.contains("unknownhost")) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Network connection or read timeout reaching customer endpoint.",
                    "Customer server is unreachable, hanging beyond Hooklane's strict timeout, or failing DNS lookup.",
                    "Verify DNS, firewall allowlists, and receiver response time (< 5s), then replay DEAD messages.",
                    "RULE_BASED", false, failures.size()
            );
        }
        if (status != null && status >= 500) {
            return new DiagnosisResult(
                    endpoint.id(),
                    "Customer endpoint returned server error HTTP " + status + ".",
                    "Upstream application crash, gateway timeout, or temporary service outage.",
                    "Hooklane retries automatically with exponential backoff; replay DEAD deliveries once customer confirms recovery.",
                    "RULE_BASED", false, failures.size()
            );
        }
        return new DiagnosisResult(
                endpoint.id(),
                "Recent webhook deliveries failed (" + outcome + ").",
                latest.errorMessage() != null ? latest.errorMessage() : "Unclassified webhook delivery failure.",
                "Inspect individual delivery attempts and customer server logs for full details.",
                "RULE_BASED", false, failures.size()
        );
    }

    private String buildPrompt(EndpointRecord endpoint, List<DeliveryAttemptRecord> failures) {
        String samples = failures.stream()
                .limit(5)
                .map(f -> String.format("attempt=%d outcome=%s status=%s latencyMs=%d error=%s body=%s",
                        f.attemptNumber(), f.outcome(), f.httpStatus(), f.latencyMs(),
                        f.errorMessage(), f.responseBodySnippet()))
                .collect(Collectors.joining("\n"));
        return "You are an SRE diagnosing failing HTTP webhook deliveries. "
                + "Give a concise 2-sentence plain-English root cause and fix for endpoint "
                + endpoint.url() + " based on these recent failures:\n" + samples;
    }

    private String buildCacheKey(UUID endpointId, List<DeliveryAttemptRecord> failures) {
        String signature = failures.stream()
                .limit(5)
                .map(f -> f.outcome() + ":" + f.httpStatus() + ":" + f.errorMessage())
                .collect(Collectors.joining("|"));
        return CACHE_PREFIX + endpointId + ":" + ApiKeyHasher.sha256Hex(signature).substring(0, 16);
    }

    private DiagnosisResult readFromCache(String cacheKey) {
        try {
            String raw = redisTemplate.opsForValue().get(cacheKey);
            if (raw != null && !raw.isBlank()) {
                return objectMapper.readValue(raw, DiagnosisResult.class);
            }
        } catch (Exception ex) {
            log.warn("Redis unavailable reading RCA cache: {}", ex.getMessage());
        }
        return null;
    }

    private void writeToCache(String cacheKey, DiagnosisResult result) {
        try {
            redisTemplate.opsForValue().set(cacheKey, objectMapper.writeValueAsString(result), CACHE_TTL);
        } catch (Exception ex) {
            log.warn("Redis unavailable writing RCA cache: {}", ex.getMessage());
        }
    }
}
