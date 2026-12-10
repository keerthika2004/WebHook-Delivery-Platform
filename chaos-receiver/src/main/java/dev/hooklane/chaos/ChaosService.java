package dev.hooklane.chaos;

import dev.hooklane.common.security.WebhookSigner;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

@Service
public class ChaosService {

    public record ChaosConfig(
            ChaosMode mode,
            long delayMs,
            double failureRate,
            int fixedStatusCode,
            String signingSecret,
            String secondarySigningSecret
    ) {
    }

    public record ChaosStats(
            ChaosMode mode,
            long delayMs,
            double failureRate,
            int fixedStatusCode,
            long totalReceived,
            long uniqueReceived,
            long duplicateCount,
            double duplicateRate,
            long signatureValidCount,
            long signatureInvalidCount,
            long simulatedFailures
    ) {
    }

    public record ReceiptOutcome(int statusCode, String body) {
    }

    private final AtomicReference<ChaosConfig> config = new AtomicReference<>(
            new ChaosConfig(ChaosMode.OK, 0L, 0.30, 500, null, null)
    );
    private final Set<String> seenWebhookIds = ConcurrentHashMap.newKeySet();
    private final AtomicLong totalReceived = new AtomicLong();
    private final AtomicLong uniqueReceived = new AtomicLong();
    private final AtomicLong duplicateCount = new AtomicLong();
    private final AtomicLong signatureValidCount = new AtomicLong();
    private final AtomicLong signatureInvalidCount = new AtomicLong();
    private final AtomicLong simulatedFailures = new AtomicLong();
    private final AtomicInteger flakyCounter = new AtomicInteger();

    public ChaosConfig updateConfig(ChaosConfig newConfig) {
        ChaosConfig normalized = new ChaosConfig(
                newConfig.mode() == null ? ChaosMode.OK : newConfig.mode(),
                Math.max(0L, newConfig.delayMs()),
                Math.max(0.0, Math.min(1.0, newConfig.failureRate())),
                newConfig.fixedStatusCode() <= 0 ? 500 : newConfig.fixedStatusCode(),
                newConfig.signingSecret(),
                newConfig.secondarySigningSecret()
        );
        config.set(normalized);
        return normalized;
    }

    public ChaosStats stats() {
        ChaosConfig current = config.get();
        long total = totalReceived.get();
        long dupes = duplicateCount.get();
        double dupeRate = total == 0 ? 0.0 : (double) dupes / total;
        return new ChaosStats(
                current.mode(),
                current.delayMs(),
                current.failureRate(),
                current.fixedStatusCode(),
                total,
                uniqueReceived.get(),
                dupes,
                dupeRate,
                signatureValidCount.get(),
                signatureInvalidCount.get(),
                simulatedFailures.get()
        );
    }

    public void reset() {
        seenWebhookIds.clear();
        totalReceived.set(0);
        uniqueReceived.set(0);
        duplicateCount.set(0);
        signatureValidCount.set(0);
        signatureInvalidCount.set(0);
        simulatedFailures.set(0);
        flakyCounter.set(0);
    }

    public ReceiptOutcome handleWebhook(
            String webhookId,
            String timestampHeader,
            String signatureHeader,
            String payload
    ) {
        ChaosConfig current = config.get();

        // Verify signature if a secret is configured on the receiver
        if (current.signingSecret() != null && !current.signingSecret().isBlank()) {
            boolean valid = WebhookSigner.verify(webhookId, timestampHeader, signatureHeader, payload, current.signingSecret())
                    || (current.secondarySigningSecret() != null
                    && !current.secondarySigningSecret().isBlank()
                    && WebhookSigner.verify(webhookId, timestampHeader, signatureHeader, payload, current.secondarySigningSecret()));
            if (valid) {
                signatureValidCount.incrementAndGet();
            } else {
                signatureInvalidCount.incrementAndGet();
                return new ReceiptOutcome(401, "{\"error\":\"invalid_webhook_signature\"}");
            }
        }

        // Simulate failure modes BEFORE counting as delivered
        switch (current.mode()) {
            case OK -> {
                recordDelivery(webhookId);
                return new ReceiptOutcome(200, "{\"status\":\"ok\"}");
            }
            case SLOW -> {
                sleepQuietly(current.delayMs() > 0 ? current.delayMs() : 500L);
                recordDelivery(webhookId);
                return new ReceiptOutcome(200, "{\"status\":\"slow_ok\"}");
            }
            case HANG -> {
                sleepQuietly(current.delayMs() > 0 ? current.delayMs() : 30_000L);
                simulatedFailures.incrementAndGet();
                return new ReceiptOutcome(504, "{\"error\":\"gateway_timeout_simulated\"}");
            }
            case FLAKY -> {
                flakyCounter.incrementAndGet();
                if (ThreadLocalRandom.current().nextDouble() < current.failureRate()) {
                    simulatedFailures.incrementAndGet();
                    return new ReceiptOutcome(503, "{\"error\":\"flaky_service_unavailable\"}");
                }
                recordDelivery(webhookId);
                return new ReceiptOutcome(200, "{\"status\":\"flaky_ok\"}");
            }
            case FIXED_STATUS -> {
                int status = current.fixedStatusCode();
                if (status >= 200 && status < 300) {
                    recordDelivery(webhookId);
                } else {
                    simulatedFailures.incrementAndGet();
                }
                return new ReceiptOutcome(status, "{\"status\":" + status + "}");
            }
        }
        return new ReceiptOutcome(200, "{\"status\":\"ok\"}");
    }

    private void recordDelivery(String webhookId) {
        totalReceived.incrementAndGet();
        if (webhookId != null && !webhookId.isBlank()) {
            if (seenWebhookIds.add(webhookId)) {
                uniqueReceived.incrementAndGet();
            } else {
                duplicateCount.incrementAndGet();
            }
        } else {
            uniqueReceived.incrementAndGet();
        }
    }

    private void sleepQuietly(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }
}
