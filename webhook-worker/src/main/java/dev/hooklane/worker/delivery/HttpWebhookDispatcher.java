package dev.hooklane.worker.delivery;

import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryJob;
import dev.hooklane.common.security.UrlSafetyValidator;
import dev.hooklane.common.security.WebhookSigner;
import dev.hooklane.worker.config.WorkerProperties;
import dev.hooklane.worker.domain.EndpointSnapshot;
import org.apache.hc.client5.http.classic.methods.HttpPost;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.core5.http.ContentType;
import org.apache.hc.core5.http.HttpEntity;
import org.apache.hc.core5.http.io.entity.EntityUtils;
import org.apache.hc.core5.http.io.entity.StringEntity;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

@Component
public class HttpWebhookDispatcher {

    public record DispatchResult(
            AttemptOutcome outcome,
            Integer httpStatus,
            long latencyMs,
            String responseBodySnippet,
            String errorMessage
    ) {
    }

    private final CloseableHttpClient httpClient;
    private final UrlSafetyValidator urlSafetyValidator;
    private final WorkerProperties properties;

    public HttpWebhookDispatcher(
            CloseableHttpClient httpClient,
            UrlSafetyValidator urlSafetyValidator,
            WorkerProperties properties
    ) {
        this.httpClient = httpClient;
        this.urlSafetyValidator = urlSafetyValidator;
        this.properties = properties;
    }

    public DispatchResult dispatch(DeliveryJob job, EndpointSnapshot endpoint) {
        long startNanos = System.nanoTime();
        UrlSafetyValidator.ValidationResult safety = urlSafetyValidator.validate(endpoint.url());
        if (!safety.valid()) {
            return new DispatchResult(
                    AttemptOutcome.SSRF_BLOCKED,
                    null,
                    elapsedMs(startNanos),
                    null,
                    safety.reason()
            );
        }

        Instant now = Instant.now();
        long timestamp = now.getEpochSecond();
        List<String> secrets = endpoint.activeSigningSecrets(now);
        String signature = WebhookSigner.signWithSecrets(
                job.deliveryId().toString(), timestamp, job.payload(), secrets
        );

        HttpPost post = new HttpPost(endpoint.url());
        post.setHeader("Content-Type", "application/json");
        post.setHeader("User-Agent", "Hooklane-Webhook/1.0");
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_ID, job.deliveryId().toString());
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_TIMESTAMP, String.valueOf(timestamp));
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_SIGNATURE, signature);
        post.setHeader(WebhookSigner.HEADER_WEBHOOK_SEQUENCE, String.valueOf(job.sequence()));
        post.setEntity(new StringEntity(job.payload(), ContentType.APPLICATION_JSON));

        try {
            return httpClient.execute(post, response -> {
                int code = response.getCode();
                long latencyMs = elapsedMs(startNanos);
                String snippet = readSnippet(response.getEntity(), properties.responseSnippetMaxBytes());
                AttemptOutcome outcome = classifyHttpStatus(code);
                String errorMsg = outcome == AttemptOutcome.SUCCEEDED ? null : "HTTP " + code;
                return new DispatchResult(outcome, code, latencyMs, snippet, errorMsg);
            });
        } catch (IOException ex) {
            return new DispatchResult(
                    AttemptOutcome.RETRYABLE_FAILURE,
                    null,
                    elapsedMs(startNanos),
                    null,
                    ex.getClass().getSimpleName() + ": " + ex.getMessage()
            );
        }
    }

    public static AttemptOutcome classifyHttpStatus(int statusCode) {
        if (statusCode >= 200 && statusCode < 300) {
            return AttemptOutcome.SUCCEEDED;
        }
        if (statusCode == 408 || statusCode == 429 || statusCode >= 500) {
            return AttemptOutcome.RETRYABLE_FAILURE;
        }
        return AttemptOutcome.PERMANENT_FAILURE;
    }

    private String readSnippet(HttpEntity entity, int maxBytes) {
        if (entity == null) {
            return null;
        }
        try {
            String full = EntityUtils.toString(entity, StandardCharsets.UTF_8);
            if (full == null) {
                return null;
            }
            return full.length() <= maxBytes ? full : full.substring(0, maxBytes);
        } catch (Exception ex) {
            return null;
        }
    }

    private long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000L;
    }
}
