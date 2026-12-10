package dev.hooklane.worker.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "hooklane.worker")
public record WorkerProperties(
        int connectTimeoutMs,
        int responseTimeoutMs,
        int maxTotalConnections,
        int maxConnectionsPerRoute,
        boolean allowPrivateWebhookUrls,
        int responseSnippetMaxBytes,
        int defaultMaxConcurrencyPerEndpoint
) {
    public WorkerProperties {
        if (connectTimeoutMs <= 0) {
            connectTimeoutMs = 2_000;
        }
        if (responseTimeoutMs <= 0) {
            responseTimeoutMs = 5_000;
        }
        if (maxTotalConnections <= 0) {
            maxTotalConnections = 200;
        }
        if (maxConnectionsPerRoute <= 0) {
            maxConnectionsPerRoute = 10;
        }
        if (responseSnippetMaxBytes <= 0) {
            responseSnippetMaxBytes = 1_024;
        }
        if (defaultMaxConcurrencyPerEndpoint <= 0) {
            defaultMaxConcurrencyPerEndpoint = 10;
        }
    }
}
