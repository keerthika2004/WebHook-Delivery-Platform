package dev.hooklane.api.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "hooklane.api")
public record ApiProperties(
        boolean allowPrivateWebhookUrls,
        long outboxPollIntervalMs,
        int outboxBatchSize,
        int outboxRetentionDays,
        long apiKeyCacheTtlSeconds,
        int kafkaPartitions,
        int kafkaReplicas
) {
    public ApiProperties {
        if (outboxPollIntervalMs <= 0) {
            outboxPollIntervalMs = 200L;
        }
        if (outboxBatchSize <= 0) {
            outboxBatchSize = 100;
        }
        if (outboxRetentionDays <= 0) {
            outboxRetentionDays = 7;
        }
        if (apiKeyCacheTtlSeconds <= 0) {
            apiKeyCacheTtlSeconds = 300L;
        }
        if (kafkaPartitions <= 0) {
            kafkaPartitions = 12;
        }
        if (kafkaReplicas <= 0) {
            kafkaReplicas = 1;
        }
    }
}
