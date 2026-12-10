package dev.hooklane.common.kafka;

import java.time.Duration;
import java.util.List;

/**
 * Canonical Kafka topics, retry backoff schedule, and Redis channel names for Hooklane.
 */
public final class WebhookTopics {

    public static final String DELIVERIES_MAIN = "webhook.deliveries";
    public static final String DELIVERIES_RETRY_0 = "webhook.deliveries.retry-0";
    public static final String DELIVERIES_RETRY_1 = "webhook.deliveries.retry-1";
    public static final String DELIVERIES_RETRY_2 = "webhook.deliveries.retry-2";
    public static final String DELIVERIES_RETRY_3 = "webhook.deliveries.retry-3";
    public static final String DELIVERIES_RETRY_4 = "webhook.deliveries.retry-4";
    public static final String DELIVERIES_DLT = "webhook.deliveries.dlt";

    public static final int DEFAULT_PARTITIONS = 12;

    public static final String REDIS_SSE_CHANNEL_PREFIX = "hooklane:sse:app:";

    public static final List<String> RETRY_TOPICS = List.of(
            DELIVERIES_RETRY_0,
            DELIVERIES_RETRY_1,
            DELIVERIES_RETRY_2,
            DELIVERIES_RETRY_3,
            DELIVERIES_RETRY_4
    );

    /**
     * Exponential backoff schedule: 5s, 15s, 45s, 2m15s, 6m45s.
     */
    public static final List<Duration> RETRY_DELAYS = List.of(
            Duration.ofSeconds(5),
            Duration.ofSeconds(15),
            Duration.ofSeconds(45),
            Duration.ofSeconds(135),
            Duration.ofSeconds(405)
    );

    public static final int MAX_RETRY_TIERS = RETRY_TOPICS.size();

    private WebhookTopics() {
    }

    /**
     * Returns the retry topic for a zero-based retry tier (0..4), or {@link #DELIVERIES_DLT} when exhausted.
     */
    public static String retryTopicForTier(int tier) {
        if (tier < 0) {
            throw new IllegalArgumentException("Retry tier must be >= 0, got: " + tier);
        }
        if (tier >= RETRY_TOPICS.size()) {
            return DELIVERIES_DLT;
        }
        return RETRY_TOPICS.get(tier);
    }

    /**
     * Returns the delay duration for a zero-based retry tier (0..4).
     */
    public static Duration retryDelayForTier(int tier) {
        if (tier < 0 || tier >= RETRY_DELAYS.size()) {
            throw new IllegalArgumentException("Retry tier out of bounds [0.." + (RETRY_DELAYS.size() - 1) + "]: " + tier);
        }
        return RETRY_DELAYS.get(tier);
    }

    public static String sseChannelForApplication(String applicationId) {
        return REDIS_SSE_CHANNEL_PREFIX + applicationId;
    }
}
