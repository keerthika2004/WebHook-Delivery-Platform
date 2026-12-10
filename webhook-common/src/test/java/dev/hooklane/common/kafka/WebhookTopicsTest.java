package dev.hooklane.common.kafka;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookTopicsTest {

    @Test
    void mapsRetryTiersToTopicsAndDelaysAndDlt() {
        assertThat(WebhookTopics.retryTopicForTier(0)).isEqualTo(WebhookTopics.DELIVERIES_RETRY_0);
        assertThat(WebhookTopics.retryTopicForTier(4)).isEqualTo(WebhookTopics.DELIVERIES_RETRY_4);
        assertThat(WebhookTopics.retryTopicForTier(5)).isEqualTo(WebhookTopics.DELIVERIES_DLT);

        assertThat(WebhookTopics.retryDelayForTier(0)).isEqualTo(Duration.ofSeconds(5));
        assertThat(WebhookTopics.retryDelayForTier(1)).isEqualTo(Duration.ofSeconds(15));
        assertThat(WebhookTopics.retryDelayForTier(2)).isEqualTo(Duration.ofSeconds(45));
        assertThat(WebhookTopics.retryDelayForTier(3)).isEqualTo(Duration.ofSeconds(135));
        assertThat(WebhookTopics.retryDelayForTier(4)).isEqualTo(Duration.ofSeconds(405));

        assertThat(WebhookTopics.sseChannelForApplication("app-1")).isEqualTo("hooklane:sse:app:app-1");
    }

    @Test
    void rejectsOutOfBoundsTiers() {
        assertThatThrownBy(() -> WebhookTopics.retryTopicForTier(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WebhookTopics.retryDelayForTier(-1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WebhookTopics.retryDelayForTier(5))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
