package dev.hooklane.common.security;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WebhookSignerTest {

    @Test
    void signAndVerifyWithWhsecSecretSucceeds() {
        String secret = ApiKeyHasher.generateSigningSecret();
        Instant now = Instant.ofEpochSecond(1_730_000_000L);
        String payload = "{\"event\":\"payment.succeeded\",\"amount\":500}";
        String webhookId = "msg_12345";

        String signature = WebhookSigner.sign(webhookId, now.getEpochSecond(), payload, secret);

        assertThat(signature).startsWith("v1,");
        assertThat(WebhookSigner.verify(
                webhookId,
                String.valueOf(now.getEpochSecond()),
                signature,
                payload,
                secret,
                now.plusSeconds(30),
                Duration.ofMinutes(5)
        )).isTrue();
    }

    @Test
    void signWithMultipleSecretsSupportsZeroDowntimeRotation() {
        String oldSecret = ApiKeyHasher.generateSigningSecret();
        String newSecret = ApiKeyHasher.generateSigningSecret();
        Instant now = Instant.ofEpochSecond(1_730_000_100L);
        String payload = "{\"orderId\":\"ord_9\"}";
        String webhookId = "msg_rot_1";

        String header = WebhookSigner.signWithSecrets(
                webhookId, now.getEpochSecond(), payload, List.of(newSecret, oldSecret)
        );

        assertThat(header.split(" ")).hasSize(2);
        assertThat(WebhookSigner.verify(webhookId, String.valueOf(now.getEpochSecond()), header, payload, oldSecret, now, Duration.ofMinutes(5))).isTrue();
        assertThat(WebhookSigner.verify(webhookId, String.valueOf(now.getEpochSecond()), header, payload, newSecret, now, Duration.ofMinutes(5))).isTrue();
        assertThat(WebhookSigner.verify(webhookId, String.valueOf(now.getEpochSecond()), header, payload, "whsec_wrong", now, Duration.ofMinutes(5))).isFalse();
    }

    @Test
    void verifyRejectsTamperedPayloadExpiredTimestampOrMalformedInputs() {
        String secret = "plain-secret-key";
        Instant now = Instant.ofEpochSecond(1_730_000_500L);
        String payload = "{\"amount\":100}";
        String sig = WebhookSigner.sign("id-1", now.getEpochSecond(), payload, secret);

        // Tampered payload
        assertThat(WebhookSigner.verify("id-1", String.valueOf(now.getEpochSecond()), sig, "{\"amount\":999}", secret, now, Duration.ofMinutes(5))).isFalse();

        // Expired timestamp beyond tolerance
        assertThat(WebhookSigner.verify("id-1", String.valueOf(now.getEpochSecond()), sig, payload, secret, now.plusSeconds(301), Duration.ofMinutes(5))).isFalse();

        // Invalid version prefix
        assertThat(WebhookSigner.verify("id-1", String.valueOf(now.getEpochSecond()), "v2,abc", payload, secret, now, Duration.ofMinutes(5))).isFalse();

        // Bad timestamp / null inputs
        assertThat(WebhookSigner.verify("id-1", "not-a-number", sig, payload, secret, now, Duration.ofMinutes(5))).isFalse();
        assertThat(WebhookSigner.verify(null, "123", sig, payload, secret, now, Duration.ofMinutes(5))).isFalse();
        assertThat(WebhookSigner.verify("id-1", "123", "", payload, secret, now, Duration.ofMinutes(5))).isFalse();
    }

    @Test
    void defaultClockVerifyWorksForCurrentTimestamp() {
        String secret = ApiKeyHasher.generateSigningSecret();
        long now = Instant.now().getEpochSecond();
        String sig = WebhookSigner.sign("id-live", now, "{}", secret);

        assertThat(WebhookSigner.verify("id-live", String.valueOf(now), sig, "{}", secret)).isTrue();
    }

    @Test
    void signWithEmptySecretsThrows() {
        assertThatThrownBy(() -> WebhookSigner.signWithSecrets("id", 1L, "{}", List.of()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WebhookSigner.signWithSecrets("id", 1L, "{}", List.of("   ")))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WebhookSigner.sign("id", 1L, "{}", "   "))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
