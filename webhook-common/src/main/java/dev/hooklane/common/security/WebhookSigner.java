package dev.hooklane.common.security;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;

/**
 * Standard Webhooks HMAC-SHA256 signer and constant-time verifier.
 *
 * <p>Signature format: {@code v1,<base64(HMAC-SHA256(secret, "{webhook-id}.{webhook-timestamp}.{body}"))>}.
 * Supports multiple space-separated signatures for zero-downtime secret rotation.
 */
public final class WebhookSigner {

    public static final String HEADER_WEBHOOK_ID = "webhook-id";
    public static final String HEADER_WEBHOOK_TIMESTAMP = "webhook-timestamp";
    public static final String HEADER_WEBHOOK_SIGNATURE = "webhook-signature";
    public static final String HEADER_WEBHOOK_SEQUENCE = "webhook-sequence";

    public static final String SECRET_PREFIX = "whsec_";
    public static final String SIGNATURE_VERSION = "v1";
    public static final Duration DEFAULT_TOLERANCE = Duration.ofMinutes(5);

    private static final String HMAC_SHA256 = "HmacSHA256";

    private WebhookSigner() {
    }

    /**
     * Signs a webhook payload with a single secret.
     */
    public static String sign(String webhookId, long timestampEpochSeconds, String payload, String secret) {
        Objects.requireNonNull(webhookId, "webhookId must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        Objects.requireNonNull(secret, "secret must not be null");
        byte[] keyBytes = decodeSecret(secret);
        String signedContent = webhookId + "." + timestampEpochSeconds + "." + payload;
        byte[] hmac = computeHmacSha256(keyBytes, signedContent.getBytes(StandardCharsets.UTF_8));
        return SIGNATURE_VERSION + "," + Base64.getEncoder().encodeToString(hmac);
    }

    /**
     * Signs a webhook payload with one or more active secrets (e.g., current + previous secret during rotation).
     */
    public static String signWithSecrets(String webhookId, long timestampEpochSeconds, String payload, List<String> secrets) {
        if (secrets == null || secrets.isEmpty()) {
            throw new IllegalArgumentException("At least one signing secret is required");
        }
        List<String> signatures = new ArrayList<>(secrets.size());
        for (String secret : secrets) {
            if (secret != null && !secret.isBlank()) {
                signatures.add(sign(webhookId, timestampEpochSeconds, payload, secret));
            }
        }
        if (signatures.isEmpty()) {
            throw new IllegalArgumentException("At least one non-blank signing secret is required");
        }
        return String.join(" ", signatures);
    }

    /**
     * Verifies a {@code webhook-signature} header against the given secret and current clock with default 5-minute tolerance.
     */
    public static boolean verify(
            String webhookId,
            String timestampHeader,
            String signatureHeader,
            String payload,
            String secret
    ) {
        return verify(webhookId, timestampHeader, signatureHeader, payload, secret, Instant.now(), DEFAULT_TOLERANCE);
    }

    /**
     * Verifies a {@code webhook-signature} header (which may contain space-separated {@code v1,...} tokens)
     * in constant time, enforcing replay timestamp tolerance.
     */
    public static boolean verify(
            String webhookId,
            String timestampHeader,
            String signatureHeader,
            String payload,
            String secret,
            Instant now,
            Duration tolerance
    ) {
        if (webhookId == null || webhookId.isBlank()
                || timestampHeader == null || timestampHeader.isBlank()
                || signatureHeader == null || signatureHeader.isBlank()
                || payload == null
                || secret == null || secret.isBlank()) {
            return false;
        }

        long timestampSeconds;
        try {
            timestampSeconds = Long.parseLong(timestampHeader.trim());
        } catch (NumberFormatException ex) {
            return false;
        }

        if (tolerance != null && now != null) {
            long diff = Math.abs(now.getEpochSecond() - timestampSeconds);
            if (diff > tolerance.getSeconds()) {
                return false;
            }
        }

        String expected = sign(webhookId, timestampSeconds, payload, secret);
        byte[] expectedBytes = expected.getBytes(StandardCharsets.UTF_8);

        String[] candidates = signatureHeader.trim().split("\\s+");
        for (String candidate : candidates) {
            if (!candidate.startsWith(SIGNATURE_VERSION + ",")) {
                continue;
            }
            if (MessageDigest.isEqual(expectedBytes, candidate.getBytes(StandardCharsets.UTF_8))) {
                return true;
            }
        }
        return false;
    }

    private static byte[] decodeSecret(String secret) {
        String trimmed = secret.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Signing secret must not be blank");
        }
        if (trimmed.startsWith(SECRET_PREFIX)) {
            String base64Part = trimmed.substring(SECRET_PREFIX.length());
            try {
                return Base64.getDecoder().decode(base64Part);
            } catch (IllegalArgumentException ex) {
                return base64Part.getBytes(StandardCharsets.UTF_8);
            }
        }
        return trimmed.getBytes(StandardCharsets.UTF_8);
    }

    private static byte[] computeHmacSha256(byte[] key, byte[] data) {
        try {
            Mac mac = Mac.getInstance(HMAC_SHA256);
            mac.init(new SecretKeySpec(key, HMAC_SHA256));
            return mac.doFinal(data);
        } catch (GeneralSecurityException ex) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256", ex);
        }
    }
}
