package dev.hooklane.common.security;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Base64;
import java.util.HexFormat;

/**
 * Cryptographic helpers for generating API keys, webhook signing secrets, and SHA-256 hashes.
 */
public final class ApiKeyHasher {

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();
    private static final String API_KEY_PREFIX = "hl_live_";

    private ApiKeyHasher() {
    }

    public static String generateApiKey() {
        byte[] bytes = new byte[24];
        SECURE_RANDOM.nextBytes(bytes);
        return API_KEY_PREFIX + Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    public static String generateSigningSecret() {
        byte[] bytes = new byte[32];
        SECURE_RANDOM.nextBytes(bytes);
        return WebhookSigner.SECRET_PREFIX + Base64.getEncoder().encodeToString(bytes);
    }

    public static String sha256Hex(String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Input to hash must not be blank");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hashed = digest.digest(raw.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hashed);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 not available", ex);
        }
    }

    public static String prefixOf(String rawApiKey) {
        if (rawApiKey == null) {
            return "";
        }
        return rawApiKey.length() <= 14 ? rawApiKey : rawApiKey.substring(0, 14);
    }

    public static boolean matches(String rawApiKey, String expectedSha256Hex) {
        if (rawApiKey == null || rawApiKey.isBlank() || expectedSha256Hex == null || expectedSha256Hex.isBlank()) {
            return false;
        }
        byte[] actual = sha256Hex(rawApiKey).getBytes(StandardCharsets.UTF_8);
        byte[] expected = expectedSha256Hex.getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(actual, expected);
    }
}
