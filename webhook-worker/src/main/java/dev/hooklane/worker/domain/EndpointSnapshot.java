package dev.hooklane.worker.domain;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

public record EndpointSnapshot(
        UUID id,
        UUID applicationId,
        String url,
        String signingSecret,
        String previousSigningSecret,
        Instant secretRotationExpiresAt,
        boolean enabled,
        int rateLimitPerSec,
        int maxConcurrency
) {
    /**
     * Returns all active HMAC signing secrets at {@code now}.
     * Includes {@code previousSigningSecret} while inside the zero-downtime rotation grace window.
     */
    public List<String> activeSigningSecrets(Instant now) {
        List<String> secrets = new ArrayList<>(2);
        secrets.add(signingSecret);
        if (previousSigningSecret != null
                && !previousSigningSecret.isBlank()
                && secretRotationExpiresAt != null
                && now.isBefore(secretRotationExpiresAt)) {
            secrets.add(previousSigningSecret);
        }
        return secrets;
    }
}
