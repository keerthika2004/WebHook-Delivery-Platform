package dev.hooklane.worker.repository;

import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryStatus;
import dev.hooklane.worker.domain.EndpointSnapshot;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public class WorkerRepository {

    private static final RowMapper<EndpointSnapshot> ENDPOINT_MAPPER = (rs, rowNum) -> {
        Timestamp rotationExp = rs.getTimestamp("secret_rotation_expires_at");
        return new EndpointSnapshot(
                UUID.fromString(rs.getString("id")),
                UUID.fromString(rs.getString("application_id")),
                rs.getString("url"),
                rs.getString("signing_secret"),
                rs.getString("previous_signing_secret"),
                rotationExp == null ? null : rotationExp.toInstant(),
                rs.getBoolean("enabled"),
                rs.getInt("rate_limit_per_sec"),
                rs.getInt("max_concurrency")
        );
    };

    private final JdbcTemplate jdbc;

    public WorkerRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public Optional<EndpointSnapshot> findEndpointById(UUID endpointId) {
        return jdbc.query("""
                SELECT id, application_id, url, signing_secret, previous_signing_secret,
                       secret_rotation_expires_at, enabled, rate_limit_per_sec, max_concurrency
                FROM endpoints
                WHERE id = ?
                """, ENDPOINT_MAPPER, endpointId).stream().findFirst();
    }

    public void recordAttempt(
            UUID deliveryId,
            UUID endpointId,
            int attemptNumber,
            AttemptOutcome outcome,
            Integer httpStatus,
            long latencyMs,
            String responseBodySnippet,
            String errorMessage,
            Instant attemptedAt
    ) {
        jdbc.update("""
                INSERT INTO delivery_attempts
                (id, delivery_id, endpoint_id, attempt_number, outcome, http_status, latency_ms, response_body_snippet, error_message, attempted_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                UUID.randomUUID(),
                deliveryId,
                endpointId,
                attemptNumber,
                outcome.name(),
                httpStatus,
                latencyMs,
                responseBodySnippet,
                errorMessage,
                Timestamp.from(attemptedAt)
        );
    }

    public void updateDeliveryStatus(
            UUID deliveryId,
            DeliveryStatus status,
            int attemptCount,
            Instant nextRetryAt,
            Integer lastHttpStatus,
            String lastError,
            Instant now
    ) {
        Timestamp completedAt = (status == DeliveryStatus.SUCCEEDED || status == DeliveryStatus.DEAD)
                ? Timestamp.from(now)
                : null;
        jdbc.update("""
                UPDATE deliveries
                SET status = ?,
                    attempt_count = ?,
                    next_retry_at = ?,
                    last_http_status = ?,
                    last_error = ?,
                    updated_at = ?,
                    completed_at = COALESCE(?, completed_at)
                WHERE id = ?
                """,
                status.name(),
                attemptCount,
                nextRetryAt == null ? null : Timestamp.from(nextRetryAt),
                lastHttpStatus,
                lastError,
                Timestamp.from(now),
                completedAt,
                deliveryId
        );
    }
}
