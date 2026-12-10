package dev.hooklane.api.repository;

import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.common.model.DeliveryStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class DeliveryRepository {

    private static final RowMapper<DeliveryRecord> MAPPER = (rs, rowNum) -> {
        Timestamp nextRetry = rs.getTimestamp("next_retry_at");
        Timestamp completed = rs.getTimestamp("completed_at");
        String replayOf = rs.getString("replay_of_id");
        Integer lastHttpStatus = rs.getObject("last_http_status") == null ? null : rs.getInt("last_http_status");
        return new DeliveryRecord(
                UUID.fromString(rs.getString("id")),
                UUID.fromString(rs.getString("event_id")),
                UUID.fromString(rs.getString("application_id")),
                UUID.fromString(rs.getString("endpoint_id")),
                rs.getLong("seq"),
                DeliveryStatus.valueOf(rs.getString("status")),
                rs.getInt("attempt_count"),
                nextRetry == null ? null : nextRetry.toInstant(),
                lastHttpStatus,
                rs.getString("last_error"),
                replayOf == null ? null : UUID.fromString(replayOf),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant(),
                completed == null ? null : completed.toInstant()
        );
    };

    private final JdbcTemplate jdbc;

    public DeliveryRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public DeliveryRecord insert(
            UUID id,
            UUID eventId,
            UUID applicationId,
            UUID endpointId,
            long seq,
            UUID replayOfId,
            Instant now
    ) {
        jdbc.update("""
                INSERT INTO deliveries
                (id, event_id, application_id, endpoint_id, seq, status, attempt_count, replay_of_id, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?)
                """, id, eventId, applicationId, endpointId, seq, DeliveryStatus.PENDING.name(), replayOfId, Timestamp.from(now), Timestamp.from(now));
        return new DeliveryRecord(
                id, eventId, applicationId, endpointId, seq, DeliveryStatus.PENDING,
                0, null, null, null, replayOfId, now, now, null
        );
    }

    public List<DeliveryRecord> findByApplicationId(UUID applicationId, DeliveryStatus status, UUID endpointId, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 200));
        if (status != null && endpointId != null) {
            return jdbc.query("""
                    SELECT * FROM deliveries
                    WHERE application_id = ? AND status = ? AND endpoint_id = ?
                    ORDER BY created_at DESC LIMIT ?
                    """, MAPPER, applicationId, status.name(), endpointId, safeLimit);
        }
        if (status != null) {
            return jdbc.query("""
                    SELECT * FROM deliveries
                    WHERE application_id = ? AND status = ?
                    ORDER BY created_at DESC LIMIT ?
                    """, MAPPER, applicationId, status.name(), safeLimit);
        }
        if (endpointId != null) {
            return jdbc.query("""
                    SELECT * FROM deliveries
                    WHERE application_id = ? AND endpoint_id = ?
                    ORDER BY created_at DESC LIMIT ?
                    """, MAPPER, applicationId, endpointId, safeLimit);
        }
        return jdbc.query("""
                SELECT * FROM deliveries
                WHERE application_id = ?
                ORDER BY created_at DESC LIMIT ?
                """, MAPPER, applicationId, safeLimit);
    }

    public List<DeliveryRecord> findByEventId(UUID eventId) {
        return jdbc.query("SELECT * FROM deliveries WHERE event_id = ? ORDER BY created_at ASC", MAPPER, eventId);
    }

    public Optional<DeliveryRecord> findByIdAndApplicationId(UUID id, UUID applicationId) {
        return jdbc.query(
                "SELECT * FROM deliveries WHERE id = ? AND application_id = ?",
                MAPPER, id, applicationId
        ).stream().findFirst();
    }

    public List<DeliveryRecord> findDeadDeliveriesForEndpoint(UUID applicationId, UUID endpointId, Instant since, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 500));
        if (since != null) {
            return jdbc.query("""
                    SELECT * FROM deliveries
                    WHERE application_id = ? AND endpoint_id = ? AND status = 'DEAD' AND created_at >= ?
                    ORDER BY created_at ASC LIMIT ?
                    """, MAPPER, applicationId, endpointId, Timestamp.from(since), safeLimit);
        }
        return jdbc.query("""
                SELECT * FROM deliveries
                WHERE application_id = ? AND endpoint_id = ? AND status = 'DEAD'
                ORDER BY created_at ASC LIMIT ?
                """, MAPPER, applicationId, endpointId, safeLimit);
    }
}
