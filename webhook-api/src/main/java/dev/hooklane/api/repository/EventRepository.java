package dev.hooklane.api.repository;

import dev.hooklane.api.domain.DomainRecords.EventRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public class EventRepository {

    private static final RowMapper<EventRecord> MAPPER = (rs, rowNum) -> new EventRecord(
            UUID.fromString(rs.getString("id")),
            UUID.fromString(rs.getString("application_id")),
            rs.getString("event_type"),
            rs.getString("idempotency_key"),
            rs.getString("payload"),
            rs.getTimestamp("created_at").toInstant()
    );

    private final JdbcTemplate jdbc;

    public EventRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public EventRecord insert(UUID id, UUID applicationId, String eventType, String idempotencyKey, String payload, Instant createdAt) {
        jdbc.update("""
                INSERT INTO events (id, application_id, event_type, idempotency_key, payload, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """, id, applicationId, eventType, idempotencyKey, payload, Timestamp.from(createdAt));
        return new EventRecord(id, applicationId, eventType, idempotencyKey, payload, createdAt);
    }

    public Optional<EventRecord> findByIdAndApplicationId(UUID id, UUID applicationId) {
        return jdbc.query(
                "SELECT * FROM events WHERE id = ? AND application_id = ?",
                MAPPER, id, applicationId
        ).stream().findFirst();
    }

    public Optional<EventRecord> findByApplicationIdAndIdempotencyKey(UUID applicationId, String idempotencyKey) {
        return jdbc.query(
                "SELECT * FROM events WHERE application_id = ? AND idempotency_key = ?",
                MAPPER, applicationId, idempotencyKey
        ).stream().findFirst();
    }
}
