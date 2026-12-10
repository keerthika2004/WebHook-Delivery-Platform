package dev.hooklane.api.repository;

import dev.hooklane.api.domain.DomainRecords.DeliveryAttemptRecord;
import dev.hooklane.common.model.AttemptOutcome;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.List;
import java.util.UUID;

@Repository
public class DeliveryAttemptRepository {

    private static final RowMapper<DeliveryAttemptRecord> MAPPER = (rs, rowNum) -> {
        Integer httpStatus = rs.getObject("http_status") == null ? null : rs.getInt("http_status");
        return new DeliveryAttemptRecord(
                UUID.fromString(rs.getString("id")),
                UUID.fromString(rs.getString("delivery_id")),
                UUID.fromString(rs.getString("endpoint_id")),
                rs.getInt("attempt_number"),
                AttemptOutcome.valueOf(rs.getString("outcome")),
                httpStatus,
                rs.getLong("latency_ms"),
                rs.getString("response_body_snippet"),
                rs.getString("error_message"),
                rs.getTimestamp("attempted_at").toInstant()
        );
    };

    private final JdbcTemplate jdbc;

    public DeliveryAttemptRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<DeliveryAttemptRecord> findByDeliveryId(UUID deliveryId) {
        return jdbc.query(
                "SELECT * FROM delivery_attempts WHERE delivery_id = ? ORDER BY attempt_number ASC",
                MAPPER, deliveryId
        );
    }

    public List<DeliveryAttemptRecord> findRecentFailuresByEndpointId(UUID endpointId, int limit) {
        int safeLimit = Math.max(1, Math.min(limit, 50));
        return jdbc.query("""
                SELECT * FROM delivery_attempts
                WHERE endpoint_id = ? AND outcome <> 'SUCCEEDED'
                ORDER BY attempted_at DESC
                LIMIT ?
                """, MAPPER, endpointId, safeLimit);
    }
}
