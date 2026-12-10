package dev.hooklane.api.repository;

import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Array;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

@Repository
public class EndpointRepository {

    private static final RowMapper<EndpointRecord> MAPPER = (rs, rowNum) -> {
        Array sqlArray = rs.getArray("event_types");
        List<String> eventTypes = sqlArray == null
                ? List.of()
                : Arrays.stream((Object[]) sqlArray.getArray()).map(Object::toString).toList();
        Timestamp rotationExp = rs.getTimestamp("secret_rotation_expires_at");
        return new EndpointRecord(
                UUID.fromString(rs.getString("id")),
                UUID.fromString(rs.getString("application_id")),
                rs.getString("url"),
                rs.getString("description"),
                rs.getString("signing_secret"),
                rs.getString("previous_signing_secret"),
                rotationExp == null ? null : rotationExp.toInstant(),
                rs.getBoolean("enabled"),
                rs.getInt("rate_limit_per_sec"),
                rs.getInt("max_concurrency"),
                eventTypes,
                rs.getLong("next_sequence"),
                rs.getTimestamp("created_at").toInstant(),
                rs.getTimestamp("updated_at").toInstant()
        );
    };

    private final JdbcTemplate jdbc;

    public EndpointRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public EndpointRecord insert(
            UUID id,
            UUID applicationId,
            String url,
            String description,
            String signingSecret,
            int rateLimitPerSec,
            int maxConcurrency,
            List<String> eventTypes,
            Instant now
    ) {
        String[] typesArray = eventTypes == null ? new String[0] : eventTypes.toArray(String[]::new);
        jdbc.update(con -> {
            var ps = con.prepareStatement("""
                    INSERT INTO endpoints
                    (id, application_id, url, description, signing_secret, enabled, rate_limit_per_sec, max_concurrency, event_types, next_sequence, created_at, updated_at)
                    VALUES (?, ?, ?, ?, ?, TRUE, ?, ?, ?, 0, ?, ?)
                    """);
            ps.setObject(1, id);
            ps.setObject(2, applicationId);
            ps.setString(3, url);
            ps.setString(4, description);
            ps.setString(5, signingSecret);
            ps.setInt(6, rateLimitPerSec);
            ps.setInt(7, maxConcurrency);
            ps.setArray(8, con.createArrayOf("text", typesArray));
            ps.setTimestamp(9, Timestamp.from(now));
            ps.setTimestamp(10, Timestamp.from(now));
            return ps;
        });
        return new EndpointRecord(
                id, applicationId, url, description, signingSecret, null, null,
                true, rateLimitPerSec, maxConcurrency,
                eventTypes == null ? List.of() : List.copyOf(eventTypes),
                0L, now, now
        );
    }

    public List<EndpointRecord> findByApplicationId(UUID applicationId) {
        return jdbc.query(
                "SELECT * FROM endpoints WHERE application_id = ? ORDER BY created_at DESC",
                MAPPER, applicationId
        );
    }

    public List<EndpointRecord> findEnabledByApplicationId(UUID applicationId) {
        return jdbc.query(
                "SELECT * FROM endpoints WHERE application_id = ? AND enabled = TRUE ORDER BY created_at ASC",
                MAPPER, applicationId
        );
    }

    public Optional<EndpointRecord> findByIdAndApplicationId(UUID id, UUID applicationId) {
        return jdbc.query(
                "SELECT * FROM endpoints WHERE id = ? AND application_id = ?",
                MAPPER, id, applicationId
        ).stream().findFirst();
    }

    public int updateEndpoint(
            UUID id,
            UUID applicationId,
            String url,
            String description,
            Boolean enabled,
            Integer rateLimitPerSec,
            Integer maxConcurrency,
            List<String> eventTypes,
            Instant now
    ) {
        EndpointRecord existing = findByIdAndApplicationId(id, applicationId).orElse(null);
        if (existing == null) {
            return 0;
        }
        String nextUrl = url != null ? url : existing.url();
        String nextDesc = description != null ? description : existing.description();
        boolean nextEnabled = enabled != null ? enabled : existing.enabled();
        int nextRate = rateLimitPerSec != null ? rateLimitPerSec : existing.rateLimitPerSec();
        int nextConc = maxConcurrency != null ? maxConcurrency : existing.maxConcurrency();
        List<String> nextTypes = eventTypes != null ? eventTypes : existing.eventTypes();

        return jdbc.update(con -> {
            var ps = con.prepareStatement("""
                    UPDATE endpoints
                    SET url = ?, description = ?, enabled = ?, rate_limit_per_sec = ?, max_concurrency = ?, event_types = ?, updated_at = ?
                    WHERE id = ? AND application_id = ?
                    """);
            ps.setString(1, nextUrl);
            ps.setString(2, nextDesc);
            ps.setBoolean(3, nextEnabled);
            ps.setInt(4, nextRate);
            ps.setInt(5, nextConc);
            ps.setArray(6, con.createArrayOf("text", nextTypes.toArray(String[]::new)));
            ps.setTimestamp(7, Timestamp.from(now));
            ps.setObject(8, id);
            ps.setObject(9, applicationId);
            return ps;
        });
    }

    public int rotateSecret(UUID id, UUID applicationId, String newSecret, Instant graceExpiresAt, Instant now) {
        return jdbc.update("""
                UPDATE endpoints
                SET previous_signing_secret = signing_secret,
                    signing_secret = ?,
                    secret_rotation_expires_at = ?,
                    updated_at = ?
                WHERE id = ? AND application_id = ?
                """, newSecret, Timestamp.from(graceExpiresAt), Timestamp.from(now), id, applicationId);
    }

    public int delete(UUID id, UUID applicationId) {
        return jdbc.update("DELETE FROM endpoints WHERE id = ? AND application_id = ?", id, applicationId);
    }

    public long nextSequence(UUID endpointId) {
        Long seq = jdbc.queryForObject(
                "UPDATE endpoints SET next_sequence = next_sequence + 1 WHERE id = ? RETURNING next_sequence",
                Long.class,
                endpointId
        );
        return seq == null ? 1L : seq;
    }
}
