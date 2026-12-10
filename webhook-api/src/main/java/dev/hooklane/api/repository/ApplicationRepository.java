package dev.hooklane.api.repository;

import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Repository
public class ApplicationRepository {

    private static final RowMapper<ApplicationRecord> MAPPER = (rs, rowNum) -> new ApplicationRecord(
            UUID.fromString(rs.getString("id")),
            rs.getString("name"),
            rs.getString("api_key_hash"),
            rs.getString("api_key_prefix"),
            rs.getTimestamp("created_at").toInstant()
    );

    private final JdbcTemplate jdbc;

    public ApplicationRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public ApplicationRecord insert(UUID id, String name, String apiKeyHash, String apiKeyPrefix, Instant createdAt) {
        jdbc.update(
                "INSERT INTO applications (id, name, api_key_hash, api_key_prefix, created_at) VALUES (?, ?, ?, ?, ?)",
                id, name, apiKeyHash, apiKeyPrefix, Timestamp.from(createdAt)
        );
        return new ApplicationRecord(id, name, apiKeyHash, apiKeyPrefix, createdAt);
    }

    public Optional<ApplicationRecord> findByApiKeyHash(String apiKeyHash) {
        return jdbc.query("SELECT * FROM applications WHERE api_key_hash = ?", MAPPER, apiKeyHash)
                .stream().findFirst();
    }

    public Optional<ApplicationRecord> findById(UUID id) {
        return jdbc.query("SELECT * FROM applications WHERE id = ?", MAPPER, id)
                .stream().findFirst();
    }
}
