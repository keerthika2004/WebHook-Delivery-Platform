package dev.hooklane.api.repository;

import dev.hooklane.api.domain.DomainRecords.OutboxRow;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Repository
public class OutboxRepository {

    private static final RowMapper<OutboxRow> MAPPER = (rs, rowNum) -> {
        Timestamp published = rs.getTimestamp("published_at");
        return new OutboxRow(
                UUID.fromString(rs.getString("id")),
                UUID.fromString(rs.getString("aggregate_id")),
                rs.getString("topic"),
                rs.getString("partition_key"),
                rs.getString("payload"),
                rs.getTimestamp("created_at").toInstant(),
                published == null ? null : published.toInstant()
        );
    };

    private final JdbcTemplate jdbc;

    public OutboxRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void insert(UUID id, UUID aggregateId, String topic, String partitionKey, String payload, Instant createdAt) {
        jdbc.update("""
                INSERT INTO outbox (id, aggregate_id, topic, partition_key, payload, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """, id, aggregateId, topic, partitionKey, payload, Timestamp.from(createdAt));
    }

    /**
     * Claims a batch of unpublished outbox rows using PostgreSQL {@code FOR UPDATE SKIP LOCKED}
     * so multiple {@code webhook-api} replicas never publish the same row concurrently.
     */
    public List<OutboxRow> claimUnpublishedBatch(int batchSize) {
        return jdbc.query("""
                SELECT id, aggregate_id, topic, partition_key, payload, created_at, published_at
                FROM outbox
                WHERE published_at IS NULL
                ORDER BY created_at ASC
                LIMIT ?
                FOR UPDATE SKIP LOCKED
                """, MAPPER, batchSize);
    }

    public void markPublished(UUID id, Instant publishedAt) {
        jdbc.update("UPDATE outbox SET published_at = ? WHERE id = ?", Timestamp.from(publishedAt), id);
    }

    public long countUnpublished() {
        Long count = jdbc.queryForObject("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL", Long.class);
        return count == null ? 0L : count;
    }

    public int deletePublishedBefore(Instant cutoff) {
        return jdbc.update("DELETE FROM outbox WHERE published_at IS NOT NULL AND published_at < ?", Timestamp.from(cutoff));
    }
}
