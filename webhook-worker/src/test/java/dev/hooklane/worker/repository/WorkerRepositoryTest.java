package dev.hooklane.worker.repository;

import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryStatus;
import dev.hooklane.worker.config.WorkerProperties;
import dev.hooklane.worker.domain.EndpointSnapshot;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerRepositoryTest {

    private JdbcTemplate jdbc;
    private WorkerRepository repository;

    @BeforeEach
    void setUp() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                "jdbc:h2:mem:worker_test_" + UUID.randomUUID() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
                "sa", ""
        );
        jdbc = new JdbcTemplate(ds);
        jdbc.execute("""
                CREATE TABLE endpoints (
                    id UUID PRIMARY KEY,
                    application_id UUID NOT NULL,
                    url TEXT NOT NULL,
                    signing_secret TEXT NOT NULL,
                    previous_signing_secret TEXT,
                    secret_rotation_expires_at TIMESTAMP,
                    enabled BOOLEAN NOT NULL,
                    rate_limit_per_sec INT NOT NULL,
                    max_concurrency INT NOT NULL
                )
                """);
        jdbc.execute("""
                CREATE TABLE deliveries (
                    id UUID PRIMARY KEY,
                    status VARCHAR(20) NOT NULL,
                    attempt_count INT NOT NULL,
                    next_retry_at TIMESTAMP,
                    last_http_status INT,
                    last_error TEXT,
                    updated_at TIMESTAMP NOT NULL,
                    completed_at TIMESTAMP
                )
                """);
        jdbc.execute("""
                CREATE TABLE delivery_attempts (
                    id UUID PRIMARY KEY,
                    delivery_id UUID NOT NULL,
                    endpoint_id UUID NOT NULL,
                    attempt_number INT NOT NULL,
                    outcome VARCHAR(32) NOT NULL,
                    http_status INT,
                    latency_ms BIGINT NOT NULL,
                    response_body_snippet TEXT,
                    error_message TEXT,
                    attempted_at TIMESTAMP NOT NULL
                )
                """);
        repository = new WorkerRepository(jdbc);
    }

    @Test
    void loadsEndpointSnapshotRecordsAttemptAndUpdatesDeliveryStatus() {
        UUID epId = UUID.randomUUID();
        UUID appId = UUID.randomUUID();
        UUID delId = UUID.randomUUID();
        Instant now = Instant.now();

        jdbc.update("""
                INSERT INTO endpoints VALUES (?, ?, 'https://hook.test/cb', 'whsec_new', 'whsec_old', ?, TRUE, 50, 8)
                """, epId, appId, java.sql.Timestamp.from(now.plusSeconds(3600)));
        jdbc.update("INSERT INTO deliveries VALUES (?, 'PENDING', 0, NULL, NULL, NULL, ?, NULL)",
                delId, java.sql.Timestamp.from(now));

        EndpointSnapshot ep = repository.findEndpointById(epId).orElseThrow();
        assertThat(ep.url()).isEqualTo("https://hook.test/cb");
        assertThat(ep.activeSigningSecrets(now)).containsExactly("whsec_new", "whsec_old");
        assertThat(ep.activeSigningSecrets(now.plusSeconds(7200))).containsExactly("whsec_new");

        repository.recordAttempt(delId, epId, 1, AttemptOutcome.SUCCEEDED, 200, 32L, "ok", null, now);
        repository.updateDeliveryStatus(delId, DeliveryStatus.SUCCEEDED, 1, null, 200, null, now);

        Integer attemptRows = jdbc.queryForObject("SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id = ?", Integer.class, delId);
        String status = jdbc.queryForObject("SELECT status FROM deliveries WHERE id = ?", String.class, delId);
        assertThat(attemptRows).isEqualTo(1);
        assertThat(status).isEqualTo("SUCCEEDED");

        // Verify WorkerProperties defaults
        WorkerProperties defaults = new WorkerProperties(0, 0, 0, 0, false, 0, 0);
        assertThat(defaults.connectTimeoutMs()).isEqualTo(2000);
        assertThat(defaults.responseTimeoutMs()).isEqualTo(5000);
        assertThat(defaults.maxTotalConnections()).isEqualTo(200);
        assertThat(defaults.maxConnectionsPerRoute()).isEqualTo(10);
        assertThat(defaults.responseSnippetMaxBytes()).isEqualTo(1024);
        assertThat(defaults.defaultMaxConcurrencyPerEndpoint()).isEqualTo(10);
    }
}
