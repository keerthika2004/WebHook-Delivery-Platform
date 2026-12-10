package dev.hooklane.api.repository;

import dev.hooklane.api.config.ApiBeanConfig;
import dev.hooklane.api.config.ApiProperties;
import dev.hooklane.api.domain.DomainRecords.ApplicationRecord;
import dev.hooklane.api.domain.DomainRecords.DeliveryRecord;
import dev.hooklane.api.domain.DomainRecords.EndpointRecord;
import dev.hooklane.api.domain.DomainRecords.EventRecord;
import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.model.AttemptOutcome;
import dev.hooklane.common.model.DeliveryStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class ApiRepositoriesTest {

    private JdbcTemplate jdbc;
    private ApplicationRepository appRepo;
    private EndpointRepository epRepo;
    private EventRepository eventRepo;
    private DeliveryRepository delRepo;
    private DeliveryAttemptRepository attemptRepo;
    private OutboxRepository outboxRepo;

    @BeforeEach
    void setUp() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                "jdbc:h2:mem:api_test_" + UUID.randomUUID() + ";MODE=PostgreSQL;DATABASE_TO_LOWER=TRUE;DB_CLOSE_DELAY=-1",
                "sa", ""
        );
        jdbc = new JdbcTemplate(ds);
        jdbc.execute("""
                CREATE TABLE applications (
                    id UUID PRIMARY KEY,
                    name VARCHAR(120) NOT NULL,
                    api_key_hash VARCHAR(64) NOT NULL UNIQUE,
                    api_key_prefix VARCHAR(24) NOT NULL,
                    created_at TIMESTAMP NOT NULL
                )
                """);
        jdbc.execute("""
                CREATE TABLE endpoints (
                    id UUID PRIMARY KEY,
                    application_id UUID NOT NULL,
                    url TEXT NOT NULL,
                    description VARCHAR(255),
                    signing_secret TEXT NOT NULL,
                    previous_signing_secret TEXT,
                    secret_rotation_expires_at TIMESTAMP,
                    enabled BOOLEAN NOT NULL,
                    rate_limit_per_sec INT NOT NULL,
                    max_concurrency INT NOT NULL,
                    event_types VARCHAR(120) ARRAY NOT NULL,
                    next_sequence BIGINT NOT NULL,
                    created_at TIMESTAMP NOT NULL,
                    updated_at TIMESTAMP NOT NULL
                )
                """);
        jdbc.execute("""
                CREATE TABLE events (
                    id UUID PRIMARY KEY,
                    application_id UUID NOT NULL,
                    event_type VARCHAR(120) NOT NULL,
                    idempotency_key VARCHAR(128),
                    payload TEXT NOT NULL,
                    created_at TIMESTAMP NOT NULL
                )
                """);
        jdbc.execute("""
                CREATE TABLE deliveries (
                    id UUID PRIMARY KEY,
                    event_id UUID NOT NULL,
                    application_id UUID NOT NULL,
                    endpoint_id UUID NOT NULL,
                    seq BIGINT NOT NULL,
                    status VARCHAR(20) NOT NULL,
                    attempt_count INT NOT NULL,
                    next_retry_at TIMESTAMP,
                    last_http_status INT,
                    last_error TEXT,
                    replay_of_id UUID,
                    created_at TIMESTAMP NOT NULL,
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
        jdbc.execute("""
                CREATE TABLE outbox (
                    id UUID PRIMARY KEY,
                    aggregate_id UUID NOT NULL,
                    topic VARCHAR(128) NOT NULL,
                    partition_key VARCHAR(128) NOT NULL,
                    payload TEXT NOT NULL,
                    created_at TIMESTAMP NOT NULL,
                    published_at TIMESTAMP
                )
                """);

        appRepo = new ApplicationRepository(jdbc);
        epRepo = new EndpointRepository(jdbc);
        eventRepo = new EventRepository(jdbc);
        delRepo = new DeliveryRepository(jdbc);
        attemptRepo = new DeliveryAttemptRepository(jdbc);
        outboxRepo = new OutboxRepository(jdbc);
    }

    @Test
    void exercisesAllRepositoriesAndConfigsEndToEnd() {
        Instant now = Instant.now();
        UUID appId = UUID.randomUUID();
        ApplicationRecord app = appRepo.insert(appId, "Acme", "hash123", "hl_live_abc", now);
        assertThat(appRepo.findByApiKeyHash("hash123")).contains(app);
        assertThat(appRepo.findById(appId)).contains(app);

        UUID epId = UUID.randomUUID();
        EndpointRecord ep = epRepo.insert(epId, appId, "https://acme.example.com/hook", "desc", "whsec_1", 100, 10, List.of("order.paid"), now);
        assertThat(epRepo.findByApplicationId(appId)).hasSize(1);
        assertThat(epRepo.findEnabledByApplicationId(appId)).hasSize(1);
        assertThat(epRepo.updateEndpoint(epId, appId, null, "updated", true, 50, 5, List.of("*"), now)).isEqualTo(1);
        assertThat(epRepo.rotateSecret(epId, appId, "whsec_2", now.plusSeconds(3600), now)).isEqualTo(1);
        assertThat(epRepo.findByIdAndApplicationId(epId, appId).orElseThrow().previousSigningSecret()).isEqualTo("whsec_1");

        UUID eventId = UUID.randomUUID();
        EventRecord event = eventRepo.insert(eventId, appId, "order.paid", "idem-1", "{\"ok\":true}", now);
        assertThat(eventRepo.findByIdAndApplicationId(eventId, appId)).contains(event);
        assertThat(eventRepo.findByApplicationIdAndIdempotencyKey(appId, "idem-1")).contains(event);

        UUID delId = UUID.randomUUID();
        DeliveryRecord del = delRepo.insert(delId, eventId, appId, epId, 1L, null, now);
        assertThat(delRepo.findByEventId(eventId)).containsExactly(del);
        assertThat(delRepo.findByIdAndApplicationId(delId, appId)).contains(del);
        assertThat(delRepo.findByApplicationId(appId, null, null, 50)).hasSize(1);
        assertThat(delRepo.findByApplicationId(appId, DeliveryStatus.PENDING, null, 50)).hasSize(1);
        assertThat(delRepo.findByApplicationId(appId, null, epId, 50)).hasSize(1);
        assertThat(delRepo.findByApplicationId(appId, DeliveryStatus.PENDING, epId, 50)).hasSize(1);

        jdbc.update("UPDATE deliveries SET status = 'DEAD' WHERE id = ?", delId);
        assertThat(delRepo.findDeadDeliveriesForEndpoint(appId, epId, null, 10)).hasSize(1);
        assertThat(delRepo.findDeadDeliveriesForEndpoint(appId, epId, now.minusSeconds(60), 10)).hasSize(1);

        jdbc.update("""
                INSERT INTO delivery_attempts VALUES (?, ?, ?, 1, ?, 503, 95, 'err', 'HTTP 503', ?)
                """, UUID.randomUUID(), delId, epId, AttemptOutcome.RETRYABLE_FAILURE.name(), Timestamp.from(now));
        assertThat(attemptRepo.findByDeliveryId(delId)).hasSize(1);
        assertThat(attemptRepo.findRecentFailuresByEndpointId(epId, 10)).hasSize(1);

        UUID outboxId = UUID.randomUUID();
        outboxRepo.insert(outboxId, delId, WebhookTopics.DELIVERIES_MAIN, epId.toString(), "{}", now);
        assertThat(outboxRepo.countUnpublished()).isEqualTo(1L);
        outboxRepo.markPublished(outboxId, now.minusSeconds(10));
        assertThat(outboxRepo.countUnpublished()).isZero();
        assertThat(outboxRepo.deletePublishedBefore(now)).isEqualTo(1);

        assertThat(epRepo.delete(epId, appId)).isEqualTo(1);

        // Verify ApiProperties defaults & ApiBeanConfig topic builders
        ApiProperties defaults = new ApiProperties(true, 0, 0, 0, 0, 0, 0);
        ApiBeanConfig beanConfig = new ApiBeanConfig();
        assertThat(beanConfig.urlSafetyValidator(defaults).validate("http://localhost:8089/hook").valid()).isTrue();
        assertThat(beanConfig.deliveriesMainTopic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_MAIN);
        assertThat(beanConfig.deliveriesRetry0Topic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_RETRY_0);
        assertThat(beanConfig.deliveriesRetry1Topic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_RETRY_1);
        assertThat(beanConfig.deliveriesRetry2Topic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_RETRY_2);
        assertThat(beanConfig.deliveriesRetry3Topic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_RETRY_3);
        assertThat(beanConfig.deliveriesRetry4Topic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_RETRY_4);
        assertThat(beanConfig.deliveriesDltTopic(defaults).name()).isEqualTo(WebhookTopics.DELIVERIES_DLT);
    }
}
