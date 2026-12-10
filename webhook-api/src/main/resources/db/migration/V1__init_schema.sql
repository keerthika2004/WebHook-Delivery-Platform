-- Hooklane core relational schema (PostgreSQL 16)

CREATE TABLE applications (
    id              UUID PRIMARY KEY,
    name            VARCHAR(120) NOT NULL,
    api_key_hash    VARCHAR(64)  NOT NULL UNIQUE,
    api_key_prefix  VARCHAR(24)  NOT NULL,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE endpoints (
    id                          UUID PRIMARY KEY,
    application_id              UUID         NOT NULL REFERENCES applications (id) ON DELETE CASCADE,
    url                         TEXT         NOT NULL,
    description                 VARCHAR(255),
    signing_secret              TEXT         NOT NULL,
    previous_signing_secret     TEXT,
    secret_rotation_expires_at  TIMESTAMPTZ,
    enabled                     BOOLEAN      NOT NULL DEFAULT TRUE,
    rate_limit_per_sec          INTEGER      NOT NULL DEFAULT 100,
    max_concurrency             INTEGER      NOT NULL DEFAULT 10,
    event_types                 TEXT[]       NOT NULL DEFAULT '{}',
    next_sequence               BIGINT       NOT NULL DEFAULT 0,
    created_at                  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_endpoints_app_enabled ON endpoints (application_id, enabled);

CREATE TABLE events (
    id               UUID PRIMARY KEY,
    application_id   UUID         NOT NULL REFERENCES applications (id) ON DELETE CASCADE,
    event_type       VARCHAR(120) NOT NULL,
    idempotency_key  VARCHAR(128),
    payload          TEXT         NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_events_app_idempotency UNIQUE (application_id, idempotency_key)
);

CREATE INDEX idx_events_app_created ON events (application_id, created_at DESC);

CREATE TABLE deliveries (
    id              UUID PRIMARY KEY,
    event_id        UUID        NOT NULL REFERENCES events (id) ON DELETE CASCADE,
    application_id  UUID        NOT NULL REFERENCES applications (id) ON DELETE CASCADE,
    endpoint_id     UUID        NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
    seq             BIGINT      NOT NULL,
    status          VARCHAR(20) NOT NULL,
    attempt_count   INTEGER     NOT NULL DEFAULT 0,
    next_retry_at   TIMESTAMPTZ,
    last_http_status INTEGER,
    last_error      TEXT,
    replay_of_id    UUID        REFERENCES deliveries (id) ON DELETE SET NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at    TIMESTAMPTZ
);

CREATE INDEX idx_deliveries_endpoint_status ON deliveries (endpoint_id, status, created_at DESC);
CREATE INDEX idx_deliveries_app_status ON deliveries (application_id, status, created_at DESC);
CREATE INDEX idx_deliveries_event ON deliveries (event_id);

CREATE TABLE delivery_attempts (
    id                    UUID PRIMARY KEY,
    delivery_id           UUID        NOT NULL REFERENCES deliveries (id) ON DELETE CASCADE,
    endpoint_id           UUID        NOT NULL REFERENCES endpoints (id) ON DELETE CASCADE,
    attempt_number        INTEGER     NOT NULL,
    outcome               VARCHAR(32) NOT NULL,
    http_status           INTEGER,
    latency_ms            BIGINT      NOT NULL DEFAULT 0,
    response_body_snippet TEXT,
    error_message         TEXT,
    attempted_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_attempts_delivery ON delivery_attempts (delivery_id, attempt_number);
CREATE INDEX idx_attempts_endpoint_recent ON delivery_attempts (endpoint_id, attempted_at DESC);

-- Transactional outbox table: events + deliveries + outbox rows commit in one ACID transaction.
-- Partial index keeps polling instant (< 1 ms) even when millions of historical published rows accumulate.
CREATE TABLE outbox (
    id             UUID PRIMARY KEY,
    aggregate_id   UUID         NOT NULL,
    topic          VARCHAR(128) NOT NULL,
    partition_key  VARCHAR(128) NOT NULL,
    payload        TEXT         NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at   TIMESTAMPTZ
);

CREATE INDEX idx_outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;
CREATE INDEX idx_outbox_published_cleanup ON outbox (published_at) WHERE published_at IS NOT NULL;
