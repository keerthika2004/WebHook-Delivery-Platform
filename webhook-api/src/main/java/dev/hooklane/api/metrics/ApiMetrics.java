package dev.hooklane.api.metrics;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicLong;

@Component
public class ApiMetrics {

    private final MeterRegistry registry;
    private final Counter eventsIngested;
    private final Counter eventsDeduplicated;
    private final Counter outboxRelayed;
    private final Counter outboxRelayErrors;
    private final Counter dlqReplayed;
    private final AtomicLong outboxPendingGaugeValue = new AtomicLong(0);

    public ApiMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.eventsIngested = Counter.builder("hooklane_events_ingested_total")
                .description("Total webhook events accepted by webhook-api")
                .tag("deduplicated", "false")
                .register(registry);
        this.eventsDeduplicated = Counter.builder("hooklane_events_ingested_total")
                .description("Total deduplicated webhook events by idempotency key")
                .tag("deduplicated", "true")
                .register(registry);
        this.outboxRelayed = Counter.builder("hooklane_outbox_relayed_total")
                .description("Total outbox rows published to Kafka")
                .register(registry);
        this.outboxRelayErrors = Counter.builder("hooklane_outbox_relay_errors_total")
                .description("Total outbox relay publish errors")
                .register(registry);
        this.dlqReplayed = Counter.builder("hooklane_dlq_replayed_total")
                .description("Total DEAD deliveries replayed")
                .register(registry);
        Gauge.builder("hooklane_outbox_pending", outboxPendingGaugeValue, AtomicLong::get)
                .description("Current unpublished rows in PostgreSQL outbox table")
                .register(registry);
    }

    public void recordEventIngested(boolean deduplicated) {
        if (deduplicated) {
            eventsDeduplicated.increment();
        } else {
            eventsIngested.increment();
        }
    }

    public void recordOutboxRelayed(int count) {
        if (count > 0) {
            outboxRelayed.increment(count);
        }
    }

    public void recordOutboxRelayError() {
        outboxRelayErrors.increment();
    }

    public void updateOutboxPending(long pending) {
        outboxPendingGaugeValue.set(Math.max(0, pending));
    }

    public void recordDlqReplayed(int count) {
        if (count > 0) {
            dlqReplayed.increment(count);
        }
    }

    public void recordRcaDiagnosis(String source, boolean cached) {
        registry.counter("hooklane_rca_requests_total",
                "source", source == null ? "UNKNOWN" : source,
                "cached", String.valueOf(cached))
                .increment();
    }
}
