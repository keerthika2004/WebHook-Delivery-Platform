package dev.hooklane.api.metrics;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ApiMetricsTest {

    @Test
    void recordsAllApiSliCountersAndOutboxPendingGauge() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        ApiMetrics metrics = new ApiMetrics(registry);

        metrics.recordEventIngested(false);
        metrics.recordEventIngested(true);
        metrics.recordOutboxRelayed(12);
        metrics.recordOutboxRelayError();
        metrics.updateOutboxPending(42);
        metrics.recordDlqReplayed(5);
        metrics.recordRcaDiagnosis("SPRING_AI", false);
        metrics.recordRcaDiagnosis("RULE_BASED", true);

        assertThat(registry.get("hooklane_events_ingested_total").tag("deduplicated", "false").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_events_ingested_total").tag("deduplicated", "true").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_outbox_relayed_total").counter().count()).isEqualTo(12.0);
        assertThat(registry.get("hooklane_outbox_relay_errors_total").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_outbox_pending").gauge().value()).isEqualTo(42.0);
        assertThat(registry.get("hooklane_dlq_replayed_total").counter().count()).isEqualTo(5.0);
        assertThat(registry.get("hooklane_rca_requests_total").tag("source", "SPRING_AI").tag("cached", "false").counter().count()).isEqualTo(1.0);
    }
}
