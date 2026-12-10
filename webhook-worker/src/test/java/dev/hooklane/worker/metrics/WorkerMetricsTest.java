package dev.hooklane.worker.metrics;

import dev.hooklane.common.model.AttemptOutcome;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class WorkerMetricsTest {

    @Test
    void recordsLatencyTimersRetriesDltAndCircuitBreakerMetrics() {
        SimpleMeterRegistry registry = new SimpleMeterRegistry();
        WorkerMetrics metrics = new WorkerMetrics(registry);

        metrics.recordAttempt(AttemptOutcome.SUCCEEDED, 200, 35L, 75L);
        metrics.recordAttempt(AttemptOutcome.RETRYABLE_FAILURE, 503, 120L, 210L);
        metrics.recordRetryScheduled(0);
        metrics.recordDlt("retries_exhausted");
        metrics.recordCircuitBreakerOpened();

        assertThat(registry.get("hooklane_delivery_attempts_total").tag("outcome", "SUCCEEDED").tag("status_class", "2xx").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_delivery_attempts_total").tag("outcome", "RETRYABLE_FAILURE").tag("status_class", "5xx").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_delivery_e2e_duration_seconds").timer().count()).isEqualTo(2L);
        assertThat(registry.get("hooklane_delivery_retries_total").tag("tier", "0").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_delivery_dlt_total").tag("reason", "retries_exhausted").counter().count()).isEqualTo(1.0);
        assertThat(registry.get("hooklane_circuit_breaker_open_total").counter().count()).isEqualTo(1.0);
    }
}
