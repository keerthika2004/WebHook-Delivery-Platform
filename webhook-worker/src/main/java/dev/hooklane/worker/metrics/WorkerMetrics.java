package dev.hooklane.worker.metrics;

import dev.hooklane.common.model.AttemptOutcome;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Micrometer SLI instrumentation for {@code webhook-worker}:
 * delivery latency (p50/p95/p99), endpoint failure rates, retry/DLT counts, and circuit-breaker trips.
 */
@Component
public class WorkerMetrics {

    private final MeterRegistry registry;
    private final Timer endToEndTimer;

    public WorkerMetrics(MeterRegistry registry) {
        this.registry = registry;
        this.endToEndTimer = Timer.builder("hooklane_delivery_e2e_duration_seconds")
                .description("End-to-end webhook delivery latency from event creation to worker outcome")
                .publishPercentileHistogram()
                .publishPercentiles(0.5, 0.95, 0.99)
                .serviceLevelObjectives(
                        Duration.ofMillis(50),
                        Duration.ofMillis(110),
                        Duration.ofMillis(250),
                        Duration.ofMillis(500),
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(5)
                )
                .register(registry);
    }

    public void recordAttempt(AttemptOutcome outcome, Integer httpStatus, long httpLatencyMs, long e2eLatencyMs) {
        String statusClass = httpStatus == null ? "none" : (httpStatus / 100) + "xx";
        registry.counter("hooklane_delivery_attempts_total",
                "outcome", outcome.name(),
                "status_class", statusClass)
                .increment();

        if (httpLatencyMs >= 0) {
            Timer.builder("hooklane_delivery_http_duration_seconds")
                    .description("Outbound HTTP webhook call latency")
                    .tag("outcome", outcome.name())
                    .publishPercentileHistogram()
                    .publishPercentiles(0.5, 0.95, 0.99)
                    .register(registry)
                    .record(httpLatencyMs, TimeUnit.MILLISECONDS);
        }

        if (e2eLatencyMs >= 0) {
            endToEndTimer.record(e2eLatencyMs, TimeUnit.MILLISECONDS);
        }
    }

    public void recordRetryScheduled(int tier) {
        registry.counter("hooklane_delivery_retries_total", "tier", String.valueOf(tier)).increment();
    }

    public void recordDlt(String reason) {
        registry.counter("hooklane_delivery_dlt_total", "reason", reason == null ? "unknown" : reason).increment();
    }

    public void recordCircuitBreakerOpened() {
        registry.counter("hooklane_circuit_breaker_open_total").increment();
    }
}
