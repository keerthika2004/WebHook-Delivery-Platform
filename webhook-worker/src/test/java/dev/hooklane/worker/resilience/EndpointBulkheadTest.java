package dev.hooklane.worker.resilience;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class EndpointBulkheadTest {

    @Test
    void capsConcurrencyPerEndpointIndependently() {
        EndpointBulkhead bulkhead = new EndpointBulkhead();
        UUID hangingEp = UUID.randomUUID();
        UUID healthyEp = UUID.randomUUID();

        assertThat(bulkhead.tryAcquire(hangingEp, 2)).isTrue();
        assertThat(bulkhead.tryAcquire(hangingEp, 2)).isTrue();
        // Third concurrent request to hanging endpoint is rejected immediately
        assertThat(bulkhead.tryAcquire(hangingEp, 2)).isFalse();

        // Healthy endpoint remains completely unaffected
        assertThat(bulkhead.tryAcquire(healthyEp, 2)).isTrue();
        assertThat(bulkhead.availablePermits(healthyEp)).isEqualTo(1);

        bulkhead.release(hangingEp);
        assertThat(bulkhead.tryAcquire(hangingEp, 2)).isTrue();
    }
}
