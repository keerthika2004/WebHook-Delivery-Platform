package dev.hooklane.worker.resilience;

import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

/**
 * Per-endpoint concurrency bulkhead ensuring a slow or hanging endpoint cannot exhaust
 * worker threads or outbound HTTP connections needed by healthy endpoints.
 */
@Component
public class EndpointBulkhead {

    private record Entry(int capacity, Semaphore semaphore) {
    }

    private final ConcurrentHashMap<UUID, Entry> semaphores = new ConcurrentHashMap<>();

    public boolean tryAcquire(UUID endpointId, int maxConcurrency) {
        int cap = Math.max(1, maxConcurrency);
        Entry entry = semaphores.compute(endpointId, (id, existing) -> {
            if (existing == null || existing.capacity() != cap) {
                return new Entry(cap, new Semaphore(cap));
            }
            return existing;
        });
        return entry.semaphore().tryAcquire();
    }

    public void release(UUID endpointId) {
        Entry entry = semaphores.get(endpointId);
        if (entry != null) {
            entry.semaphore().release();
        }
    }

    public int availablePermits(UUID endpointId) {
        Entry entry = semaphores.get(endpointId);
        return entry == null ? 0 : entry.semaphore().availablePermits();
    }
}
