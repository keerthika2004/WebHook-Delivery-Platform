package dev.hooklane.worker.delivery;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Coordinates lossless pod shutdown on {@code SIGTERM} (e.g. AWS EKS Spot 2-minute eviction notice):
 * immediately pauses all Kafka consumers so no new records are polled, waits for in-flight HTTP
 * deliveries to finish and commit offsets, and then lets the JVM exit cleanly.
 */
@Component
public class GracefulShutdownCoordinator {

    private static final Logger log = LoggerFactory.getLogger(GracefulShutdownCoordinator.class);

    private final KafkaListenerEndpointRegistry listenerRegistry;
    private final Duration maxDrainWait;
    private final AtomicInteger inFlightDeliveries = new AtomicInteger(0);
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final Object drainLock = new Object();

    @Autowired
    public GracefulShutdownCoordinator(KafkaListenerEndpointRegistry listenerRegistry) {
        this(listenerRegistry, Duration.ofSeconds(75));
    }

    public GracefulShutdownCoordinator(KafkaListenerEndpointRegistry listenerRegistry, Duration maxDrainWait) {
        this.listenerRegistry = listenerRegistry;
        this.maxDrainWait = maxDrainWait;
    }

    public void beginDelivery() {
        inFlightDeliveries.incrementAndGet();
    }

    public void endDelivery() {
        if (inFlightDeliveries.decrementAndGet() <= 0) {
            synchronized (drainLock) {
                drainLock.notifyAll();
            }
        }
    }

    public int inFlightCount() {
        return inFlightDeliveries.get();
    }

    public boolean isShuttingDown() {
        return shuttingDown.get();
    }

    @EventListener(ContextClosedEvent.class)
    public void onContextClosed() {
        initiateDrain();
    }

    public boolean initiateDrain() {
        if (!shuttingDown.compareAndSet(false, true)) {
            return inFlightDeliveries.get() == 0;
        }
        log.info("SIGTERM received — pausing Kafka listener containers and draining {} in-flight deliveries",
                inFlightDeliveries.get());

        if (listenerRegistry != null) {
            for (MessageListenerContainer container : listenerRegistry.getListenerContainers()) {
                try {
                    container.pause();
                } catch (Exception ex) {
                    log.warn("Error pausing Kafka listener container: {}", ex.getMessage());
                }
            }
        }

        long deadline = System.currentTimeMillis() + maxDrainWait.toMillis();
        synchronized (drainLock) {
            while (inFlightDeliveries.get() > 0) {
                long remaining = deadline - System.currentTimeMillis();
                if (remaining <= 0) {
                    log.warn("Graceful drain timed out with {} deliveries still in-flight", inFlightDeliveries.get());
                    return false;
                }
                try {
                    drainLock.wait(Math.min(remaining, 250L));
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
        }
        log.info("Graceful drain complete — 0 deliveries in-flight; safe to exit.");
        return true;
    }
}
