package dev.hooklane.worker.delivery;

import org.junit.jupiter.api.Test;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class GracefulShutdownCoordinatorTest {

    @Test
    void pausesKafkaListenersAndWaitsForInFlightDeliveriesToDrain() throws Exception {
        KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
        MessageListenerContainer container = mock(MessageListenerContainer.class);
        when(registry.getListenerContainers()).thenReturn(List.of(container));

        GracefulShutdownCoordinator coordinator = new GracefulShutdownCoordinator(registry, Duration.ofSeconds(2));
        coordinator.beginDelivery();
        assertThat(coordinator.inFlightCount()).isEqualTo(1);

        CompletableFuture<Boolean> drainFuture = CompletableFuture.supplyAsync(coordinator::initiateDrain);
        Thread.sleep(60);
        assertThat(drainFuture.isDone()).isFalse();

        coordinator.endDelivery();
        assertThat(drainFuture.get()).isTrue();
        assertThat(coordinator.isShuttingDown()).isTrue();
        verify(container).pause();
    }

    @Test
    void returnsFalseWhenInFlightDeliveryExceedsDrainTimeout() {
        KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
        when(registry.getListenerContainers()).thenReturn(List.of());

        GracefulShutdownCoordinator coordinator = new GracefulShutdownCoordinator(registry, Duration.ofMillis(50));
        coordinator.beginDelivery();

        assertThat(coordinator.initiateDrain()).isFalse();
        coordinator.endDelivery();
    }
}
