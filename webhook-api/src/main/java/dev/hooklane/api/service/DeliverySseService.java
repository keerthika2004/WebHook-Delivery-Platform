package dev.hooklane.api.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.hooklane.common.model.DeliveryEventUpdate;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.Message;
import org.springframework.data.redis.connection.MessageListener;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Manages per-application Server-Sent Events (SSE) streams fed by Redis Pub/Sub messages from {@code webhook-worker}.
 */
@Service
public class DeliverySseService implements MessageListener {

    private static final Logger log = LoggerFactory.getLogger(DeliverySseService.class);
    private static final long DEFAULT_TIMEOUT_MS = 30 * 60 * 1000L;

    private final ObjectMapper objectMapper;
    private final ConcurrentHashMap<UUID, CopyOnWriteArrayList<SseEmitter>> emittersByApp = new ConcurrentHashMap<>();

    public DeliverySseService(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    public SseEmitter subscribe(UUID applicationId) {
        SseEmitter emitter = new SseEmitter(DEFAULT_TIMEOUT_MS);
        emittersByApp.computeIfAbsent(applicationId, id -> new CopyOnWriteArrayList<>()).add(emitter);

        Runnable cleanup = () -> removeEmitter(applicationId, emitter);
        emitter.onCompletion(cleanup);
        emitter.onTimeout(cleanup);
        emitter.onError(ex -> cleanup.run());
        return emitter;
    }

    public void broadcast(DeliveryEventUpdate update) {
        List<SseEmitter> emitters = emittersByApp.get(update.applicationId());
        if (emitters == null || emitters.isEmpty()) {
            return;
        }
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event()
                        .name("delivery-update")
                        .id(update.deliveryId().toString())
                        .data(update, MediaType.APPLICATION_JSON));
            } catch (Exception ex) {
                removeEmitter(update.applicationId(), emitter);
            }
        }
    }

    @Override
    public void onMessage(Message message, byte[] pattern) {
        try {
            String payload = new String(message.getBody(), StandardCharsets.UTF_8);
            DeliveryEventUpdate update = objectMapper.readValue(payload, DeliveryEventUpdate.class);
            broadcast(update);
        } catch (Exception ex) {
            log.warn("Failed to process Redis SSE message: {}", ex.getMessage());
        }
    }

    public int activeSubscribers(UUID applicationId) {
        List<SseEmitter> list = emittersByApp.get(applicationId);
        return list == null ? 0 : list.size();
    }

    private void removeEmitter(UUID applicationId, SseEmitter emitter) {
        CopyOnWriteArrayList<SseEmitter> list = emittersByApp.get(applicationId);
        if (list != null) {
            list.remove(emitter);
            if (list.isEmpty()) {
                emittersByApp.remove(applicationId, list);
            }
        }
    }
}
