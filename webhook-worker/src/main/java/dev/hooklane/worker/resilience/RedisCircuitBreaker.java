package dev.hooklane.worker.resilience;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Shared Redis-backed circuit breaker across all {@code webhook-worker} replicas using atomic Lua scripts.
 *
 * <p>States: {@code CLOSED} -> {@code OPEN} (after failure threshold) -> {@code HALF_OPEN} (single probe
 * after cooldown) -> {@code CLOSED} on success or {@code OPEN} on probe failure.
 */
@Component
public class RedisCircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private static final Logger log = LoggerFactory.getLogger(RedisCircuitBreaker.class);
    private static final String KEY_PREFIX = "hooklane:cb:";

    private static final int DEFAULT_FAILURE_THRESHOLD = 5;
    private static final long DEFAULT_WINDOW_SECONDS = 60L;
    private static final long DEFAULT_COOLDOWN_SECONDS = 30L;

    // Atomically checks state and transitions OPEN -> HALF_OPEN (single probe) when cooldown expires.
    private static final DefaultRedisScript<String> ALLOW_SCRIPT = new DefaultRedisScript<>("""
            local state = redis.call('HGET', KEYS[1], 'state')
            if not state or state == 'CLOSED' then
                return 'CLOSED'
            end
            local now = tonumber(ARGV[1])
            local openUntil = tonumber(redis.call('HGET', KEYS[1], 'open_until') or '0')
            if state == 'OPEN' then
                if now >= openUntil then
                    redis.call('HSET', KEYS[1], 'state', 'HALF_OPEN', 'probe_in_flight', '1')
                    redis.call('EXPIRE', KEYS[1], tonumber(ARGV[2]))
                    return 'HALF_OPEN'
                end
                return 'OPEN'
            end
            if state == 'HALF_OPEN' then
                local inFlight = redis.call('HGET', KEYS[1], 'probe_in_flight')
                if inFlight == '1' then
                    return 'OPEN'
                end
                redis.call('HSET', KEYS[1], 'probe_in_flight', '1')
                return 'HALF_OPEN'
            end
            return 'CLOSED'
            """, String.class);

    // Atomically increments failures and opens circuit when threshold reached (or immediately from HALF_OPEN).
    private static final DefaultRedisScript<String> FAILURE_SCRIPT = new DefaultRedisScript<>("""
            local state = redis.call('HGET', KEYS[1], 'state') or 'CLOSED'
            local now = tonumber(ARGV[1])
            local threshold = tonumber(ARGV[2])
            local windowSec = tonumber(ARGV[3])
            local cooldownSec = tonumber(ARGV[4])
            if state == 'HALF_OPEN' then
                redis.call('HSET', KEYS[1], 'state', 'OPEN', 'open_until', tostring(now + cooldownSec), 'probe_in_flight', '0', 'failures', tostring(threshold))
                redis.call('EXPIRE', KEYS[1], cooldownSec + windowSec)
                return 'OPEN'
            end
            local failures = redis.call('HINCRBY', KEYS[1], 'failures', 1)
            if failures >= threshold then
                redis.call('HSET', KEYS[1], 'state', 'OPEN', 'open_until', tostring(now + cooldownSec), 'probe_in_flight', '0')
                redis.call('EXPIRE', KEYS[1], cooldownSec + windowSec)
                return 'OPEN'
            end
            redis.call('HSET', KEYS[1], 'state', 'CLOSED')
            redis.call('EXPIRE', KEYS[1], windowSec)
            return 'CLOSED'
            """, String.class);

    private static final DefaultRedisScript<String> SUCCESS_SCRIPT = new DefaultRedisScript<>("""
            redis.call('DEL', KEYS[1])
            return 'CLOSED'
            """, String.class);

    private final StringRedisTemplate redisTemplate;
    private final int failureThreshold;
    private final long windowSeconds;
    private final long cooldownSeconds;

    @Autowired
    public RedisCircuitBreaker(StringRedisTemplate redisTemplate) {
        this(redisTemplate, DEFAULT_FAILURE_THRESHOLD, DEFAULT_WINDOW_SECONDS, DEFAULT_COOLDOWN_SECONDS);
    }

    public RedisCircuitBreaker(
            StringRedisTemplate redisTemplate,
            int failureThreshold,
            long windowSeconds,
            long cooldownSeconds
    ) {
        this.redisTemplate = redisTemplate;
        this.failureThreshold = failureThreshold;
        this.windowSeconds = windowSeconds;
        this.cooldownSeconds = cooldownSeconds;
    }

    public State checkAndPermit(UUID endpointId) {
        try {
            String state = redisTemplate.execute(
                    ALLOW_SCRIPT,
                    List.of(KEY_PREFIX + endpointId),
                    String.valueOf(Instant.now().getEpochSecond()),
                    String.valueOf(cooldownSeconds + windowSeconds)
            );
            return state == null ? State.CLOSED : State.valueOf(state);
        } catch (Exception ex) {
            log.warn("Redis unavailable during circuit breaker check for {}; failing open: {}", endpointId, ex.getMessage());
            return State.CLOSED;
        }
    }

    public State recordFailure(UUID endpointId) {
        try {
            String state = redisTemplate.execute(
                    FAILURE_SCRIPT,
                    List.of(KEY_PREFIX + endpointId),
                    String.valueOf(Instant.now().getEpochSecond()),
                    String.valueOf(failureThreshold),
                    String.valueOf(windowSeconds),
                    String.valueOf(cooldownSeconds)
            );
            return state == null ? State.CLOSED : State.valueOf(state);
        } catch (Exception ex) {
            log.warn("Redis unavailable during circuit breaker recordFailure for {}: {}", endpointId, ex.getMessage());
            return State.CLOSED;
        }
    }

    public void recordSuccess(UUID endpointId) {
        try {
            redisTemplate.execute(SUCCESS_SCRIPT, List.of(KEY_PREFIX + endpointId));
        } catch (Exception ex) {
            log.warn("Redis unavailable during circuit breaker recordSuccess for {}: {}", endpointId, ex.getMessage());
        }
    }
}
