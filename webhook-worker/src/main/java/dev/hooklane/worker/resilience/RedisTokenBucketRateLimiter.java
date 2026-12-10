package dev.hooklane.worker.resilience;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.UUID;

/**
 * Distributed per-endpoint Token-Bucket rate limiter implemented via an atomic Redis Lua script.
 */
@Component
public class RedisTokenBucketRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(RedisTokenBucketRateLimiter.class);
    private static final String KEY_PREFIX = "hooklane:rl:";

    private static final DefaultRedisScript<Long> TOKEN_BUCKET_SCRIPT = new DefaultRedisScript<>("""
            local rate = tonumber(ARGV[1])
            local capacity = tonumber(ARGV[2])
            local nowMs = tonumber(ARGV[3])
            local data = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
            local tokens = tonumber(data[1])
            local lastTs = tonumber(data[2])
            if not tokens or not lastTs then
                tokens = capacity
                lastTs = nowMs
            else
                local elapsedSec = math.max(0, nowMs - lastTs) / 1000.0
                tokens = math.min(capacity, tokens + (elapsedSec * rate))
                lastTs = nowMs
            end
            if tokens >= 1.0 then
                tokens = tokens - 1.0
                redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(lastTs))
                redis.call('PEXPIRE', KEYS[1], 10000)
                return 1
            else
                redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(lastTs))
                redis.call('PEXPIRE', KEYS[1], 10000)
                return 0
            end
            """, Long.class);

    private final StringRedisTemplate redisTemplate;

    public RedisTokenBucketRateLimiter(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public boolean tryConsume(UUID endpointId, int rateLimitPerSec) {
        if (rateLimitPerSec <= 0) {
            return true;
        }
        int capacity = Math.max(rateLimitPerSec, 1);
        try {
            Long allowed = redisTemplate.execute(
                    TOKEN_BUCKET_SCRIPT,
                    List.of(KEY_PREFIX + endpointId),
                    String.valueOf(rateLimitPerSec),
                    String.valueOf(capacity),
                    String.valueOf(System.currentTimeMillis())
            );
            return allowed == null || allowed == 1L;
        } catch (Exception ex) {
            log.warn("Redis unavailable during rate-limit check for {}; allowing request: {}", endpointId, ex.getMessage());
            return true;
        }
    }
}
