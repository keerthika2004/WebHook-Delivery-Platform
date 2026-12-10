package dev.hooklane.worker.resilience;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisTokenBucketRateLimiterTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Test
    void enforcesTokenBucketAndFailsOpenOnRedisError() {
        RedisTokenBucketRateLimiter limiter = new RedisTokenBucketRateLimiter(redisTemplate);
        UUID epId = UUID.randomUUID();

        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any())).thenReturn(1L);
        assertThat(limiter.tryConsume(epId, 50)).isTrue();

        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any())).thenReturn(0L);
        assertThat(limiter.tryConsume(epId, 50)).isFalse();

        // Unlimited when <= 0
        assertThat(limiter.tryConsume(epId, 0)).isTrue();

        // Redis outage -> fail open
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any())).thenThrow(new RuntimeException("timeout"));
        assertThat(limiter.tryConsume(epId, 50)).isTrue();
    }
}
