package dev.hooklane.worker.resilience;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisCircuitBreakerTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Test
    void returnsCircuitStatesAndFailsOpenWhenRedisUnavailable() {
        RedisCircuitBreaker cb = new RedisCircuitBreaker(redisTemplate);
        UUID epId = UUID.randomUUID();

        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn("OPEN");
        assertThat(cb.checkAndPermit(epId)).isEqualTo(RedisCircuitBreaker.State.OPEN);

        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenReturn("HALF_OPEN");
        assertThat(cb.checkAndPermit(epId)).isEqualTo(RedisCircuitBreaker.State.HALF_OPEN);

        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any(), any(), any())).thenReturn("OPEN");
        assertThat(cb.recordFailure(epId)).isEqualTo(RedisCircuitBreaker.State.OPEN);

        cb.recordSuccess(epId);
        verify(redisTemplate).execute(any(RedisScript.class), any(List.class));

        // Redis outage -> fails open so healthy endpoints are not blocked
        when(redisTemplate.execute(any(RedisScript.class), anyList(), any(), any())).thenThrow(new RuntimeException("redis down"));
        assertThat(cb.checkAndPermit(epId)).isEqualTo(RedisCircuitBreaker.State.CLOSED);
    }
}
