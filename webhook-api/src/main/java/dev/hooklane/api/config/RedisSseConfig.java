package dev.hooklane.api.config;

import dev.hooklane.api.service.DeliverySseService;
import dev.hooklane.common.kafka.WebhookTopics;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.PatternTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;

@Configuration
public class RedisSseConfig {

    @Bean
    public RedisMessageListenerContainer redisSseListenerContainer(
            RedisConnectionFactory connectionFactory,
            DeliverySseService deliverySseService
    ) {
        RedisMessageListenerContainer container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connectionFactory);
        container.addMessageListener(
                deliverySseService,
                new PatternTopic(WebhookTopics.REDIS_SSE_CHANNEL_PREFIX + "*")
        );
        return container;
    }
}
