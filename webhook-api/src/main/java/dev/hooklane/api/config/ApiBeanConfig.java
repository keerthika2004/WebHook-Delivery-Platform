package dev.hooklane.api.config;

import dev.hooklane.common.kafka.WebhookTopics;
import dev.hooklane.common.security.UrlSafetyValidator;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class ApiBeanConfig {

    @Bean
    public UrlSafetyValidator urlSafetyValidator(ApiProperties properties) {
        return new UrlSafetyValidator(properties.allowPrivateWebhookUrls());
    }

    @Bean
    public NewTopic deliveriesMainTopic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_MAIN)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }

    @Bean
    public NewTopic deliveriesRetry0Topic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_RETRY_0)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }

    @Bean
    public NewTopic deliveriesRetry1Topic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_RETRY_1)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }

    @Bean
    public NewTopic deliveriesRetry2Topic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_RETRY_2)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }

    @Bean
    public NewTopic deliveriesRetry3Topic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_RETRY_3)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }

    @Bean
    public NewTopic deliveriesRetry4Topic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_RETRY_4)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }

    @Bean
    public NewTopic deliveriesDltTopic(ApiProperties p) {
        return TopicBuilder.name(WebhookTopics.DELIVERIES_DLT)
                .partitions(p.kafkaPartitions()).replicas(p.kafkaReplicas()).build();
    }
}
