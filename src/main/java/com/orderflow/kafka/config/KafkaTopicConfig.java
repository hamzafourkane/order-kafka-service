package com.orderflow.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Provisions Kafka topics required by the order processing pipeline on startup.
 */
@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic ordersTopic(
            @Value("${app.kafka.topic.orders}") String topicName,
            @Value("${app.kafka.topic.partitions}") int partitions,
            @Value("${app.kafka.topic.replicas}") int replicas
    ) {
        return TopicBuilder.name(topicName)
                .partitions(partitions)
                .replicas(replicas)
                .build();
    }
}
