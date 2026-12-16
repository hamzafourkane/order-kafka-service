package com.orderflow.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaTopicConfigTest {

    @Test
    void ordersTopic_configuresNamePartitionsAndReplicas() {
        KafkaTopicConfig config = new KafkaTopicConfig();

        NewTopic topic = config.ordersTopic("orders.created", 3, 1);

        assertThat(topic.name()).isEqualTo("orders.created");
        assertThat(topic.numPartitions()).isEqualTo(3);
        assertThat(topic.replicationFactor()).isEqualTo((short) 1);
    }
}
