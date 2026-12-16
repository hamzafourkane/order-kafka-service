package com.orderflow.kafka.producer;

import com.orderflow.kafka.model.OrderEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.CompletableFuture;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderEventProducerTest {

    @Mock
    private KafkaTemplate<String, OrderEvent> kafkaTemplate;

    private OrderEventProducer producer;

    @BeforeEach
    void setUp() {
        producer = new OrderEventProducer(kafkaTemplate);
        ReflectionTestUtils.setField(producer, "ordersTopic", "orders.created");
    }

    @Test
    void publishOrderCreated_sendsEventWithOrderIdAsKey() {
        OrderEvent event = OrderEvent.builder()
                .id("ORD-2001")
                .product("Mechanical Keyboard")
                .quantity(5)
                .build();

        ProducerRecord<String, OrderEvent> record = new ProducerRecord<>("orders.created", "ORD-2001", event);
        RecordMetadata metadata = new RecordMetadata(new TopicPartition("orders.created", 1), 0L, 0, 0L, 0, 0);
        SendResult<String, OrderEvent> sendResult = new SendResult<>(record, metadata);

        when(kafkaTemplate.send("orders.created", "ORD-2001", event))
                .thenReturn(CompletableFuture.completedFuture(sendResult));

        producer.publishOrderCreated(event);

        verify(kafkaTemplate).send("orders.created", "ORD-2001", event);
    }
}
