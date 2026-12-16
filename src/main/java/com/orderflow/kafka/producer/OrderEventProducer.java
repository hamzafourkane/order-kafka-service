package com.orderflow.kafka.producer;

import com.orderflow.kafka.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * Publishes {@link OrderEvent} payloads to the configured Kafka topic using the order ID as the partition key.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderEventProducer {

    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;

    @Value("${app.kafka.topic.orders}")
    private String ordersTopic;

    public void publishOrderCreated(OrderEvent orderEvent) {
        kafkaTemplate.send(ordersTopic, orderEvent.getId(), orderEvent)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish order event id={}", orderEvent.getId(), ex);
                        return;
                    }
                    var metadata = result.getRecordMetadata();
                    log.info("Order event published: id={}, product={}, quantity={}, topic={}, partition={}, offset={}",
                            orderEvent.getId(),
                            orderEvent.getProduct(),
                            orderEvent.getQuantity(),
                            metadata.topic(),
                            metadata.partition(),
                            metadata.offset());
                });
    }
}
