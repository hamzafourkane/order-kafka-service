package com.orderflow.kafka.consumer;

import com.orderflow.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

/**
 * Consumes order events within the inventory consumer group using concurrent workers to balance partition load.
 */
@Service
@Slf4j
public class InventoryConsumer {

    @KafkaListener(
            topics = "${app.kafka.topic.orders}",
            groupId = "${app.kafka.groups.inventory}",
            concurrency = "2"
    )
    public void handleOrderCreated(
            OrderEvent orderEvent,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info("[Inventory Service | worker={} | partition={} | offset={}] Reserving {} unit(s) of '{}' (orderId={})",
                Thread.currentThread().getName(),
                partition,
                offset,
                orderEvent.getQuantity(),
                orderEvent.getProduct(),
                orderEvent.getId());
    }
}
