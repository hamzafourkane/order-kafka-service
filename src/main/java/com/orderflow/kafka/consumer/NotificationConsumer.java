package com.orderflow.kafka.consumer;

import com.orderflow.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

/**
 * Consumes order events in an independent consumer group to dispatch customer notifications.
 */
@Service
@Slf4j
public class NotificationConsumer {

    @KafkaListener(
            topics = "${app.kafka.topic.orders}",
            groupId = "${app.kafka.groups.notification}"
    )
    public void handleOrderCreated(
            OrderEvent orderEvent,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset
    ) {
        log.info("[Notification Service | partition={} | offset={}] Dispatching order confirmation for '{}' (orderId={})",
                partition,
                offset,
                orderEvent.getProduct(),
                orderEvent.getId());
    }
}
