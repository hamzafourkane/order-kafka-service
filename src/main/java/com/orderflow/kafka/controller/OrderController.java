package com.orderflow.kafka.controller;

import com.orderflow.kafka.model.OrderEvent;
import com.orderflow.kafka.model.OrderSubmissionResponse;
import com.orderflow.kafka.producer.OrderEventProducer;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * REST API endpoint for ingesting customer orders asynchronously.
 */
@RestController
@RequestMapping("/api/v1/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderEventProducer orderEventProducer;

    @PostMapping
    public ResponseEntity<OrderSubmissionResponse> submitOrder(@RequestBody OrderEvent orderEvent) {
        if (isInvalid(orderEvent)) {
            return ResponseEntity.badRequest().body(
                    new OrderSubmissionResponse(
                            orderEvent != null ? orderEvent.getId() : null,
                            "REJECTED",
                            "Order id, product, and a positive quantity are required"
                    )
            );
        }

        orderEventProducer.publishOrderCreated(orderEvent);
        return ResponseEntity.accepted().body(
                new OrderSubmissionResponse(
                        orderEvent.getId(),
                        "ACCEPTED",
                        "Order event queued for asynchronous processing"
                )
        );
    }

    private boolean isInvalid(OrderEvent event) {
        return event == null
                || event.getId() == null || event.getId().isBlank()
                || event.getProduct() == null || event.getProduct().isBlank()
                || event.getQuantity() == null || event.getQuantity() <= 0;
    }
}
