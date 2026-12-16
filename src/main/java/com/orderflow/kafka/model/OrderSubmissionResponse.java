package com.orderflow.kafka.model;

/**
 * API response returned when an order event is accepted for asynchronous processing.
 */
public record OrderSubmissionResponse(
        String orderId,
        String status,
        String message
) {
}
