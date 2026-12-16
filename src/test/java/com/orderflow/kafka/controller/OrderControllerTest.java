package com.orderflow.kafka.controller;

import com.orderflow.kafka.model.OrderEvent;
import com.orderflow.kafka.producer.OrderEventProducer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@ExtendWith(MockitoExtension.class)
class OrderControllerTest {

    private MockMvc mockMvc;

    @Mock
    private OrderEventProducer orderEventProducer;

    @BeforeEach
    void setUp() {
        mockMvc = MockMvcBuilders.standaloneSetup(new OrderController(orderEventProducer)).build();
    }

    @Test
    void submitOrder_validPayload_returnsAcceptedAndPublishesEvent() throws Exception {
        String payload = """
                {
                  "id": "ORD-1001",
                  "product": "Laptop Pro 16",
                  "quantity": 2
                }
                """;

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.orderId").value("ORD-1001"))
                .andExpect(jsonPath("$.status").value("ACCEPTED"));

        verify(orderEventProducer).publishOrderCreated(
                OrderEvent.builder()
                        .id("ORD-1001")
                        .product("Laptop Pro 16")
                        .quantity(2)
                        .build()
        );
    }

    @Test
    void submitOrder_invalidQuantity_returnsBadRequestWithoutPublishing() throws Exception {
        String payload = """
                {
                  "id": "ORD-1002",
                  "product": "Laptop Pro 16",
                  "quantity": 0
                }
                """;

        mockMvc.perform(post("/api/v1/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(payload))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.status").value("REJECTED"));

        verifyNoInteractions(orderEventProducer);
    }
}
