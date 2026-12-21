# Order Kafka Service

Event-driven asynchronous order processing microservice built with **Spring Boot**, **Spring Kafka**, and **Apache Kafka**.

## Follow an order

```mermaid
flowchart LR
  A[POST /api/v1/orders] --> B[OrderEventProducer]
  B -->|order ID as key| C[orders.created]
  C --> D[inventory-service-group]
  C --> E[notification-service-group]
```

Send one request from **API Usage**, then check both consumer logs for the same order ID. The groups advance their offsets independently. HTTP acceptance alone does not establish that either consumer has finished.

Use JDK 21. Run `mvn test` for the controller, producer and topic configuration tests before trying the broker walkthrough.

## Overview

When a client submits an order through the REST API, the service immediately acknowledges the request (`202 Accepted`) and publishes an `OrderEvent` to an Apache Kafka topic. Downstream services consume events independently and asynchronously:

* **Publish / Subscribe across domains:** `inventory-service-group` and `notification-service-group` each receive every order event independently.
* **Partition-level load balancing:** `InventoryConsumer` runs with `concurrency = 2` across a 3-partition topic (`orders.created`), distributing partition processing across concurrent worker threads while preserving per-order ordering via the `id` partition key.

```mermaid
flowchart LR
    Client["REST Client"] -->|POST /api/v1/orders| API["OrderController (202 Accepted)"]
    API --> Producer["OrderEventProducer"]
    Producer -->|Key = orderId| Topic["Kafka Topic: orders.created (3 Partitions)"]
    Topic -->|Consumer Group: inventory-service-group, concurrency=2| Inv["InventoryConsumer"]
    Topic -->|Consumer Group: notification-service-group| Notif["NotificationConsumer"]
```

## Tech Stack

* **Java 21**
* **Spring Boot 4.1.2** (`spring-boot-starter-webmvc`, `spring-boot-starter-kafka`)
* **Apache Kafka & ZooKeeper** (`confluentinc/cp-kafka:7.5.0`, `confluentinc/cp-zookeeper:7.5.0`)
* **Jackson & Lombok**
* **JUnit 5, Mockito & MockMvc**
* **Docker & Docker Compose**

## Project Structure

```text
├── docker-compose.yml
├── pom.xml
└── src
    ├── main
    │   ├── java/com/orderflow/kafka
    │   │   ├── OrderKafkaServiceApplication.java
    │   │   ├── config/KafkaTopicConfig.java
    │   │   ├── consumer/
    │   │   │   ├── InventoryConsumer.java
    │   │   │   └── NotificationConsumer.java
    │   │   ├── controller/OrderController.java
    │   │   ├── model/
    │   │   │   ├── OrderEvent.java
    │   │   │   └── OrderSubmissionResponse.java
    │   │   └── producer/OrderEventProducer.java
    │   └── resources/application.properties
    └── test
        └── java/com/orderflow/kafka/...
```

## Getting Started

### Prerequisites

* **JDK 21+**
* **Maven 3.9+**
* **Docker & Docker Compose**

### 1. Start Kafka Infrastructure

```bash
docker compose up -d
```

Verify that both containers are running:

```bash
docker compose ps
```

### 2. Run the Application

```bash
mvn spring-boot:run
```

The API listens on `http://localhost:8081`. You can override the Kafka broker address via `KAFKA_BOOTSTRAP_SERVERS` (defaults to `localhost:9092`).

## API Usage

### Submit an Order

**Endpoint:** `POST /api/v1/orders`

**curl:**

```bash
curl -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"id":"ORD-1001","product":"Laptop Pro 16","quantity":2}'
```

**PowerShell:**

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8081/api/v1/orders `
  -ContentType "application/json" `
  -Body '{"id":"ORD-1001","product":"Laptop Pro 16","quantity":2}'
```

**Response (`202 Accepted`):**

```json
{
  "orderId": "ORD-1001",
  "status": "ACCEPTED",
  "message": "Order event queued for asynchronous processing"
}
```

Submit a second order with a different key to observe partition distribution across `InventoryConsumer` workers:

```bash
curl -X POST http://localhost:8081/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"id":"ORD-1002","product":"Wireless Mouse","quantity":5}'
```

Invalid payloads (missing `id`, blank `product`, or `quantity <= 0`) return `400 Bad Request` without publishing to Kafka.

## Kafka CLI Inspection

Describe topic partitions, leaders, and replicas:

```bash
docker exec orderflow-kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic orders.created
```

Inspect consumer group partition assignments and lag:

```bash
docker exec orderflow-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group inventory-service-group
docker exec orderflow-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group notification-service-group
```

## Running Tests

```bash
mvn test
```

## Stopping Services

```bash
docker compose down
```
