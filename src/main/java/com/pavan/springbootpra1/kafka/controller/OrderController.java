package com.pavan.springbootpra1.kafka.controller;

import com.pavan.springbootpra1.kafka.consumer.OrderConsumer;
import com.pavan.springbootpra1.kafka.producer.OrderProducer;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * REST API → triggers Kafka Producer + exposes consumed data for the UI
 *
 * Full Flow:
 *   POST /api/orders  →  OrderController  →  OrderProducer  →  [Kafka: order-topic]  →  OrderConsumer
 *
 * Dashboard URLs:
 *   GET  /                         → Live UI dashboard  (index.html)
 *   POST /api/orders               → Send single order
 *   POST /api/orders/bulk          → Send bulk orders
 *   GET  /api/orders/history       → All consumed orders (JSON)
 *   GET  /api/orders/stream        → SSE live stream of incoming orders
 */
@RestController
@RequestMapping("/api/orders")
public class OrderController {

    private final OrderProducer orderProducer;
    private final OrderConsumer orderConsumer;

    public OrderController(OrderProducer orderProducer, OrderConsumer orderConsumer) {
        this.orderProducer = orderProducer;
        this.orderConsumer = orderConsumer;
    }

    /** Place a single order → POST /api/orders?orderId=ORD001&item=Laptop&quantity=2 */
    @PostMapping
    public ResponseEntity<Map<String, Object>> placeOrder(
            @RequestParam String orderId,
            @RequestParam String item,
            @RequestParam(defaultValue = "1") int quantity) {

        String message = String.format(
                "{\"orderId\":\"%s\",\"item\":\"%s\",\"quantity\":%d,\"timestamp\":\"%s\"}",
                orderId, item, quantity, LocalDateTime.now()
        );

        orderProducer.sendOrder(orderId, message);

        Map<String, Object> response = new HashMap<>();
        response.put("status",  "SUCCESS");
        response.put("message", "Order published to Kafka!");
        response.put("orderId", orderId);
        response.put("topic",   "order-topic");
        return ResponseEntity.ok(response);
    }

    /** Send multiple orders to see parallel partition behaviour → POST /api/orders/bulk?count=5 */
    @PostMapping("/bulk")
    public ResponseEntity<Map<String, Object>> placeBulkOrders(
            @RequestParam(defaultValue = "5") int count) {

        for (int i = 1; i <= count; i++) {
            String orderId = "ORD-BULK-" + System.currentTimeMillis() + "-" + i;
            String message = String.format(
                    "{\"orderId\":\"%s\",\"item\":\"Item-%d\",\"quantity\":%d}",
                    orderId, i, i * 2
            );
            orderProducer.sendOrder(orderId, message);
        }

        Map<String, Object> response = new HashMap<>();
        response.put("status",  "SUCCESS");
        response.put("message", count + " orders published to Kafka!");
        response.put("tip",     "Watch the live stream below to see different partitions used!");
        return ResponseEntity.ok(response);
    }

    /**
     * Returns all orders already consumed (history) — used by the dashboard on page load.
     * GET /api/orders/history
     */
    @GetMapping("/history")
    public ResponseEntity<List<Map<String, Object>>> getHistory() {
        return ResponseEntity.ok(orderConsumer.getReceivedOrders());
    }

    /**
     * SSE endpoint — browser subscribes here and receives a push event every time
     * a new order is consumed from Kafka. No polling needed!
     * GET /api/orders/stream
     *
     * Interview Q: What is SSE?
     * Answer: Server-Sent Events — a one-way HTTP stream from server to browser.
     *         Perfect for real-time dashboards without WebSocket complexity.
     */
    @GetMapping(value = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter streamOrders() {
        return orderConsumer.addEmitter();
    }
}
