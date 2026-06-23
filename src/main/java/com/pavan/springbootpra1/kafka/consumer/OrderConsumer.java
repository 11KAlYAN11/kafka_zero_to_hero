package com.pavan.springbootpra1.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * KAFKA CONCEPT: Consumer
 * --------------------------
 * A Consumer READS (subscribes to) messages from a Kafka Topic.
 *
 * @KafkaListener → Spring annotation that marks this method as a Kafka consumer.
 *                  It runs in a background thread automatically when messages arrive.
 *
 * Consumer Group (groupId):
 *  - All consumers with the SAME groupId share the work (each gets different partitions).
 *  - All consumers with DIFFERENT groupId all get ALL messages independently.
 *
 * Interview Q: What is a Consumer Group?
 * Answer: A logical group of consumers that cooperate to consume a topic.
 *         Kafka assigns each partition to exactly ONE consumer in the group.
 *         This enables parallel processing.
 *         Example: Topic has 3 partitions + group has 3 consumers → each consumer handles 1 partition.
 *
 * Interview Q: What is offset in Kafka?
 * Answer: A unique sequential ID for each message within a partition.
 *         Consumers track their position (offset) so they know where to resume after restart.
 *
 * Interview Q: What does auto-offset-reset=earliest mean?
 * Answer: If a consumer group has NO committed offset (fresh start), it reads
 *         from the very beginning of the topic. 'latest' would skip old messages.
 */
@Service
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);
    private static final DateTimeFormatter FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    // ── In-memory store for the UI dashboard (last 100 orders) ──
    private final List<Map<String, Object>> receivedOrders = new CopyOnWriteArrayList<>();

    // ── SSE emitters: one per browser tab watching the live stream ──
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    // ─────────────────────────────────────────────────────────────
    @KafkaListener(topics = "order-topic", groupId = "order-group")
    public void consumeOrder(ConsumerRecord<String, String> record) {

        log.info("📥 [CONSUMER] New message received!");
        log.info("   ├── Topic     : {}", record.topic());
        log.info("   ├── Partition : {}", record.partition());
        log.info("   ├── Offset    : {}", record.offset());
        log.info("   ├── Key       : {}", record.key());
        log.info("   └── Value     : {}", record.value());

        // Build an event object for the UI
        Map<String, Object> event = new LinkedHashMap<>();
        event.put("time",      LocalDateTime.now().format(FMT));
        event.put("topic",     record.topic());
        event.put("partition", record.partition());
        event.put("offset",    record.offset());
        event.put("key",       record.key());
        event.put("value",     record.value());

        // Keep last 100 orders
        receivedOrders.add(0, event);
        if (receivedOrders.size() > 100) receivedOrders.remove(receivedOrders.size() - 1);

        // Push live event to all connected browser tabs via SSE
        pushToSseClients(event);

        processOrder(record.key(), record.value());
    }

    private void processOrder(String orderId, String message) {
        log.info("⚙️  [CONSUMER] Processing order '{}' → {}", orderId, message);
        log.info("🎉 [CONSUMER] Order '{}' processed successfully!", orderId);
    }

    // ── Called by OrderController to get history ──
    public List<Map<String, Object>> getReceivedOrders() {
        return new ArrayList<>(receivedOrders);
    }

    // ── Called by OrderController when browser opens /api/orders/stream ──
    public SseEmitter addEmitter() {
        SseEmitter emitter = new SseEmitter(0L); // 0 = no timeout
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(()    -> emitters.remove(emitter));
        emitter.onError(e      -> emitters.remove(emitter));
        return emitter;
    }

    private void pushToSseClients(Map<String, Object> event) {
        // Build a simple JSON string manually (no extra dependency needed)
        String json = toJson(event);
        List<SseEmitter> dead = new ArrayList<>();
        for (SseEmitter emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("order").data(json));
            } catch (IOException e) {
                dead.add(emitter);
            }
        }
        emitters.removeAll(dead);
    }

    /** Tiny helper – converts the map to a JSON string without Jackson */
    private String toJson(Map<String, Object> map) {
        StringBuilder sb = new StringBuilder("{");
        map.forEach((k, v) -> {
            sb.append("\"").append(k).append("\":");
            if (v instanceof Number) sb.append(v);
            else sb.append("\"").append(v.toString().replace("\"", "\\\"")).append("\"");
            sb.append(",");
        });
        if (sb.charAt(sb.length() - 1) == ',') sb.deleteCharAt(sb.length() - 1);
        sb.append("}");
        return sb.toString();
    }
}
