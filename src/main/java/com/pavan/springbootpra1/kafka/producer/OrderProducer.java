package com.pavan.springbootpra1.kafka.producer;

import com.pavan.springbootpra1.kafka.config.KafkaTopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

/**
 * KAFKA CONCEPT: Producer
 * --------------------------
 * A Producer SENDS (publishes) messages to a Kafka Topic.
 *
 * Key Concepts:
 *  - KEY   → Used to decide WHICH PARTITION the message goes to.
 *             Same key = Same partition = Ordered delivery for that key.
 *  - VALUE → The actual message/data payload.
 *
 * KafkaTemplate → Spring's helper class to send messages easily.
 *
 * Interview Q: How does Kafka decide which partition a message goes to?
 * Answer: By hashing the KEY. Same key always goes to the same partition,
 *         guaranteeing order per key. No key = round-robin across partitions.
 *
 * Interview Q: Is Kafka send synchronous or asynchronous?
 * Answer: By default async. We use CompletableFuture to handle success/failure callbacks.
 */
@Service
public class OrderProducer {

    private static final Logger log = LoggerFactory.getLogger(OrderProducer.class);

    // KafkaTemplate<KEY_TYPE, VALUE_TYPE>
    private final KafkaTemplate<String, String> kafkaTemplate;

    public OrderProducer(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendOrder(String orderId, String orderMessage) {
        log.info("📤 [PRODUCER] Sending to topic='{}' | key='{}' | message='{}'",
                KafkaTopicConfig.ORDER_TOPIC, orderId, orderMessage);

        // send(topic, key, value)
        // KEY = orderId → guarantees all events for same order go to same partition (ordered)
        CompletableFuture<SendResult<String, String>> future =
                kafkaTemplate.send(KafkaTopicConfig.ORDER_TOPIC, orderId, orderMessage);

        // Callback: runs when Kafka broker acknowledges the message
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("✅ [PRODUCER] Message delivered! | offset={} | partition={}",
                        result.getRecordMetadata().offset(),
                        result.getRecordMetadata().partition());
            } else {
                log.error("❌ [PRODUCER] Failed to send message: {}", ex.getMessage());
            }
        });
    }
}

