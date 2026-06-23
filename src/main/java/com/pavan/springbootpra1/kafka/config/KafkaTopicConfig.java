package com.pavan.springbootpra1.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.hibernate.query.Order;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * KAFKA CONCEPT: Topic Configuration
 * ------------------------------------
 * A Topic is like a "channel" or "table" in Kafka.
 * Producers write to topics, Consumers read from topics.
 *
 * Partitions  → Allow parallel processing. More partitions = more throughput.
 * Replicas    → Copies of each partition for fault tolerance.
 *               (For local dev, 1 replica is fine)
 *
 * Interview Q: What is a Kafka Topic?
 * Answer: A topic is a named stream of records. It is split into partitions
 *         for scalability. Each partition is an ordered, immutable log.
 */
@Configuration
public class KafkaTopicConfig {

    public static final String ORDER_TOPIC = "order-topic";

    @Bean
    public NewTopic orderTopic() {
        return TopicBuilder.name(ORDER_TOPIC)
                .partitions(3)   // 3 partitions → 3 consumers can work in parallel
                .replicas(1)     // 1 replica (use 3 in production)
                .build();
    }
}




