package com.practice.kafka.common;

/**
 * Centralized constants shared across all Kafka practice examples.
 */
public final class KafkaConfig {

    public static final String BOOTSTRAP_SERVERS = "localhost:9092";

    public static final String TOPIC_HELLO = "hello-kafka";
    public static final String TOPIC_ORDERS = "orders-events";
    public static final String TOPIC_ORDERS_DLQ = "orders-dlq";

    public static final int DEFAULT_PARTITIONS = 3;
    public static final short DEFAULT_REPLICATION_FACTOR = 1;

    private KafkaConfig() {
        // Utility class
    }
}
