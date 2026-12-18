package com.practice.kafka._05_mini_producer;

import java.util.Objects;

/**
 * Mirrors org.apache.kafka.clients.producer.ProducerRecord<K, V>.
 */
public final class MiniProducerRecord<K, V> {

    private final String topic;
    private final Integer partition;
    private final K key;
    private final V value;
    private final long timestamp;

    public MiniProducerRecord(String topic, V value) {
        this(topic, null, null, value, System.currentTimeMillis());
    }

    public MiniProducerRecord(String topic, K key, V value) {
        this(topic, null, key, value, System.currentTimeMillis());
    }

    public MiniProducerRecord(String topic, Integer partition, K key, V value, long timestamp) {
        this.topic = Objects.requireNonNull(topic, "topic must not be null");
        this.partition = partition;
        this.key = key;
        this.value = value;
        this.timestamp = timestamp;
    }

    public String topic() {
        return topic;
    }

    public Integer partition() {
        return partition;
    }

    public K key() {
        return key;
    }

    public V value() {
        return value;
    }

    public long timestamp() {
        return timestamp;
    }
}
