package com.practice.kafka._05_mini_producer;

/**
 * Mirrors org.apache.kafka.clients.producer.RecordMetadata.
 */
public final class MiniRecordMetadata {

    private final String topic;
    private final int partition;
    private final long offset;
    private final int serializedKeySize;
    private final int serializedValueSize;
    private final long timestamp;

    public MiniRecordMetadata(String topic,
                              int partition,
                              long offset,
                              int serializedKeySize,
                              int serializedValueSize,
                              long timestamp) {
        this.topic = topic;
        this.partition = partition;
        this.offset = offset;
        this.serializedKeySize = serializedKeySize;
        this.serializedValueSize = serializedValueSize;
        this.timestamp = timestamp;
    }

    public String topic() {
        return topic;
    }

    public int partition() {
        return partition;
    }

    public long offset() {
        return offset;
    }

    public int serializedKeySize() {
        return serializedKeySize;
    }

    public int serializedValueSize() {
        return serializedValueSize;
    }

    public long timestamp() {
        return timestamp;
    }

    @Override
    public String toString() {
        return topic + "-" + partition + "@" + offset
                + " (keyBytes=" + serializedKeySize + ", valBytes=" + serializedValueSize + ")";
    }
}
