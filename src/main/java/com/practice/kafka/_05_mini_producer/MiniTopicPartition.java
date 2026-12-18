package com.practice.kafka._05_mini_producer;

import java.util.Objects;

/**
 * Immutable (topic, partition) key used inside MiniRecordAccumulator's map.
 */
public final class MiniTopicPartition {

    private final String topic;
    private final int partition;

    public MiniTopicPartition(String topic, int partition) {
        this.topic = Objects.requireNonNull(topic, "topic must not be null");
        this.partition = partition;
    }

    public String topic() {
        return topic;
    }

    public int partition() {
        return partition;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof MiniTopicPartition)) return false;
        MiniTopicPartition that = (MiniTopicPartition) o;
        return partition == that.partition && topic.equals(that.topic);
    }

    @Override
    public int hashCode() {
        return Objects.hash(topic, partition);
    }

    @Override
    public String toString() {
        return topic + "-" + partition;
    }
}
