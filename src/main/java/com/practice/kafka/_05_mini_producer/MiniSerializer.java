package com.practice.kafka._05_mini_producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;

/**
 * Mirrors org.apache.kafka.common.serialization.Serializer<T>.
 * Kafka brokers only store raw byte[] — serializers run on the caller thread
 * BEFORE acquiring any accumulator lock.
 */
@FunctionalInterface
public interface MiniSerializer<T> {

    byte[] serialize(String topic, T data);

    /** UTF-8 String serializer (null stays null so null keys/tombstones are preserved). */
    static MiniSerializer<String> stringSerializer() {
        return (topic, data) -> data == null ? null : data.getBytes(StandardCharsets.UTF_8);
    }

    /** Jackson JSON serializer for arbitrary POJOs. */
    static <T> MiniSerializer<T> jsonSerializer() {
        ObjectMapper mapper = new ObjectMapper();
        return (topic, data) -> {
            if (data == null) {
                return null;
            }
            try {
                return mapper.writeValueAsBytes(data);
            } catch (JsonProcessingException e) {
                throw new IllegalArgumentException("Failed to serialize value for topic " + topic, e);
            }
        };
    }
}
