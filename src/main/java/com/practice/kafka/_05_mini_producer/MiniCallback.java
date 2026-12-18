package com.practice.kafka._05_mini_producer;

/**
 * Mirrors org.apache.kafka.clients.producer.Callback.
 * Runs on the Sender background thread — keep implementations fast & non-blocking!
 */
@FunctionalInterface
public interface MiniCallback {
    void onCompletion(MiniRecordMetadata metadata, Exception exception);
}
