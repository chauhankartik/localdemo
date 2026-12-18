package com.practice.kafka._01_basics;

import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;
import java.util.concurrent.ExecutionException;

/**
 * Lesson 1A: Simple Producer
 *
 * Concepts covered:
 * 1. ProducerConfig & serializers (Kafka only stores raw byte[]!)
 * 2. Asynchronous send with Callback (recommended for high throughput)
 * 3. Synchronous send with .get() (blocks until broker acknowledges)
 * 4. RecordMetadata: topic, partition, offset, timestamp
 * 5. flush() / close() to ensure buffered records are delivered before exit
 */
public class SimpleProducer {

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            // 1. Asynchronous send with callback (no key -> sticky partitioner batches messages)
            for (int i = 1; i <= 5; i++) {
                String value = "hello-async-" + i;
                ProducerRecord<String, String> record = new ProducerRecord<>(KafkaConfig.TOPIC_HELLO, value);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Async send failed: " + exception.getMessage());
                        return;
                    }
                    System.out.printf("[ASYNC] sent='%s' -> topic=%s partition=%d offset=%d%n",
                            value, metadata.topic(), metadata.partition(), metadata.offset());
                });
            }

            // 2. Synchronous send (waits for broker ack before moving to next line)
            String syncValue = "hello-sync-final";
            RecordMetadata metadata = producer
                    .send(new ProducerRecord<>(KafkaConfig.TOPIC_HELLO, syncValue))
                    .get();
            System.out.printf("[SYNC]  sent='%s' -> topic=%s partition=%d offset=%d%n",
                    syncValue, metadata.topic(), metadata.partition(), metadata.offset());

            // Wait for any in-flight async records (try-with-resources also calls close() which flushes)
            producer.flush();
        }
    }
}
