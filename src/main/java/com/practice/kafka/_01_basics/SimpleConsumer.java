package com.practice.kafka._01_basics;

import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Lesson 1B: Simple Consumer
 *
 * Concepts covered:
 * 1. Consumer Group ID (tracks which offsets this group has read)
 * 2. auto.offset.reset = "earliest" (read from beginning if NO committed offset exists for the group)
 *    vs "latest" (default: only read new messages arriving after subscription)
 * 3. The poll() loop (Kafka consumers are PULL-based!)
 * 4. Graceful shutdown using consumer.wakeup() from a JVM shutdown hook
 */
public class SimpleConsumer {

    public static void main(String[] args) {
        String groupId = "hello-basic-group";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        Thread mainThread = Thread.currentThread();

        // KafkaConsumer is NOT thread-safe, EXCEPT consumer.wakeup().
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("\nShutdown signal received — waking up consumer...");
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            consumer.subscribe(Collections.singletonList(KafkaConfig.TOPIC_HELLO));
            System.out.printf("Subscribed to '%s' as group '%s'. Press Ctrl+C to stop.%n",
                    KafkaConfig.TOPIC_HELLO, groupId);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("partition=%d offset=%d key=%s value='%s'%n",
                            record.partition(), record.offset(), record.key(), record.value());
                }
            }
        } catch (WakeupException expected) {
            // Expected on Ctrl+C shutdown
        } finally {
            consumer.close(); // Commits offsets (if auto-commit) and leaves consumer group cleanly
            System.out.println("Consumer closed cleanly.");
        }
    }
}
