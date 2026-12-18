package com.practice.kafka._03_consumer_groups_and_offsets;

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
 * Lesson 3A: Manual Offset Commits (At-Least-Once Processing)
 *
 * Why disable auto-commit?
 * - With enable.auto.commit=true (default every 5s), Kafka may commit an offset
 *   BEFORE your DB write finishes. If your service crashes -> DATA LOSS (at-most-once).
 * - With enable.auto.commit=false, you commit ONLY AFTER processing succeeds.
 *   If your service crashes before committing -> the message is REDELIVERED (at-least-once).
 *   Therefore, consumers should always be IDEMPOTENT (safe to process the same message twice).
 *
 * Best practice: commitAsync() inside the loop for throughput, commitSync() in finally before close().
 */
public class ManualCommitConsumer {

    public static void main(String[] args) {
        String groupId = "manual-commit-group";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        // Control batch size per poll so slow processing doesn't trigger max.poll.interval.ms timeout
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "10");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            consumer.subscribe(Collections.singletonList(KafkaConfig.TOPIC_HELLO));
            System.out.printf("Started manual-commit consumer in group '%s'. Press Ctrl+C to stop.%n", groupId);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    processBusinessLogic(record);
                }

                // Only reached if the ENTIRE batch processed successfully
                consumer.commitAsync((offsets, exception) -> {
                    if (exception != null) {
                        System.err.println("Async commit failed: " + exception.getMessage());
                    } else {
                        System.out.println("Committed offsets: " + offsets);
                    }
                });
            }
        } catch (WakeupException expected) {
            // Shutdown in progress
        } finally {
            try {
                // Synchronous commit guarantees final offsets are persisted before exit
                consumer.commitSync();
            } finally {
                consumer.close();
                System.out.println("Consumer closed cleanly.");
            }
        }
    }

    private static void processBusinessLogic(ConsumerRecord<String, String> record) {
        System.out.printf("Processed p=%d off=%d key=%s value='%s'%n",
                record.partition(), record.offset(), record.key(), record.value());
    }
}
