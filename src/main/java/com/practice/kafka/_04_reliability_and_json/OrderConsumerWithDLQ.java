package com.practice.kafka._04_reliability_and_json;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Lesson 4B: Consumer Error Handling & Dead Letter Queue (DLQ)
 *
 * Real-world problem:
 * If a consumer throws an exception on one malformed message ("poison pill") and never commits
 * its offset, it will get STUCK retrying that same bad message forever — blocking the whole partition!
 *
 * Solution:
 * Validate/deserialize safely, and if a message is unrecoverable, forward it to a DLQ topic
 * (orders-dlq) with diagnostic headers (original topic, partition, offset, error reason),
 * then commit the offset so healthy messages keep flowing.
 */
public class OrderConsumerWithDLQ {

    public static void main(String[] args) {
        ObjectMapper mapper = new ObjectMapper();
        String groupId = "order-processor-group";

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        Properties dlqProps = new Properties();
        dlqProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        dlqProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        dlqProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        dlqProps.put(ProducerConfig.ACKS_CONFIG, "all");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
        KafkaProducer<String, String> dlqProducer = new KafkaProducer<>(dlqProps);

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
            consumer.subscribe(Collections.singletonList(KafkaConfig.TOPIC_ORDERS));
            System.out.printf("Listening on '%s' (bad records -> '%s'). Press Ctrl+C to stop.%n",
                    KafkaConfig.TOPIC_ORDERS, KafkaConfig.TOPIC_ORDERS_DLQ);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        OrderEvent order = mapper.readValue(record.value(), OrderEvent.class);
                        if (order.getAmount() <= 0) {
                            throw new IllegalArgumentException("Order amount must be positive, got: " + order.getAmount());
                        }
                        System.out.printf("[OK]  Processed %s (p=%d off=%d)%n",
                                order, record.partition(), record.offset());
                    } catch (Exception e) {
                        sendToDlq(dlqProducer, record, e.getMessage());
                    }
                }

                consumer.commitSync();
            }
        } catch (WakeupException expected) {
            // Shutdown cleanly
        } finally {
            consumer.close();
            dlqProducer.close();
            System.out.println("Order consumer & DLQ producer closed cleanly.");
        }
    }

    private static void sendToDlq(KafkaProducer<String, String> dlqProducer,
                                  ConsumerRecord<String, String> failedRecord,
                                  String errorReason) {
        ProducerRecord<String, String> dlqRecord =
                new ProducerRecord<>(KafkaConfig.TOPIC_ORDERS_DLQ, failedRecord.key(), failedRecord.value());
        String safeReason = errorReason != null ? errorReason : "unknown error";
        dlqRecord.headers().add("original-topic", failedRecord.topic().getBytes(StandardCharsets.UTF_8));
        dlqRecord.headers().add("original-partition", String.valueOf(failedRecord.partition()).getBytes(StandardCharsets.UTF_8));
        dlqRecord.headers().add("original-offset", String.valueOf(failedRecord.offset()).getBytes(StandardCharsets.UTF_8));
        dlqRecord.headers().add("error-reason", safeReason.getBytes(StandardCharsets.UTF_8));

        try {
            // Wait synchronously so we never commit the source offset before DLQ persistence succeeds
            org.apache.kafka.clients.producer.RecordMetadata meta = dlqProducer.send(dlqRecord).get();
            System.out.printf("[DLQ] Routed bad record (orig p=%d off=%d) -> %s p=%d off=%d | reason=%s%n",
                    failedRecord.partition(), failedRecord.offset(),
                    meta.topic(), meta.partition(), meta.offset(), safeReason);
        } catch (Exception ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Failed to write poison pill to DLQ", ex);
        }
    }
}
