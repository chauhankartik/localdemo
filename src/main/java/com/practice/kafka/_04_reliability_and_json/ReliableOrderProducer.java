package com.practice.kafka._04_reliability_and_json;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.nio.charset.StandardCharsets;
import java.util.Properties;

/**
 * Lesson 4A: Production-Grade Reliable Producer + JSON + Headers
 *
 * Reliability settings:
 * - acks = "all"              -> leader waits for all in-sync replicas (ISR) to confirm
 * - enable.idempotence = true -> prevents duplicate writes on network retries (uses producerId + seqNum)
 * - compression.type = snappy -> shrinks payload size & saves broker disk/network
 * - linger.ms = 20            -> waits briefly to batch multiple records for higher throughput
 *
 * Notice we intentionally send ONE malformed ("poison pill") message at the end
 * so you can watch OrderConsumerWithDLQ route it safely to the Dead Letter Queue!
 */
public class ReliableOrderProducer {

    public static void main(String[] args) throws JsonProcessingException {
        ObjectMapper mapper = new ObjectMapper();

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        // Durability & exactly-once per partition producer semantics
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, String.valueOf(Integer.MAX_VALUE));
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, "5");

        // Throughput batching (gzip requires no native libs and shrinks JSON payloads well)
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
        props.put(ProducerConfig.LINGER_MS_CONFIG, "20");
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, String.valueOf(32 * 1024));

        OrderEvent[] orders = {
                new OrderEvent("ORD-101", "CUST-1", 49.99, "CREATED", System.currentTimeMillis()),
                new OrderEvent("ORD-102", "CUST-2", 120.50, "CREATED", System.currentTimeMillis()),
                new OrderEvent("ORD-103", "CUST-1", 15.00, "PAID", System.currentTimeMillis()),
                new OrderEvent("ORD-104", "CUST-3", -10.00, "INVALID_AMOUNT", System.currentTimeMillis())
        };

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (OrderEvent order : orders) {
                String json = mapper.writeValueAsString(order);
                // Key by customerId so every order lifecycle event for a customer stays ordered
                ProducerRecord<String, String> record =
                        new ProducerRecord<>(KafkaConfig.TOPIC_ORDERS, order.getCustomerId(), json);
                record.headers().add("source", "order-service".getBytes(StandardCharsets.UTF_8));
                record.headers().add("event-version", "v1".getBytes(StandardCharsets.UTF_8));

                producer.send(record, (meta, ex) -> {
                    if (ex != null) {
                        System.err.println("Failed to send order " + order.getOrderId() + ": " + ex.getMessage());
                    } else {
                        System.out.printf("Sent %s -> p=%d off=%d%n", order.getOrderId(), meta.partition(), meta.offset());
                    }
                });
            }

            // Intentional poison pill (corrupt JSON) to demonstrate DLQ handling in OrderConsumerWithDLQ
            ProducerRecord<String, String> poisonPill =
                    new ProducerRecord<>(KafkaConfig.TOPIC_ORDERS, "CUST-9", "{not-valid-json");
            producer.send(poisonPill, (meta, ex) -> {
                if (ex == null) {
                    System.out.printf("Sent POISON_PILL -> p=%d off=%d%n", meta.partition(), meta.offset());
                }
            });

            producer.flush();
        }
    }
}
