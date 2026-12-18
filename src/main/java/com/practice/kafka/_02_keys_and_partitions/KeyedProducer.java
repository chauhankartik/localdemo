package com.practice.kafka._02_keys_and_partitions;

import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

/**
 * Lesson 2A: Keys & Partitions
 *
 * Key insight:
 * - Kafka guarantees message ordering ONLY WITHIN A SINGLE PARTITION, not across the whole topic.
 * - When you send a message WITH a key (e.g., userId), Kafka hashes the key (murmur2) modulo
 *   the partition count. Therefore, ALL events for the same key go to the SAME partition!
 *
 * Watch the output: every event for "user-A" lands on the same partition, every time.
 */
public class KeyedProducer {

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());

        String[] users = {"user-A", "user-B", "user-C", "user-D"};

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int eventNum = 1; eventNum <= 3; eventNum++) {
                for (String user : users) {
                    String value = "event-" + eventNum + " for " + user;
                    ProducerRecord<String, String> record =
                            new ProducerRecord<>(KafkaConfig.TOPIC_HELLO, user, value);

                    producer.send(record, (metadata, ex) -> {
                        if (ex != null) {
                            System.err.println("Send failed: " + ex.getMessage());
                            return;
                        }
                        System.out.printf("key=%-7s -> partition=%d offset=%d | '%s'%n",
                                user, metadata.partition(), metadata.offset(), value);
                    });
                }
            }
            producer.flush();
        }
    }
}
