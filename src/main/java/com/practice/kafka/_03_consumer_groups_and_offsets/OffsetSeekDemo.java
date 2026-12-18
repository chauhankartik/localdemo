package com.practice.kafka._03_consumer_groups_and_offsets;

import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

/**
 * Lesson 3B: Replaying Messages with assign() and seek()
 *
 * Unlike traditional queues (RabbitMQ/SQS) where reading deletes the message,
 * Kafka retains messages on disk as an append-only log!
 * You can rewind to ANY offset and replay historical events (e.g., to rebuild a cache or recover from a bug).
 *
 * Optional args: <partition> <startOffset>   (defaults: partition=0, offset=0)
 */
public class OffsetSeekDemo {

    public static void main(String[] args) {
        int partitionNum = args.length > 0 ? Integer.parseInt(args[0]) : 0;
        long startOffset = args.length > 1 ? Long.parseLong(args[1]) : 0L;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        // No group.id needed when using manual assign() + seek()

        TopicPartition target = new TopicPartition(KafkaConfig.TOPIC_HELLO, partitionNum);

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.assign(Collections.singletonList(target));
            consumer.seek(target, startOffset);

            System.out.printf("Replaying %s starting at offset %d...%n", target, startOffset);

            int readCount = 0;
            int emptyPolls = 0;
            while (emptyPolls < 3) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    emptyPolls++;
                    continue;
                }
                emptyPolls = 0;
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("REPLAY p=%d off=%d key=%s value='%s'%n",
                            record.partition(), record.offset(), record.key(), record.value());
                    readCount++;
                }
            }
            System.out.printf("Done. Replayed %d record(s).%n", readCount);
        }
    }
}
