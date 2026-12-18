package com.practice.kafka._02_keys_and_partitions;

import com.practice.kafka.common.KafkaConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Properties;

/**
 * Lesson 2B: Partition Assignment & Rebalancing
 *
 * Experiment to try:
 * 1. Start Instance 1 -> it gets assigned ALL 3 partitions [0, 1, 2].
 * 2. Start Instance 2 in a second terminal -> watch Kafka REBALANCE!
 *    Instance 1 loses 1 or 2 partitions; Instance 2 picks them up.
 * 3. Start Instance 3 -> each consumer owns exactly 1 partition!
 * 4. Start Instance 4 -> it sits IDLE (max parallelism = number of partitions!).
 */
public class PartitionAwareConsumer {

    public static void main(String[] args) {
        String instanceName = args.length > 0 ? args[0] : "consumer-" + (System.currentTimeMillis() % 1000);
        String groupId = "rebalance-demo-group";

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
        // CooperativeStickyAssignor reduces "stop-the-world" pauses during rebalances
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG,
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");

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

        ConsumerRebalanceListener listener = new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                if (!partitions.isEmpty()) {
                    System.out.printf("[%s] REVOKED  partitions: %s%n", instanceName, partitions);
                }
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                System.out.printf("[%s] ASSIGNED partitions: %s%n", instanceName, partitions);
            }
        };

        try {
            consumer.subscribe(Collections.singletonList(KafkaConfig.TOPIC_HELLO), listener);
            System.out.printf("[%s] Joined group '%s'. Waiting for messages (run KeyedProducer in another tab)...%n",
                    instanceName, groupId);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("[%s] p=%d off=%d key=%s value='%s'%n",
                            instanceName, record.partition(), record.offset(), record.key(), record.value());
                }
            }
        } catch (WakeupException expected) {
            // Clean exit
        } finally {
            consumer.close();
            System.out.printf("[%s] Left group cleanly.%n", instanceName);
        }
    }
}
