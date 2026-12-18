package com.practice.kafka.common;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.Arrays;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

/**
 * Lesson 0: Programmatically creates the practice topics using AdminClient.
 *
 * Notice we set auto.create.topics.enable=false in docker-compose.yml on purpose —
 * in production you should explicitly control partition counts and replication factors.
 */
public class TopicSetup {

    public static void main(String[] args) throws ExecutionException, InterruptedException {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.BOOTSTRAP_SERVERS);

        List<NewTopic> topics = Arrays.asList(
                new NewTopic(KafkaConfig.TOPIC_HELLO, KafkaConfig.DEFAULT_PARTITIONS, KafkaConfig.DEFAULT_REPLICATION_FACTOR),
                new NewTopic(KafkaConfig.TOPIC_ORDERS, KafkaConfig.DEFAULT_PARTITIONS, KafkaConfig.DEFAULT_REPLICATION_FACTOR),
                new NewTopic(KafkaConfig.TOPIC_ORDERS_DLQ, KafkaConfig.DEFAULT_PARTITIONS, KafkaConfig.DEFAULT_REPLICATION_FACTOR)
        );

        try (AdminClient admin = AdminClient.create(props)) {
            for (NewTopic topic : topics) {
                try {
                    admin.createTopics(List.of(topic)).all().get();
                    System.out.printf("Created topic '%s' (partitions=%d, replication=%d)%n",
                            topic.name(), topic.numPartitions(), topic.replicationFactor());
                } catch (ExecutionException e) {
                    if (e.getCause() instanceof TopicExistsException) {
                        System.out.printf("Topic '%s' already exists (skipping).%n", topic.name());
                    } else {
                        throw e;
                    }
                }
            }

            Set<String> allTopics = admin.listTopics().names().get();
            System.out.println("\nTopics on broker: " + allTopics);
        }
    }
}
