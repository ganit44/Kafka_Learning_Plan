package com.lab.kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

public class KafkaClusterInspector {

    private static final String BOOTSTRAP_SERVERS = "localhost:29092,localhost:39092,localhost:49092";
    private static final String TARGET_TOPIC = "payment-events";
    private static final String EXISTING_TOPIC = "orders-events";

    public static void main(String[] args) {
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10000);

        System.out.println("Initializing Kafka AdminClient against: " + BOOTSTRAP_SERVERS);

        try (AdminClient adminClient = AdminClient.create(config)) {
            // Task A: Describe Cluster Topology
            describeCluster(adminClient);

            // Task B: Idempotent Topic Provisioning
            createTopicIdempotently(adminClient, TARGET_TOPIC, 3, (short) 3);

            // Task C: Describe Topic Partition Topology and ISR Status
            describeTopics(adminClient, List.of(EXISTING_TOPIC, TARGET_TOPIC));

            // Task D: Dynamically Alter Topic Configurations (incrementalAlterConfigs)
            alterTopicRetention(adminClient, TARGET_TOPIC, "86400000"); // 24 Hours in ms

        } catch (Exception e) {
            System.err.println("Execution failed: " + e.getMessage());
            e.printStackTrace();
        }
    }

    private static void describeCluster(AdminClient admin) throws ExecutionException, InterruptedException {
        System.out.println("\n--- [TASK A] Kafka Cluster Metadata ---");
        DescribeClusterResult cluster = admin.describeCluster();

        String clusterId = cluster.clusterId().get();
        Node controller = cluster.controller().get();
        Collection<Node> nodes = cluster.nodes().get();

        System.out.println("Cluster ID: " + clusterId);
        System.out.printf("Active Controller Node: ID=%d Host=%s Port=%d%n",
                controller.id(), controller.host(), controller.port());

        System.out.println("Registered Broker Nodes:");
        for (Node node : nodes) {
            System.out.printf("  -> Node ID: %d | Host: %s | Port: %d | Rack: %s%n",
                    node.id(), node.host(), node.port(), node.hasRack() ? node.rack() : "NONE");
        }
    }

    private static void createTopicIdempotently(AdminClient admin, String topicName, int partitions, short replicationFactor) {
        System.out.println("\n--- [TASK B] Topic Provisioning ---");
        NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);

        try {
            admin.createTopics(Collections.singletonList(newTopic)).all().get();
            System.out.printf("Topic '%s' created successfully (Partitions: %d, RF: %d)%n",
                    topicName, partitions, replicationFactor);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof TopicExistsException) {
                System.out.printf("Topic '%s' already exists. Skipping creation.%n", topicName);
            } else {
                throw new RuntimeException("Topic creation failed", e);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Topic creation interrupted", e);
        }
    }

    private static void describeTopics(AdminClient admin, List<String> topicNames)
            throws ExecutionException, InterruptedException {
        System.out.println("\n--- [TASK C] Partition Topology & In-Sync Replicas (ISR) ---");
        Map<String, TopicDescription> descriptions = admin.describeTopics(topicNames).allTopicNames().get();

        descriptions.forEach((topicName, description) -> {
            System.out.printf("Topic: %s (TopicId: %s)%n", topicName, description.topicId());
            for (TopicPartitionInfo partition : description.partitions()) {
                String replicas = partition.replicas().stream()
                        .map(Node::idString)
                        .collect(Collectors.joining(","));
                String isr = partition.isr().stream()
                        .map(Node::idString)
                        .collect(Collectors.joining(","));

                System.out.printf("  -> Partition [%d] | Leader: %s | Replicas: [%s] | ISR: [%s]%n",
                        partition.partition(),
                        partition.leader() != null ? partition.leader().idString() : "NONE",
                        replicas,
                        isr);
            }
        });
    }

    private static void alterTopicRetention(AdminClient admin, String topicName, String retentionMsValue)
            throws ExecutionException, InterruptedException {
        System.out.println("\n--- [TASK D] Dynamic Configuration Alteration ---");
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topicName);

        // 1. Prepare incremental alter configuration operation
        ConfigEntry retentionEntry = new ConfigEntry("retention.ms", retentionMsValue);
        AlterConfigOp alterOp = new AlterConfigOp(retentionEntry, AlterConfigOp.OpType.SET);

        Map<ConfigResource, Collection<AlterConfigOp>> configs = new HashMap<>();
        configs.put(resource, Collections.singletonList(alterOp));

        admin.incrementalAlterConfigs(configs).all().get();
        System.out.printf("Successfully updated 'retention.ms' to %s ms on topic '%s'%n",
                retentionMsValue, topicName);

        // 2. Validate update using describeConfigs
        Map<ConfigResource, Config> verifiedConfigMap = admin.describeConfigs(Collections.singletonList(resource)).all().get();
        Config verifiedConfig = verifiedConfigMap.get(resource);
        ConfigEntry verifiedEntry = verifiedConfig.get("retention.ms");

        System.out.printf("Verification: Topic '%s' retention.ms is now '%s' (Source: %s)%n",
                topicName, verifiedEntry.value(), verifiedEntry.source());
    }
}
