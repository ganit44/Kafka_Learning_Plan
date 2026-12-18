# **Day 1 Hands-On Java Lab: Kafka KRaft Cluster, Storage Internals & AdminClient**

Distributed Event Streaming Infrastructure, Log Segments Inspection, and Programmatic Topology Governance with Kafka 4.x

# **Lab Overview & Architecture**

## **Objectives**

* Deploy a resilient, ZooKeeper-free 3-node Apache Kafka cluster operating in KRaft (Kafka Raft) consensus mode.  
* Verify controller leader election, metadata log replication, and quorum voter high-water mark states.  
* Produce and consume partition-keyed record batches to analyze record-to-partition deterministic routing.  
* Deep-dive into storage engine internals by parsing raw segment binaries: `.log`, sparse offset `.index`, and `.timeindex` structures using `kafka-dump-log.sh`.  
* Develop and execute a production-grade Java `AdminClient` utility to inspect cluster topology, provision topics idempotently, evaluate partition In-Sync Replicas (ISR), and execute dynamic configuration updates.

## **Prerequisites**

| Component | Minimum Specification | Verification Command |
| :---- | :---- | :---- |
| **Container Runtime** | Docker Engine 24.0+ & Docker Compose v2.20+ | `docker compose version` |
| **Java Development Kit** | OpenJDK 17 LTS or higher | `java -version` |
| **Build Automation** | Apache Maven 3.9+ | `mvn -version` |

# **Step 1: 3-Broker KRaft Docker Compose Topology**

In Kafka 4.x KRaft mode, external metadata storage (ZooKeeper) is completely decommissioned. Metadata changes are represented as an internal event stream managed via an internal replicated Raft state machine (`@metadata` topic).

## **Listener Decoupling Architecture**

* **`PLAINTEXT` (Port 9092):** Internal Docker network listener used strictly for broker-to-broker inter-cluster replication and metadata relay.  
* **`CONTROLLER` (Port 9093):** Dedicated Raft communication channel reserved for quorum leader election and metadata vote propagation.  
* **`EXTERNAL` (Ports 29092, 39092, 49092):** Advertised host listener bound to loopback interfaces for developer clients, such as our host-bound Java `AdminClient`.

Create an empty workspace directory named `kafka-kraft-lab` and place the following configuration in `docker-compose.yml`:

```
version: '3.8'

networks:
  kafka-net:
    driver: bridge

volumes:
  kafka1-data:
  kafka2-data:
  kafka3-data:

services:
  kafka-1:
    image: apache/kafka:latest
    container_name: kafka-1
    hostname: kafka-1
    networks:
      - kafka-net
    ports:
      - "29092:29092"
    environment:
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: broker,controller
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093"
      KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:29092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka-1:9092,EXTERNAL://localhost:29092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"
    volumes:
      - kafka1-data:/var/lib/kafka/data

  kafka-2:
    image: apache/kafka:latest
    container_name: kafka-2
    hostname: kafka-2
    networks:
      - kafka-net
    ports:
      - "39092:39092"
    environment:
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: broker,controller
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093"
      KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:39092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka-2:9092,EXTERNAL://localhost:39092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"
    volumes:
      - kafka2-data:/var/lib/kafka/data

  kafka-3:
    image: apache/kafka:latest
    container_name: kafka-3
    hostname: kafka-3
    networks:
      - kafka-net
    ports:
      - "49092:49092"
    environment:
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: broker,controller
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093"
      KAFKA_LISTENERS: "PLAINTEXT://:9092,CONTROLLER://:9093,EXTERNAL://:49092"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka-3:9092,EXTERNAL://localhost:49092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,EXTERNAL:PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"
    volumes:
      - kafka3-data:/var/lib/kafka/data
```

# **Step 2: Starting & Verifying the Cluster**

Execute the following commands to initialize and evaluate cluster stability:

```
# 1. Spin up the 3-node cluster in detached mode
docker compose up -d

# 2. Inspect container runtime status
docker compose ps

# 3. Stream cluster initialization logs from broker 1
docker compose logs -f kafka-1
```

## **Inspecting KRaft Quorum State**

Once all containers show running status, execute `kafka-metadata-quorum.sh` to inspect the Raft consensus status:

```
docker exec -it kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status
```

Expected output structure:

```
ClusterId:              MkU3OEVBNTcwNTJENDM2Qk
LeaderId:               1
LeaderEpoch:            1
HighWatermark:          248
MaxFollowerLag:         0
MaxFollowerLagTimeMs:   32
CurrentVoters:          [1,2,3]
```

Next, query quorum follower replication status:h  
docker exec \-it kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh   
\--bootstrap-server localhost:9092 describe \--replication

````

### KRaft Metadata Concepts
* **LeaderId:** The ID of the broker currently holding active controller leadership elected through the Raft protocol. All cluster state alterations route through this single node.
* **LeaderEpoch:** Monotonically increasing counter incremented every time a new KRaft controller is elected, safeguarding followers against split-brain scenarios.
* **HighWatermark:** The byte or log offset position up to which all active voting members of the quorum have acknowledged receipt of metadata record batches.
* **QuorumVoters:** The static list of nodes configured with controller eligibility permitted to participate in leader elections.

## Step 3: Creating Topics, Keyed Production & Partition Routing

### Topic Creation
Create an enterprise event topic named `orders-events` configured with 3 partitions and a replication factor of 3:

```bash
# Provision orders-events
docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders-events \
  --partitions 3 \
  --replication-factor 3

# Describe topic metadata across brokers
docker exec -it kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic orders-events
````

Notice the distribution of `Leader`, `Replicas`, and `Isr` (In-Sync Replicas) allocated evenly over nodes 1, 2, and 3\.

## **Producing Keyed Event Batches**

Kafka uses the Murmur2 hashing algorithm over record keys to ensure all messages bearing identical keys consistently target the exact same partition:

```
docker exec -it kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders-events \
  --property parse.key=true \
  --property key.separator=:
```

Paste the following sample payload into the interactive prompt, pressing Enter after each:t  
order-101:{"orderId":"order-101","amount":89.50,"currency":"USD"}  
order-102:{"orderId":"order-102","amount":120.00,"currency":"EUR"}  
order-103:{"orderId":"order-103","amount":15.75,"currency":"USD"}  
order-104:{"orderId":"order-104","amount":450.10,"currency":"GBP"}

````
Press `Ctrl+C` to terminate the producer stream.

### Consuming and Validating Offset Placement
Execute the console consumer to display keys, values, targeted partitions, and committed record offsets:

```bash
docker exec -it kafka-1 /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders-events \
  --from-beginning \
  --property print.partition=true \
  --property print.offset=true \
  --property print.key=true \
  --property print.timestamp=true
````

Confirm that individual keys are predictably locked to distinct partition IDs, guaranteeing per-key total order semantics.

# **Step 4: Storage Internals (.log, .index, .timeindex)**

Open an interactive shell inside `kafka-1` to inspect raw physical storage layout on disk:

```
docker exec -it kafka-1 bash
cd /var/lib/kafka/data
ls -la
```

You will observe folders organized strictly by topic name and partition ID (e.g., `orders-events-0`, `orders-events-1`, `orders-events-2`). Navigate into partition 0:

```
cd orders-events-0
ls -lh
```

## **Disk Segment Anatomy**

* **`00000000000000000000.log`:** The raw append-only binary commit log file storing compressed RecordBatches and physical payload bytes.  
* **`00000000000000000000.index`:** Sparse index file pairing logical record offsets to physical byte offsets in the corresponding `.log` segment file.  
* **`00000000000000000000.timeindex`:** Sparse temporal index mapping millisecond timestamps to record offset markers, utilized for time-based retention pruning and `offsetsForTimes()` lookups.  
* **`leader-epoch-checkpoint`:** Local state file tracking the starting log offset for each leader epoch on this replica, eliminating truncation anomalies during recovery.

## **Dumping Log Segment Records**

Run Kafka's internal dumping utility to translate binary record batches into human-readable structures:h  
/opt/kafka/bin/kafka-dump-log.sh   
\--files /var/lib/kafka/data/orders-events-0/00000000000000000000.log   
\--print-data-log

````

Key attributes in the dump output:
* **`baseOffset`:** The initial 64-bit log offset assigned to the first record in the physical batch.
* **`lastOffset`:** The highest offset encompassed within the current RecordBatch.
* **`count`:** Total count of individual Kafka records serialized within the batch container.
* **`baseSequence` & `producerId`:** Identifiers backing Kafka’s idempotent delivery guarantees and sequence deduplication.
* **`crc`:** Cyclic redundancy checksum ensuring data payload integrity across hardware and network boundaries.
* **`magic: 2`:** Signifies RecordBatch V2 format (introduced in Kafka 0.11+).
* **`compresscodec`:** Indicates data compression applied across the batch (e.g., `NONE`, `GZIP`, `SNAPPY`, `LZ4`, `ZSTD`).

### Dumping Sparse Offset and Time Indices
Inspect the sparse binary indexing files:

```bash
# Inspect logical-offset to physical-byte-position index
/opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/orders-events-0/00000000000000000000.index

# Inspect timestamp to logical-offset index
/opt/kafka/bin/kafka-dump-log.sh \
  --files /var/lib/kafka/data/orders-events-0/00000000000000000000.timeindex
````

## **Architectural Note: High-Performance Sequential I/O**

Kafka achieves superior throughput by strictly bypassing disk random seeks:

1. **Sparse Indexing:** Kafka does not index every single message. Instead, it writes an index entry only every `log.index.interval.bytes` (default: 4096 bytes). Binary searches in memory isolate the nearest lower offset in the index file, followed by a brief sequential scan in the `.log` segment.  
2. **OS Page Cache:** Log segments are held directly in the kernel page cache without JVM heap garbage collection overhead.  
3. **Zero-Copy Transfers (`sendfile`):** Data transfers from disk directly to socket buffers via Linux zero-copy system calls, eliminating user-space memory context switches.

Exit the container shell before proceeding:

```
exit
```

# **Step 5: Building the Java AdminClient Utility**

We will now develop a Java utility using the official Kafka client library to automate cluster inspections and configuration management.

## **Project Layout**

```
kafka-admin-lab/
├── pom.xml
└── src/
    └── main/
        └── java/
            └── com/
                └── lab/
                    └── kafka/
                        └── KafkaClusterInspector.java
```

Create the directory structure on your host machine:

```
mkdir -p kafka-admin-lab/src/main/java/com/lab/kafka
cd kafka-admin-lab
```

## **Maven Project Object Model (`pom.xml`)**

Create `pom.xml` in `kafka-admin-lab/`:

```
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.lab.kafka</groupId>
    <artifactId>kafka-admin-lab</artifactId>
    <version>1.0.0</version>
    <packaging>jar</packaging>

    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <kafka.version>4.4.0</kafka.version>
        <slf4j.version>2.0.16</slf4j.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.version}</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-simple</artifactId>
            <version>${slf4j.version}</version>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.codehaus.mojo</groupId>
                <artifactId>exec-maven-plugin</artifactId>
                <version>3.1.1</version>
                <configuration>
                    <mainClass>com.lab.kafka.KafkaClusterInspector</mainClass>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

## **Implementation: `KafkaClusterInspector.java`**

Create `src/main/java/com/lab/kafka/KafkaClusterInspector.java`:

```java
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
```

## **Compiling and Executing the Java AdminClient**

Run the following commands inside `kafka-admin-lab/`:

```
# Clean build and compile
mvn clean compile

# Execute AdminClient utility
mvn exec:java
```

Verify that the console outputs:

1. The cluster ID matching your Docker environment configuration (`MkU3OEVBNTcwNTJENDM2Qk`).  
2. Node metadata matching host listening ports (`29092`, `39092`, `49092`).  
3. Confirmation of partition layout and active ISR parity across all 3 nodes.  
4. Alteration of `retention.ms` confirmed via `describeConfigs`.

# **Step 6: Verification & Cleanup Checklist**

## **Operational Verification Summary**

- [x] **Cluster Health:** All 3 nodes (`kafka-1`, `kafka-2`, `kafka-3`) running KRaft metadata voter mode.  
- [x] **Controller Quorum:** Leader elected, log HighWatermark progressing consistently.  
- [x] **Data Partitioning:** Murmur2 deterministic key hashing routes orders predictably across partitions.  
- [x] **Segment Internals:** Verified binary record batch layout (`.log`), sparse entry indexing (`.index`), and timestamp lookups (`.timeindex`).  
- [x] **Programmatic Management:** Idempotent topic generation and dynamic runtime topic reconfiguration (`incrementalAlterConfigs`) operational via Java.

## **Complete Lab Teardown**

To cleanly terminate the lab environment, release host ports, and prune all attached data volumes:

```
# Bring down containers and erase persistent volume storage
docker compose down -v
```

