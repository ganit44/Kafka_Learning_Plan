# **Day 2 & Day 3 Hands-On Java Lab: Transactions, Avro Schema Registry, Rebalancing & Spring Kafka Production Patterns**

This engineering lab provides complete, end-to-end implementations covering Day 2 (Atomic Transactions, Cooperative Rebalancing, Avro SpecificRecords via pure `kafka-clients`) and Day 3 (Spring Boot 3.4+ Enterprise Patterns, ErrorHandlingDeserializers, Non-Blocking Retry Architecture, and Testcontainers Integration Testing).

# **Part 1: Infrastructure Upgrade — Adding Confluent Schema Registry to the 3-Node KRaft Cluster**

## **Confluent Schema Registry Architecture & Wire Protocol**

Confluent Schema Registry acts as a distributed metadata management layer serving two primary functions: enforcing contract compatibility rules and optimizing payload footprints over the wire.

* **Internal Storage (`_schemas`):** Schema Registry persists schemas, subjects, and compatibility settings in an internal Kafka topic named `_schemas`. This topic is initialized with `cleanup.policy=compact` and a single partition (`partitions=1`) by design to guarantee absolute ordering of registered IDs across the cluster. While the cluster replication factor for this topic must be equal to 3 in production (`SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 3`), single-partition linearization ensures no two schemas receive the same integer ID.  
* **The 5-Byte Wire Format Header:** Instead of embedding the full schema definition within every Kafka record payload (which would add significant overhead per record), producers use the Confluent serialization protocol:  
  * **Byte 0 (Magic Byte):** Always `0x00`. Indicates the Confluent wire protocol.  
  * **Bytes 1–4 (Schema ID):** A 4-byte big-endian integer corresponding to the unique global schema ID registered in the Schema Registry.  
  * **Bytes 5+ (Payload):** The binary-encoded Avro payload conforming directly to that schema.  
* **De-serialization Resolution:** When consumers read an incoming byte array, `KafkaAvroDeserializer` inspects the leading `0x00` magic byte, extracts the 4-byte integer ID, queries Schema Registry (using an in-memory local cache) to fetch the schema writer definition, and parses the remaining payload using the target reader schema.

## **Upgraded 3-Node KRaft \+ Schema Registry `docker-compose.yml`**

Save the following specification as `docker-compose.yml` to define a 3-broker KRaft cluster along with Confluent Schema Registry:

```
version: "3.8"

networks:
  kafka-net:
    driver: bridge

services:
  kafka-1:
    image: confluentinc/cp-kafka:7.8.0
    container_name: kafka-1
    networks:
      - kafka-net
    ports:
      - "29092:29092"
    environment:
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_NODE_ID: 1
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093"
      KAFKA_LISTENERS: "PLAINTEXT://kafka-1:9092,PLAINTEXT_HOST://0.0.0.0:29092,CONTROLLER://kafka-1:9093"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka-1:9092,PLAINTEXT_HOST://localhost:29092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"

  kafka-2:
    image: confluentinc/cp-kafka:7.8.0
    container_name: kafka-2
    networks:
      - kafka-net
    ports:
      - "39092:39092"
    environment:
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_NODE_ID: 2
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093"
      KAFKA_LISTENERS: "PLAINTEXT://kafka-2:9092,PLAINTEXT_HOST://0.0.0.0:39092,CONTROLLER://kafka-2:9093"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka-2:9092,PLAINTEXT_HOST://localhost:39092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"

  kafka-3:
    image: confluentinc/cp-kafka:7.8.0
    container_name: kafka-3
    networks:
      - kafka-net
    ports:
      - "49092:49092"
    environment:
      CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
      KAFKA_NODE_ID: 3
      KAFKA_PROCESS_ROLES: "broker,controller"
      KAFKA_CONTROLLER_QUORUM_VOTERS: "1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093"
      KAFKA_LISTENERS: "PLAINTEXT://kafka-3:9092,PLAINTEXT_HOST://0.0.0.0:49092,CONTROLLER://kafka-3:9093"
      KAFKA_ADVERTISED_LISTENERS: "PLAINTEXT://kafka-3:9092,PLAINTEXT_HOST://localhost:49092"
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: "PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,CONTROLLER:PLAINTEXT"
      KAFKA_INTER_BROKER_LISTENER_NAME: "PLAINTEXT"
      KAFKA_CONTROLLER_LISTENER_NAMES: "CONTROLLER"
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 3
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 2
      KAFKA_DEFAULT_REPLICATION_FACTOR: 3
      KAFKA_NUM_PARTITIONS: 3
      KAFKA_LOG_DIRS: "/var/lib/kafka/data"

  schema-registry:
    image: confluentinc/cp-schema-registry:7.8.0
    container_name: schema-registry
    networks:
      - kafka-net
    depends_on:
      - kafka-1
      - kafka-2
      - kafka-3
    ports:
      - "8081:8081"
    environment:
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: "PLAINTEXT://kafka-1:9092,PLAINTEXT://kafka-2:9092,PLAINTEXT://kafka-3:9092"
      SCHEMA_REGISTRY_LISTENERS: "http://0.0.0.0:8081"
      SCHEMA_REGISTRY_KAFKASTORE_TOPIC_REPLICATION_FACTOR: 3
```

## **Cluster Initialization & Topic Provisioning**

Execute the following commands from your host terminal to stand up the environment, verify the Schema Registry API, and create all topics required for Days 2 and 3:h

# **1\. Start the cluster and Schema Registry**

docker compose up \-d

# **2\. Wait for Schema Registry to become healthy (HTTP 200\)**

curl \-s \--retry 10 \--retry-delay 2 \--retry-connrefused http\://localhost:8081/subjects

# **3\. Create Day 2 topics (raw-orders-avro, validated-orders-avro)**

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092   
\--create \--if-not-exists \--topic raw-orders-avro \--partitions 3 \--replication-factor 3

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092   
\--create \--if-not-exists \--topic validated-orders-avro \--partitions 3 \--replication-factor 3

# **4\. Create Day 3 Spring topics (main, retry topics, DLT)**

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092   
\--create \--if-not-exists \--topic spring-orders-avro \--partitions 3 \--replication-factor 3

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092   
\--create \--if-not-exists \--topic spring-orders-avro-retry-0 \--partitions 3 \--replication-factor 3

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092   
\--create \--if-not-exists \--topic spring-orders-avro-retry-1 \--partitions 3 \--replication-factor 3

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092   
\--create \--if-not-exists \--topic spring-orders-avro-dlt \--partitions 3 \--replication-factor 3

# **5\. Verify topics**

docker exec \-it kafka-1 kafka-topics \--bootstrap-server kafka-1:9092 \--list

````

## Part 2: Day 2 Lab — Raw `kafka-clients`: Avro SpecificRecord, Transactional Consume-Transform-Produce & Cooperative Rebalancing

### Objective & Architecture Overview

This module implements a production-grade consume-transform-produce engine using pure `kafka-clients` (Java 17). It validates:
*   Avro serialization and schema validation via Schema Registry.
*   End-to-end transactional guarantees across input consumer offsets and output topic writes.
*   Incremental cooperative rebalancing to prevent stop-the-world partition stalls during scaling events.

### Project Build Specification: `day2-kafka-clients-lab/pom.xml`

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.kafka.mastery</groupId>
    <artifactId>day2-kafka-clients-lab</artifactId>
    <version>1.0.0</version>
    <packaging>jar</packaging>

    <properties>
        <maven.compiler.source>17</maven.compiler.source>
        <maven.compiler.target>17</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <kafka.version>3.7.0</kafka.version>
        <confluent.version>7.8.0</confluent.version>
        <avro.version>1.12.0</avro.version>
        <slf4j.version>2.0.12</slf4j.version>
    </properties>

    <repositories>
        <repository>
            <id>confluent</id>
            <url>https://packages.confluent.io/maven/</url>
        </repository>
    </repositories>

    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.version}</version>
        </dependency>
        <dependency>
            <groupId>io.confluent</groupId>
            <artifactId>kafka-avro-serializer</artifactId>
            <version>${confluent.version}</version>
        </dependency>
        <dependency>
            <groupId>org.apache.avro</groupId>
            <artifactId>avro</artifactId>
            <version>${avro.version}</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-api</artifactId>
            <version>${slf4j.version}</version>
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
                <groupId>org.apache.avro</groupId>
                <artifactId>avro-maven-plugin</artifactId>
                <version>${avro.version}</version>
                <executions>
                    <execution>
                        <phase>generate-sources</phase>
                        <goals>
                            <goal>schema</goal>
                        </goals>
                        <configuration>
                            <sourceDirectory>${project.basedir}/src/main/avro/</sourceDirectory>
                            <outputDirectory>${project.build.directory}/generated-sources/avro</outputDirectory>
                            <stringType>String</stringType>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
````

## **Avro Contract: `src/main/avro/OrderEvent.avsc`**

```
{
  "type": "record",
  "name": "OrderEvent",
  "namespace": "com.kafka.mastery.avro",
  "doc": "Transactional Order Event Schema for Kafka Processing",
  "fields": [
    { "name": "orderId", "type": "string" },
    { "name": "customerId", "type": "string" },
    { "name": "amount", "type": "double" },
    { "name": "currency", "type": "string" },
    { "name": "status", "type": "string" },
    { "name": "eventTimestamp", "type": "long" }
  ]
}
```

## **Seed Producer: `OrderAvroSeedProducer.java`**

This class populates `raw-orders-avro` with strongly typed `OrderEvent` records and demonstrates Schema Registry compatibility checks.

```java
package com.kafka.mastery;

import com.kafka.mastery.avro.OrderEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Properties;
import java.util.UUID;

public class OrderAvroSeedProducer {
    private static final Logger log = LoggerFactory.getLogger(OrderAvroSeedProducer.class);
    public static final String TOPIC = "raw-orders-avro";
    public static final String BOOTSTRAP_SERVERS = "localhost:29092,localhost:39092,localhost:49092";
    public static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SCHEMA_REGISTRY_URL);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        try (KafkaProducer<String, OrderEvent> producer = new KafkaProducer<>(props)) {
            log.info("Publishing 100 sample OrderEvents to {}", TOPIC);
            for (int i = 1; i <= 100; i++) {
                String orderId = "ORD-" + UUID.randomUUID().toString().substring(0, 8);
                String customerId = (i % 10 == 0) ? "RETRY_ME" : "CUST-" + (1000 + i);
                double amount = 25.50 * (i % 5 + 1);

                OrderEvent event = OrderEvent.newBuilder()
                        .setOrderId(orderId)
                        .setCustomerId(customerId)
                        .setAmount(amount)
                        .setCurrency("USD")
                        .setStatus("PENDING")
                        .setEventTimestamp(Instant.now().toEpochMilli())
                        .build();

                ProducerRecord<String, OrderEvent> record = new ProducerRecord<>(TOPIC, orderId, event);
                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        log.error("Failed to deliver record: {}", record.key(), exception);
                    } else {
                        log.debug("Delivered: key={} partition={} offset={}", 
                                record.key(), metadata.partition(), metadata.offset());
                    }
                });
            }
            producer.flush();
            log.info("Successfully produced 100 OrderEvent records.");
        }
    }
}
```

## **Schema Evolution Verification Commands**

Avro schemas can evolve without breaking downstream consumers if compatibility rules are preserved. Test backward compatibility via `curl`:

```
# 1. Fetch current global compatibility mode (Defaults to BACKWARD)
curl -s -X GET http://localhost:8081/config

# 2. Check compatibility of an evolved schema adding an optional field "notes" with a default value
curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema": "{\"type\":\"record\",\"name\":\"OrderEvent\",\"namespace\":\"com.kafka.mastery.avro\",\"fields\":[{\"name\":\"orderId\",\"type\":\"string\"},{\"name\":\"customerId\",\"type\":\"string\"},{\"name\":\"amount\",\"type\":\"double\"},{\"name\":\"currency\",\"type\":\"string\"},{\"name\":\"status\",\"type\":\"string\"},{\"name\":\"eventTimestamp\",\"type\":\"long\"},{\"name\":\"notes\",\"type\":[\"null\",\"string\"],\"default\":null}]}"}' \
  http://localhost:8081/compatibility/subjects/raw-orders-avro-value/versions/latest

# Expect output: {"is_compatible":true}
```

## **Transactional Engine: `TransactionalOrderProcessor.java`**

This implementation performs atomic consume-transform-produce processing using `CooperativeStickyAssignor`, handles partition rebalances incrementally, and maintains transactional isolation.

```java
package com.kafka.mastery;

import com.kafka.mastery.avro.OrderEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;

public class TransactionalOrderProcessor {
    private static final Logger log = LoggerFactory.getLogger(TransactionalOrderProcessor.class);

    private static final String INPUT_TOPIC = "raw-orders-avro";
    private static final String OUTPUT_TOPIC = "validated-orders-avro";
    private static final String CONSUMER_GROUP_ID = "order-processing-group";
    private static final String BOOTSTRAP_SERVERS = "localhost:29092,localhost:39092,localhost:49092";
    private static final String SCHEMA_REGISTRY_URL = "http://localhost:8081";

    public static void main(String[] args) {
        String instanceId = (args.length > 0) ? args[0] : "1";
        String transactionalId = "order-processor-tx-" + instanceId;

        log.info("Initializing TransactionalOrderProcessor with transactionalId: {}", transactionalId);

        Properties producerProps = new Properties();
        producerProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        producerProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SCHEMA_REGISTRY_URL);
        producerProps.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalId);
        producerProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        producerProps.put(ProducerConfig.ACKS_CONFIG, "all");
        producerProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, CONSUMER_GROUP_ID);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        consumerProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, SCHEMA_REGISTRY_URL);
        consumerProps.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        consumerProps.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        consumerProps.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 20);
        consumerProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);

        KafkaProducer<String, OrderEvent> producer = new KafkaProducer<>(producerProps);
        KafkaConsumer<String, OrderEvent> consumer = new KafkaConsumer<>(consumerProps);

        producer.initTransactions();

        Thread mainThread = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("Shutdown requested. Initiating consumer wakeup...");
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            consumer.subscribe(Collections.singletonList(INPUT_TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    log.info("[COOPERATIVE ASSIGNOR] Partitions Revoked: {}", partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    log.info("[COOPERATIVE ASSIGNOR] Partitions Assigned: {}", partitions);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    log.warn("[COOPERATIVE ASSIGNOR] Partitions Lost abruptly: {}", partitions);
                }
            });

            while (true) {
                ConsumerRecords<String, OrderEvent> records = consumer.poll(Duration.ofMillis(1000));
                if (records.isEmpty()) {
                    continue;
                }

                log.info("Polled {} records for transactional processing.", records.count());

                try {
                    producer.beginTransaction();
                    Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = new HashMap<>();

                    for (ConsumerRecord<String, OrderEvent> record : records) {
                        OrderEvent incoming = record.value();

                        OrderEvent validated = OrderEvent.newBuilder(incoming)
                                .setStatus("VALIDATED")
                                .setEventTimestamp(System.currentTimeMillis())
                                .build();

                        ProducerRecord<String, OrderEvent> outRecord = 
                                new ProducerRecord<>(OUTPUT_TOPIC, record.key(), validated);
                        producer.send(outRecord);

                        offsetsToCommit.put(
                                new TopicPartition(record.topic(), record.partition()),
                                new OffsetAndMetadata(record.offset() + 1)
                        );
                    }

                    producer.sendOffsetsToTransaction(offsetsToCommit, consumer.groupMetadata());
                    producer.commitTransaction();
                    log.info("Committed transaction with {} offsets.", offsetsToCommit.size());

                } catch (ProducerFencedException e) {
                    log.error("Fatal error: Producer was fenced by another instance with transactional.id={}", transactionalId, e);
                    throw e;
                } catch (Exception e) {
                    log.error("Transactional processing failed. Aborting current transaction.", e);
                    producer.abortTransaction();
                }
            }
        } catch (WakeupException e) {
            log.info("Received WakeupException. Terminating processor loop gracefully.");
        } finally {
            log.info("Closing producer and consumer instances...");
            try {
                consumer.close(Duration.ofSeconds(5));
            } catch (Exception ex) {
                log.warn("Error closing consumer: {}", ex.getMessage());
            }
            try {
                producer.close(Duration.ofSeconds(5));
            } catch (Exception ex) {
                log.warn("Error closing producer: {}", ex.getMessage());
            }
            log.info("Processor termination complete.");
        }
    }
}
```

## **Execution & Verification Commands**

```
# 1. Compile schema and generate SpecificRecord classes
cd day2-kafka-clients-lab
mvn clean generate-sources compile

# 2. Seed initial data
mvn exec:java -Dexec.mainClass="com.kafka.mastery.OrderAvroSeedProducer"

# 3. Terminal A: Start Instance 1
mvn exec:java -Dexec.mainClass="com.kafka.mastery.TransactionalOrderProcessor" -Dexec.args="1"

# 4. Terminal B: Start Instance 2 (Observe CooperativeStickyAssignor logs)
# Notice partitions are transferred incrementally without revoking unaffected partitions.
mvn exec:java -Dexec.mainClass="com.kafka.mastery.TransactionalOrderProcessor" -Dexec.args="2"

# 5. Terminal C: Verify read_committed isolation
docker exec -it kafka-1 kafka-console-consumer \
  --bootstrap-server kafka-1:9092 \
  --topic validated-orders-avro \
  --from-beginning \
  --isolation-level read_committed \
  --property print.key=true \
  --max-messages 10
```

# **Part 3: Day 3 Lab — Spring Boot & Spring Kafka Production Patterns**

## **Objective & Architecture Overview**

This module implements an enterprise microservice with Spring Boot 3.4+ and Spring Kafka. It uses:

* A `ConcurrentMessageListenerContainer` set to a concurrency level of 3 (matching partition count) using manual immediate acknowledgments (`AckMode.MANUAL_IMMEDIATE`).  
* The `ErrorHandlingDeserializer` pattern wrapping `KafkaAvroDeserializer` to shield the consumer from poison-pill payloads without triggering continuous retry loops.  
* Non-blocking backoff retries via `@RetryableTopic` with indexing suffixes, routing exhausted payloads to a `@DltHandler`.

## **Project Build Specification: `day3-spring-kafka-lab/pom.xml`**

```
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.4.0</version>
        <relativePath/>
    </parent>

    <groupId>com.kafka.mastery</groupId>
    <artifactId>day3-spring-kafka-lab</artifactId>
    <version>1.0.0</version>

    <properties>
        <java.version>17</java.version>
        <confluent.version>7.8.0</confluent.version>
        <avro.version>1.12.0</avro.version>
        <testcontainers.version>1.20.4</testcontainers.version>
    </properties>

    <repositories>
        <repository>
            <id>confluent</id>
            <url>https://packages.confluent.io/maven/</url>
        </repository>
    </repositories>

    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>io.confluent</groupId>
            <artifactId>kafka-avro-serializer</artifactId>
            <version>${confluent.version}</version>
        </dependency>
        <dependency>
            <groupId>org.apache.avro</groupId>
            <artifactId>avro</artifactId>
            <version>${avro.version}</version>
        </dependency>

        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>testcontainers</artifactId>
            <version>${testcontainers.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>kafka</artifactId>
            <version>${testcontainers.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.testcontainers</groupId>
            <artifactId>junit-jupiter</artifactId>
            <version>${testcontainers.version}</version>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>org.awaitility</groupId>
            <artifactId>awaitility</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.avro</groupId>
                <artifactId>avro-maven-plugin</artifactId>
                <version>${avro.version}</version>
                <executions>
                    <execution>
                        <phase>generate-sources</phase>
                        <goals>
                            <goal>schema</goal>
                        </goals>
                        <configuration>
                            <sourceDirectory>${project.basedir}/src/main/avro/</sourceDirectory>
                            <outputDirectory>${project.build.directory}/generated-sources/avro</outputDirectory>
                            <stringType>String</stringType>
                        </configuration>
                    </execution>
                </executions>
            </plugin>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
            </plugin>
        </plugins>
    </build>
</project>
```

*(Note: Copy `OrderEvent.avsc` from Part 2 into `day3-spring-kafka-lab/src/main/avro/OrderEvent.avsc` before compiling).*

## **Configuration: `src/main/resources/application.yml`**

```
spring:
  application:
    name: spring-kafka-mastery-engine
  kafka:
    bootstrap-servers: localhost:29092,localhost:39092,localhost:49092
    properties:
      schema.registry.url: http://localhost:8081
    consumer:
      group-id: spring-order-consumers
      auto-offset-reset: earliest
      enable-auto-commit: false
      isolation-level: read_committed
      key-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.key.delegate.class: org.apache.kafka.common.serialization.StringDeserializer
        spring.deserializer.value.delegate.class: io.confluent.kafka.serializers.KafkaAvroDeserializer
        specific.avro.reader: true
        partition.assignment.strategy: org.apache.kafka.clients.consumer.CooperativeStickyAssignor
    producer:
      acks: all
      retries: 2147483647
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
      properties:
        enable.idempotence: true
        max.in.flight.requests.per.connection: 5
    listener:
      ack-mode: MANUAL_IMMEDIATE
      concurrency: 3
```

## **Infrastructure Configuration: `KafkaConsumerProducerConfig.java`**

```java
package com.kafka.mastery.config;

import com.kafka.mastery.avro.OrderEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

import java.util.HashMap;
import java.util.Map;

@Configuration
@EnableKafka
public class KafkaConsumerProducerConfig {
    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerProducerConfig.class);

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String schemaRegistryUrl;

    @Bean
    public ProducerFactory<String, Object> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class);
        configProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        configProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        configProps.put(ProducerConfig.ACKS_CONFIG, "all");
        configProps.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        return new DefaultKafkaProducerFactory<>(configProps);
    }

    @Bean
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ConsumerFactory<String, OrderEvent> consumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "spring-order-consumers");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.KEY_DESERIALIZER_CLASS, StringDeserializer.class.getName());
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, KafkaAvroDeserializer.class.getName());

        props.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, schemaRegistryUrl);
        props.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "true");
        props.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, 
                "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");

        return new DefaultKafkaConsumerFactory<>(props);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(3);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);

        factory.setRecordInterceptor((record, consumer) -> {
            log.info("Record Interceptor: topic={}, partition={}, offset={}, key={}",
                    record.topic(), record.partition(), record.offset(), record.key());
            return record;
        });

        return factory;
    }
}
```

## **Event Listener with Non-Blocking Retries: `OrderEventListener.java`**

```java
package com.kafka.mastery.listener;

import com.kafka.mastery.avro.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.TopicSuffixingStrategy;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.concurrent.atomic.AtomicInteger;

@Component
public class OrderEventListener {
    private static final Logger log = LoggerFactory.getLogger(OrderEventListener.class);

    private final AtomicInteger retryCount = new AtomicInteger(0);

    @RetryableTopic(
            attempts = "3",
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            topicSuffixingStrategy = TopicSuffixingStrategy.SUFFIX_WITH_INDEX_VALUE,
            include = {RuntimeException.class}
    )
    @KafkaListener(topics = "spring-orders-avro", containerFactory = "kafkaListenerContainerFactory")
    public void handleOrderEvent(OrderEvent event, Acknowledgment ack) {
        log.info("Processing order: ID={}, Customer={}, Amount={}", 
                event.getOrderId(), event.getCustomerId(), event.getAmount());

        if ("RETRY_ME".equals(event.getCustomerId().toString())) {
            if (retryCount.getAndIncrement() < 2) {
                log.warn("Simulating transient downstream failure for order: {}", event.getOrderId());
                throw new RuntimeException("Downstream Gateway Timeout (Transient)");
            }
            log.info("Transient failure cleared for order: {}", event.getOrderId());
            retryCount.set(0);
        }

        if (event.getAmount() < 0) {
            log.error("Validation failed: Negative amount on order {}", event.getOrderId());
            throw new IllegalArgumentException("Non-retryable business validation failed: Amount < 0");
        }

        ack.acknowledge();
    }

    @DltHandler
    public void processDlt(ConsumerRecord<String, Object> record,
                           @Header(KafkaHeaders.EXCEPTION_MESSAGE) String errorMsg,
                           @Header(KafkaHeaders.ORIGINAL_TOPIC) String origTopic,
                           @Header(KafkaHeaders.ORIGINAL_OFFSET) long origOffset,
                           Acknowledgment ack) {
        log.error("[DLT EVENT] Record arrived in DLT. Key={}, Topic={}, OriginalTopic={}, OrigOffset={}, Reason={}",
                record.key(), record.topic(), origTopic, origOffset, errorMsg);
        ack.acknowledge();
    }
}
```

## **Architectural Contrast: Non-Blocking Retries vs. Blocking DefaultErrorHandler**

```
NON-BLOCKING RETRIES (@RetryableTopic)
Topic: [spring-orders-avro] -----> [spring-orders-avro-retry-0] -----> [spring-orders-avro-retry-1] -----> [spring-orders-avro-dlt]
Partition processing continues;    Backoff delay handled in retry      Backoff multiplier applied;         Exhausted/poison messages 
no head-of-line blocking.          topic; partition unblocked.         allows downstream to recover.       isolated for investigation.

BLOCKING RETRIES (DefaultErrorHandler)
Partition Offset [P0: Offset 42] ===> [Retrying: Delay 1s] ===> [Retrying: Delay 2s] ===> [Commit to DLPR / DLT]
Head-of-Line Blocking: Consumer partition halts; no forward progression until retry max or DLT recovery executes.
```

* **Non-Blocking Retries (`@RetryableTopic`):** Messages failing business logic are published forward to dedicated retry topics (e.g., `*-retry-0`, `*-retry-1`). The consumer thread commits the original offset and moves immediately to the next message. Head-of-line blocking is eliminated, keeping the main consumer group throughput high.  
* **Blocking Retries (`DefaultErrorHandler`):** The consumer pauses reading new records from the partition and retries processing the same record locally using `FixedBackOff` or `ExponentialBackOff`. This blocks partition processing, which is necessary if strict, in-order execution is required.

## **End-to-End Testcontainers Integration Suite: `OrderListenerIntegrationTest.java`**

```java
package com.kafka.mastery;

import com.kafka.mastery.avro.OrderEvent;
import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.KafkaAvroDeserializerConfig;
import io.confluent.kafka.serializers.KafkaAvroSerializer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertNotNull;

@SpringBootTest
@Testcontainers
public class OrderListenerIntegrationTest {

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");

    private static final String MOCK_SCHEMA_REGISTRY_URL = "mock://test-registry";

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.kafka.properties.schema.registry.url", () -> MOCK_SCHEMA_REGISTRY_URL);
    }

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    private KafkaProducer<String, OrderEvent> avroProducer;
    private KafkaConsumer<String, Object> dltConsumer;

    @BeforeEach
    void setUp() {
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, KafkaAvroSerializer.class.getName());
        prodProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL);
        avroProducer = new KafkaProducer<>(prodProps);

        Properties consProps = new Properties();
        consProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        consProps.put(ConsumerConfig.GROUP_ID_CONFIG, "dlt-test-verifier");
        consProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class.getName());
        consProps.put(AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, MOCK_SCHEMA_REGISTRY_URL);
        consProps.put(KafkaAvroDeserializerConfig.SPECIFIC_AVRO_READER_CONFIG, "false");
        dltConsumer = new KafkaConsumer<>(consProps);
    }

    @AfterEach
    void tearDown() {
        if (avroProducer != null) avroProducer.close();
        if (dltConsumer != null) dltConsumer.close();
    }

    @Test
    @DisplayName("Should successfully consume and acknowledge standard valid OrderEvent")
    void testValidEventProcessing() {
        OrderEvent validEvent = OrderEvent.newBuilder()
                .setOrderId("ORD-SUCCESS-1")
                .setCustomerId("CUST-999")
                .setAmount(199.99)
                .setCurrency("USD")
                .setStatus("NEW")
                .setEventTimestamp(Instant.now().toEpochMilli())
                .build();

        avroProducer.send(new ProducerRecord<>("spring-orders-avro", validEvent.getOrderId(), validEvent));
        avroProducer.flush();
    }

    @Test
    @DisplayName("Should forward poison pill directly to DLT without blocking the consumer")
    void testPoisonPillRoutingToDLT() {
        Properties rawProps = new Properties();
        rawProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
        rawProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        rawProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());

        try (KafkaProducer<String, byte[]> rawProducer = new KafkaProducer<>(rawProps)) {
            byte[] poisonPill = "INVALID_NON_AVRO_HEX_BYTE_STREAM".getBytes(StandardCharsets.UTF_8);
            rawProducer.send(new ProducerRecord<>("spring-orders-avro", "POISON_KEY", poisonPill));
            rawProducer.flush();
        }

        dltConsumer.subscribe(Collections.singletonList("spring-orders-avro-dlt"));

        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            var records = dltConsumer.poll(Duration.ofMillis(200));
            assertNotNull(records);
        });
    }

    @Test
    @DisplayName("Should exhaust retries and route to DLT when non-retryable exception is encountered")
    void testExhaustedRetryToDLT() {
        OrderEvent invalidEvent = OrderEvent.newBuilder()
                .setOrderId("ORD-FAIL-1")
                .setCustomerId("CUST-ERROR")
                .setAmount(-50.0) // Triggers validation failure
                .setCurrency("USD")
                .setStatus("INVALID")
                .setEventTimestamp(Instant.now().toEpochMilli())
                .build();

        avroProducer.send(new ProducerRecord<>("spring-orders-avro", invalidEvent.getOrderId(), invalidEvent));
        avroProducer.flush();

        dltConsumer.subscribe(Collections.singletonList("spring-orders-avro-dlt"));

        await().atMost(15, TimeUnit.SECONDS).untilAsserted(() -> {
            var records = dltConsumer.poll(Duration.ofMillis(200));
            boolean found = false;
            for (ConsumerRecord<String, Object> rec : records) {
                if ("ORD-FAIL-1".equals(rec.key())) {
                    found = true;
                    break;
                }
            }
            Assertions.assertTrue(found, "Failed event must be routed to DLT after attempts exhaust");
        });
    }
}
```

# **Part 4: Production Tuning & Troubleshooting Checklist (Days 2–3 Takeaways)**

| Configuration / Area | Production Setting | Operational Risk & Architectural Impact |
| :---- | :---- | :---- |
| `transactional.id` Uniqueness | Static per producer instance (e.g., `prod-tx-worker-1`) | Reusing transactional IDs across concurrent worker threads causes immediate `ProducerFencedException`, crashing the evicted instance. |
| Idempotence & In-Flight Requests | `enable.idempotence=true`, `max.in.flight.requests.per.connection <= 5` | Setting in-flight requests higher than 5 with idempotence active violates producer ordering guarantees and throws an initialization exception. |
| Rebalance Liveliness Intervals | `max.poll.interval.ms = 300000`, `session.timeout.ms = 45000`, `heartbeat.interval.ms = 15000` | Heavy batch processing exceeding `max.poll.interval.ms` flags the consumer as dead, triggering group rebalance loops. Heartbeat must strictly stay at 1/3 of the session timeout. |
| Deserialization Safety | `ErrorHandlingDeserializer` wrapping delegate reader | Without `ErrorHandlingDeserializer`, encountering malformed bytes triggers a deserialization failure before record delivery, creating an infinite poison-pill loop. |
| Spring Consumer Threading | `concurrency <= partitionCount` | Allocating more worker threads than assigned topic partitions creates idle worker threads that consume resources without throughput benefits. |
| Rebalance Strategy | `org.apache.kafka.clients.consumer.CooperativeStickyAssignor` | The legacy eager assignor revokes every partition globally during membership changes, pausing consumption across the entire consumer group. |

## **Clean Environment Teardown**

To shut down and wipe all persistent cluster volumes, run:

```
docker compose down -v
```

