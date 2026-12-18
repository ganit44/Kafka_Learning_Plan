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



        /*
        +------------+---------------------------------------------------------------------------------------------------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------+
        |  Setting   |                                          Broker Behavior on ProduceRequest                                          |                                                             Durability / Failure Risk                                                              |                                 Latency / Throughput                                 |
        +------------+---------------------------------------------------------------------------------------------------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------+
        | 0 ("0")    | Producer does not wait for any broker response. Fire-and-forget over the socket.                                    | Lowest. Data can be silently lost if the leader crashes, NIC drops frames, or batch size exceeds socket buffer.                                    | Highest throughput, lowest latency (no ACK RTT).                                     |
        | 1 ("1")"   | Partition leader appends to its local log and ACKs immediately—without waiting for followers to replicate.          | Medium. If the leader dies right after ACK and before ISR replication, committed-to-client data can be lost (or cause log truncation on failover). | Balanced; avoids cross-replica wait.                                                 |
        | all / "-1" | Leader waits until all currently active In-Sync Replicas (ISR) have appended the batch to their logs before ACKing. | Highest (paired with min.insync.replicas). Survives leader loss as long as at least one ISR replica holds the batch.                               | Highest latency (bounded by slowest ISR / replication), lower ceiling per partition. |
        +------------+---------------------------------------------------------------------------------------------------------------------+----------------------------------------------------------------------------------------------------------------------------------------------------+--------------------------------------------------------------------------------------+
        */
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // initProducerId() (internal, not a public method you call):
        // You don't call initProducerId() in Java code.
        // When enable.idempotence=true is set, KafkaProducer's internal TransactionManager
        // sends the InitProducerId request to the broker automatically on startup to get a Producer ID (PID)
        // and attach per-partition sequence numbers to every batch.
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");

        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // KafkaProducer defaults (not explicitly overridden above):
        // - max.block.ms = 60000 (60s): caps how long send() and flush() block when the
        //   BufferPool is full or cluster metadata is unavailable before throwing TimeoutException.
        // - connections.max.idle.ms = 540000 (9 min): closes idle broker TCP sockets after 9
        //   minutes of inactivity; the client transparently reconnects on the next request.
        // If Kafka docker services are not running, then each record will say "Failed to deliver record: " after 1 min.
        //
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

                // NOTE : There is no initTransaction, commitTransaction here.
                // What Your OrderAvroSeedProducer Actually Gives You
                // 1. Idempotent writes (enable.idempotence=true + acks=all):
                // Per-partition deduplication across retries/failovers (no duplicate batches on the same partition from network/broker retries).
                // 2. No cross-partition atomicity or offset coordination:
                // If it crashes halfway through the 100 records,
                // the first N records already committed to raw-orders-avro stay visible—even to read_committed consumers—
                // because non-transactional messages have no abort/commit boundary.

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
