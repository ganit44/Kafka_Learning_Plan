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
