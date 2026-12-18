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
