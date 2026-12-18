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
