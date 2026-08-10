package demo.kafka.consumer;

import java.util.concurrent.atomic.AtomicInteger;

import demo.kafka.event.DemoInboundEvent;
import demo.kafka.mapper.JsonMapper;
import demo.kafka.metrics.KafkaProcessingMetrics;
import demo.kafka.service.DemoService;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

@Slf4j
@RequiredArgsConstructor
@Component
public class KafkaNonIdempotentConsumer {

    final AtomicInteger counter = new AtomicInteger();
    final DemoService demoRetryService;
    final KafkaProcessingMetrics metrics;

    @KafkaListener(topics = "demo-non-idempotent-inbound-topic", groupId = "kafkaConsumerGroup", containerFactory = "kafkaListenerContainerFactory")
    public void listen(@Header(KafkaHeaders.RECEIVED_KEY) String key,
                       @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                       @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                       @Header(KafkaHeaders.OFFSET) long offset,
                       @Header(value = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer deliveryAttempt,
                       @Payload final String payload) {
        counter.getAndIncrement();
        metrics.recordRetry(topic, deliveryAttempt);
        log.debug("Received message [" +counter.get()+ "] - key: " + key + " - payload: " + payload);
        Timer.Sample sample = metrics.start();
        DemoInboundEvent event = JsonMapper.readFromJson(payload, DemoInboundEvent.class);
        String idempotencyKey = topic + ":" + partition + ":" + offset;
        demoRetryService.processNonIdempotent(key, idempotencyKey, event);
        metrics.recordCompleted(sample, topic, "success");
    }
}
