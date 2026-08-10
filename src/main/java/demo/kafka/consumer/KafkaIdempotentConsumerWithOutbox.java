package demo.kafka.consumer;

import java.util.concurrent.atomic.AtomicInteger;

import demo.kafka.event.DemoInboundEvent;
import demo.kafka.exception.DuplicateEventException;
import demo.kafka.lib.KafkaClient;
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
public class KafkaIdempotentConsumerWithOutbox {

    final AtomicInteger counter = new AtomicInteger();
    final DemoService demoRetryService;
    final KafkaProcessingMetrics metrics;

    @KafkaListener(topics = "demo-idempotent-with-outbox-inbound-topic", groupId = "kafkaConsumerGroup", containerFactory = "kafkaListenerContainerFactory")
    public void listen(@Header(KafkaClient.EVENT_ID_HEADER_KEY) String eventId,
                       @Header(KafkaHeaders.RECEIVED_KEY) String key,
                       @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                       @Header(value = KafkaHeaders.DELIVERY_ATTEMPT, required = false) Integer deliveryAttempt,
                       @Payload final String payload) {
        counter.getAndIncrement();
        metrics.recordRetry(topic, deliveryAttempt);
        log.debug("Received message [" +counter.get()+ "] - eventId: "+eventId+" - key: " + key + " - payload: " + payload);
        Timer.Sample sample = metrics.start();
        String result = "error";
        try {
            DemoInboundEvent event = JsonMapper.readFromJson(payload, DemoInboundEvent.class);
            demoRetryService.processIdempotentAndOutbox(eventId, key, event);
            result = "success";
        } catch (DuplicateEventException e) {
            // Update consumer offsets to ensure event is not again redelivered.
            result = "duplicate";
            log.debug("Duplicate message received: "+ e.getMessage());
        } finally {
            metrics.recordCompleted(sample, topic, result);
        }
    }
}
