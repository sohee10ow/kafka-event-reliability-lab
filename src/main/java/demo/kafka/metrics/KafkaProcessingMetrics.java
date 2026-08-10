package demo.kafka.metrics;

import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class KafkaProcessingMetrics {

    private final MeterRegistry registry;

    public Timer.Sample start() {
        return Timer.start(registry);
    }

    public void recordCompleted(Timer.Sample sample, String topic, String result) {
        registry.counter("kafka.consumer.processing", "topic", topic, "result", result).increment();
        sample.stop(registry.timer("kafka.consumer.processing.duration", "topic", topic, "result", result));
    }

    public void recordRetry(String topic, Integer deliveryAttempt) {
        if (deliveryAttempt != null && deliveryAttempt > 1) {
            registry.counter("kafka.consumer.retry", "topic", topic).increment();
        }
    }

    public void recordDlt(String topic) {
        registry.counter("kafka.consumer.dlt", "topic", topic).increment();
    }
}
