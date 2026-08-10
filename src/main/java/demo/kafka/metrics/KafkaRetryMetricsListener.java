package demo.kafka.metrics;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
public class KafkaRetryMetricsListener implements RetryListener {

    private final KafkaProcessingMetrics metrics;

    @Override
    public void failedDelivery(ConsumerRecord<?, ?> record, Exception exception, int deliveryAttempt) {
        // Retry attempts are counted when the listener is actually invoked again.
    }

    @Override
    public void recovered(ConsumerRecord<?, ?> record, Exception exception) {
        metrics.recordDlt(record.topic());
    }
}
