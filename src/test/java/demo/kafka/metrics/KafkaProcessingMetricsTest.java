package demo.kafka.metrics;

import java.nio.charset.StandardCharsets;
import java.util.Set;
import java.util.stream.Collectors;

import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.jupiter.api.Test;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.closeTo;
import static org.hamcrest.Matchers.equalTo;

class KafkaProcessingMetricsTest {

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private final KafkaProcessingMetrics metrics = new KafkaProcessingMetrics(registry);
    private final KafkaRetryMetricsListener retryListener = new KafkaRetryMetricsListener(metrics);

    @Test
    void recordsProcessingOutcomesAndDurationWithBoundedTags() {
        Timer.Sample successSample = metrics.start();
        metrics.recordCompleted(successSample, "orders", "success");
        Timer.Sample duplicateSample = metrics.start();
        metrics.recordCompleted(duplicateSample, "orders", "duplicate");

        assertThat(registry.counter("kafka.consumer.processing", "topic", "orders", "result", "success").count(), closeTo(1, 0.0));
        assertThat(registry.counter("kafka.consumer.processing", "topic", "orders", "result", "duplicate").count(), closeTo(1, 0.0));
        assertThat(registry.timer("kafka.consumer.processing.duration", "topic", "orders", "result", "success").count(), equalTo(1L));
        assertThat(registry.timer("kafka.consumer.processing.duration", "topic", "orders", "result", "duplicate").count(), equalTo(1L));
    }

    @Test
    void countsOnlyActualRetriesAndSuccessfulDltPublication() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("orders", 0, 1L, "key", "payload");

        metrics.recordRetry(record.topic(), 1);
        metrics.recordRetry(record.topic(), 2);
        metrics.recordRetry(record.topic(), 3);
        retryListener.recovered(record, new RuntimeException("exhausted"));

        assertThat(registry.counter("kafka.consumer.retry", "topic", "orders").count(), closeTo(2, 0.0));
        assertThat(registry.counter("kafka.consumer.dlt", "topic", "orders").count(), closeTo(1, 0.0));
    }

    @Test
    void neverUsesEventIdentifiersAsMetricTags() {
        ConsumerRecord<String, String> record = new ConsumerRecord<>("orders", 0, 1L, "user-42", "payload");
        record.headers().add(new RecordHeader("demo_eventIdHeader", "event-99".getBytes(StandardCharsets.UTF_8)));

        metrics.recordRetry(record.topic(), 2);
        metrics.recordCompleted(metrics.start(), "orders", "success");

        Set<String> tagKeys = registry.getMeters().stream()
                .map(Meter::getId)
                .flatMap(id -> id.getTags().stream())
                .map(tag -> tag.getKey())
                .collect(Collectors.toSet());

        assertThat(tagKeys, equalTo(Set.of("topic", "result")));
    }
}
