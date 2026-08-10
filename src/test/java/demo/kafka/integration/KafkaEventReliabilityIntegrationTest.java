package demo.kafka.integration;

import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import com.github.tomakehurst.wiremock.stubbing.Scenario;
import demo.kafka.lib.KafkaClient;
import demo.kafka.exception.KafkaDemoRetryableException;
import demo.kafka.repository.OutboxEventRepository;
import demo.kafka.repository.ProcessedEventRepository;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.support.SendResult;
import org.apache.kafka.common.header.Header;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.context.EmbeddedKafka;

import static com.github.tomakehurst.wiremock.client.WireMock.exactly;
import static com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor;
import static com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo;
import static com.github.tomakehurst.wiremock.client.WireMock.verify;
import static demo.kafka.util.TestEventData.buildDemoInboundEvent;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;

@EmbeddedKafka(controlledShutdown = true, topics = {
        KafkaEventReliabilityIntegrationTest.INBOUND_TOPIC,
        KafkaEventReliabilityIntegrationTest.DLT_TOPIC
})
class KafkaEventReliabilityIntegrationTest extends IntegrationTestBase {

    static final String INBOUND_TOPIC = "demo-idempotent-with-outbox-inbound-topic";
    static final String DLT_TOPIC = INBOUND_TOPIC + ".DLT";
    static final String IDEMPOTENCY_KEY = "Idempotency-Key";

    @Autowired
    private OutboxEventRepository outboxEventRepository;

    @Autowired
    private ProcessedEventRepository processedEventRepository;

    @Autowired
    private DltReceiver dltReceiver;

    @Autowired
    private MeterRegistry meterRegistry;

    @Configuration
    static class TestConfig {
        @Bean
        DltReceiver dltReceiver() {
            return new DltReceiver();
        }
    }

    static class DltReceiver {
        private final BlockingQueue<ConsumerRecord<String, String>> records = new LinkedBlockingQueue<>();

        @KafkaListener(topics = DLT_TOPIC, groupId = "KafkaEventReliabilityIntegrationTest-dlt")
        void receive(ConsumerRecord<String, String> record) {
            records.add(record);
        }
    }

    @BeforeEach
    void resetState() {
        super.setUp();
        dltReceiver.records.clear();
        outboxEventRepository.deleteAll();
        processedEventRepository.deleteAll();
    }

    @Test
    void transientServerFailuresAreRetriedWithTheSameIdempotencyKey() throws Exception {
        String key = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();
        String url = "/api/kafkaidempotentconsumerdemo/" + key;

        stubWiremock(url, 500, "first failure", "transient", Scenario.STARTED, "second-failure");
        stubWiremock(url, 500, "second failure", "transient", "second-failure", "success");
        stubWiremock(url, 200, "Success", "transient", "success", "done");
        double retriesBefore = counter("kafka.consumer.retry", "topic", INBOUND_TOPIC);
        double dltBefore = counter("kafka.consumer.dlt", "topic", INBOUND_TOPIC);
        double successBefore = counter("kafka.consumer.processing", "topic", INBOUND_TOPIC, "result", "success");

        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));

        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(outboxEventRepository::count, equalTo(1L));

        verify(exactly(3), getRequestedFor(urlEqualTo(url))
                .withHeader(IDEMPOTENCY_KEY, com.github.tomakehurst.wiremock.client.WireMock.equalTo(eventId)));
        assertThat(counter("kafka.consumer.retry", "topic", INBOUND_TOPIC) - retriesBefore, equalTo(2.0));
        assertThat(counter("kafka.consumer.dlt", "topic", INBOUND_TOPIC) - dltBefore, equalTo(0.0));
        assertThat(counter("kafka.consumer.processing", "topic", INBOUND_TOPIC, "result", "success") - successBefore, equalTo(1.0));
        assertThat(meterRegistry.find("kafka.consumer.processing").tag("result", "error").counter(), equalTo(null));
        assertThat(dltReceiver.records.poll(500, TimeUnit.MILLISECONDS), equalTo(null));
    }

    @Test
    void exhaustedServerFailuresArePublishedOnceToDltAndRollbackDatabaseWrites() throws Exception {
        String key = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();
        String url = "/api/kafkaidempotentconsumerdemo/" + key;
        stubWiremock(url, 500, "permanent failure");
        double retriesBefore = counter("kafka.consumer.retry", "topic", INBOUND_TOPIC);
        double dltBefore = counter("kafka.consumer.dlt", "topic", INBOUND_TOPIC);

        SendResult sendResult = sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));

        ConsumerRecord<String, String> dltRecord = dltReceiver.records.poll(10, TimeUnit.SECONDS);

        assertThat(dltRecord, notNullValue());
        assertThat(dltRecord.topic(), equalTo(DLT_TOPIC));
        assertThat(headerValue(dltRecord, KafkaClient.EVENT_ID_HEADER_KEY), equalTo(eventId));
        assertThat(headerValue(dltRecord, KafkaHeaders.DLT_ORIGINAL_TOPIC), equalTo(INBOUND_TOPIC));
        assertThat(intHeaderValue(dltRecord, KafkaHeaders.DLT_ORIGINAL_PARTITION), equalTo(sendResult.getRecordMetadata().partition()));
        assertThat(longHeaderValue(dltRecord, KafkaHeaders.DLT_ORIGINAL_OFFSET), equalTo(sendResult.getRecordMetadata().offset()));
        assertThat(headerValue(dltRecord, KafkaHeaders.DLT_EXCEPTION_FQCN), notNullValue());
        assertThat(headerValue(dltRecord, KafkaHeaders.DLT_EXCEPTION_CAUSE_FQCN), equalTo(KafkaDemoRetryableException.class.getName()));
        verify(exactly(3), getRequestedFor(urlEqualTo(url))
                .withHeader(IDEMPOTENCY_KEY, com.github.tomakehurst.wiremock.client.WireMock.equalTo(eventId)));
        assertThat(counter("kafka.consumer.retry", "topic", INBOUND_TOPIC) - retriesBefore, equalTo(2.0));
        assertThat(counter("kafka.consumer.dlt", "topic", INBOUND_TOPIC) - dltBefore, equalTo(1.0));
        assertThat(processedEventRepository.findById(UUID.fromString(eventId)).isEmpty(), equalTo(true));
        assertThat(outboxEventRepository.count(), equalTo(0L));
        assertThat(dltReceiver.records.poll(500, TimeUnit.MILLISECONDS), equalTo(null));

        String followUpKey = key;
        String followUpEventId = UUID.randomUUID().toString();
        resetWiremock();
        stubWiremock("/api/kafkaidempotentconsumerdemo/" + followUpKey, 200, "Success");
        SendResult followUpResult = sendMessage(
                INBOUND_TOPIC,
                followUpEventId,
                followUpKey,
                buildDemoInboundEvent(followUpKey));
        assertThat(followUpResult.getRecordMetadata().partition(), equalTo(sendResult.getRecordMetadata().partition()));
        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(outboxEventRepository::count, equalTo(1L));
    }

    @Test
    void duplicateDeliveriesProduceOneOutcomeAndBoundedMetrics() throws Exception {
        String key = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();
        String url = "/api/kafkaidempotentconsumerdemo/" + key;
        stubWiremock(url, 200, "Success");
        double successBefore = counter("kafka.consumer.processing", "topic", INBOUND_TOPIC, "result", "success");
        double duplicateBefore = counter("kafka.consumer.processing", "topic", INBOUND_TOPIC, "result", "duplicate");

        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));
        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));
        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));

        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(outboxEventRepository.count(), equalTo(1L));
            assertThat(counter("kafka.consumer.processing", "topic", INBOUND_TOPIC, "result", "success") - successBefore, equalTo(1.0));
            assertThat(counter("kafka.consumer.processing", "topic", INBOUND_TOPIC, "result", "duplicate") - duplicateBefore, equalTo(2.0));
        });
        verify(exactly(1), getRequestedFor(urlEqualTo(url)));
    }

    @Test
    void rateLimitResponseIsRetriedAndThenSucceeds() throws Exception {
        String key = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();
        String url = "/api/kafkaidempotentconsumerdemo/" + key;

        stubWiremock(url, 429, "rate limited", "rate-limit", Scenario.STARTED, "success");
        stubWiremock(url, 200, "Success", "rate-limit", "success", "done");

        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));

        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(outboxEventRepository::count, equalTo(1L));
        verify(exactly(2), getRequestedFor(urlEqualTo(url))
                .withHeader(IDEMPOTENCY_KEY, com.github.tomakehurst.wiremock.client.WireMock.equalTo(eventId)));
        assertThat(dltReceiver.records.poll(500, TimeUnit.MILLISECONDS), equalTo(null));
    }

    @Test
    void dltRecordCanBeReplayedWithTheSameEventIdAfterDependencyRecovery() throws Exception {
        String key = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();
        String url = "/api/kafkaidempotentconsumerdemo/" + key;
        stubWiremock(url, 500, "dependency unavailable");

        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));
        ConsumerRecord<String, String> dltRecord = dltReceiver.records.poll(10, TimeUnit.SECONDS);
        assertThat(dltRecord, notNullValue());

        resetWiremock();
        stubWiremock(url, 200, "Success");
        sendRawMessage(INBOUND_TOPIC, eventId, dltRecord.key(), dltRecord.value());

        Awaitility.await().atMost(10, TimeUnit.SECONDS)
                .until(outboxEventRepository::count, equalTo(1L));
        assertThat(processedEventRepository.findById(UUID.fromString(eventId)).isPresent(), equalTo(true));
    }

    @Test
    void clientFailureIsNotRetriedAndIsPublishedToDlt() throws Exception {
        String key = UUID.randomUUID().toString();
        String eventId = UUID.randomUUID().toString();
        String url = "/api/kafkaidempotentconsumerdemo/" + key;
        stubWiremock(url, 400, "invalid request");

        sendMessage(INBOUND_TOPIC, eventId, key, buildDemoInboundEvent(key));

        assertThat(dltReceiver.records.poll(10, TimeUnit.SECONDS), notNullValue());
        verify(exactly(1), getRequestedFor(urlEqualTo(url)));
        assertThat(processedEventRepository.findById(UUID.fromString(eventId)).isEmpty(), equalTo(true));
        assertThat(outboxEventRepository.count(), equalTo(0L));
    }

    @Test
    void malformedPayloadIsNotRetriedAndIsPublishedToDlt() throws Exception {
        String eventId = UUID.randomUUID().toString();
        double retriesBefore = counter("kafka.consumer.retry", "topic", INBOUND_TOPIC);

        sendRawMessage(INBOUND_TOPIC, eventId, "malformed", "{not-json");

        ConsumerRecord<String, String> dltRecord = dltReceiver.records.poll(10, TimeUnit.SECONDS);
        assertThat(dltRecord, notNullValue());
        assertThat(headerValue(dltRecord, KafkaClient.EVENT_ID_HEADER_KEY), equalTo(eventId));
        assertThat(counter("kafka.consumer.retry", "topic", INBOUND_TOPIC) - retriesBefore, equalTo(0.0));
        assertThat(processedEventRepository.findById(UUID.fromString(eventId)).isEmpty(), equalTo(true));
        assertThat(outboxEventRepository.count(), equalTo(0L));
    }

    @Test
    void invalidEventIdIsNotRetriedAndIsPublishedToDlt() throws Exception {
        String invalidEventId = "not-a-uuid";
        double retriesBefore = counter("kafka.consumer.retry", "topic", INBOUND_TOPIC);

        sendMessage(INBOUND_TOPIC, invalidEventId, "invalid-id", buildDemoInboundEvent("invalid-id"));

        ConsumerRecord<String, String> dltRecord = dltReceiver.records.poll(10, TimeUnit.SECONDS);
        assertThat(dltRecord, notNullValue());
        assertThat(headerValue(dltRecord, KafkaClient.EVENT_ID_HEADER_KEY), equalTo(invalidEventId));
        assertThat(counter("kafka.consumer.retry", "topic", INBOUND_TOPIC) - retriesBefore, equalTo(0.0));
        verify(exactly(0), getRequestedFor(urlEqualTo("/api/kafkaidempotentconsumerdemo/invalid-id")));
        assertThat(outboxEventRepository.count(), equalTo(0L));
    }

    private String headerValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : new String(header.value(), StandardCharsets.UTF_8);
    }

    private Integer intHeaderValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : ByteBuffer.wrap(header.value()).getInt();
    }

    private Long longHeaderValue(ConsumerRecord<String, String> record, String name) {
        Header header = record.headers().lastHeader(name);
        return header == null ? null : ByteBuffer.wrap(header.value()).getLong();
    }

    private double counter(String name, String... tags) {
        return meterRegistry.counter(name, tags).count();
    }
}
