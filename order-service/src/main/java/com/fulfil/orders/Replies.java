package com.fulfil.orders;

import io.opentelemetry.api.trace.SpanKind;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Headers;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
class Replies {
    private final Wire wire;
    private final Saga saga;
    private final Tracing tracing;
    private final KafkaTemplate<String,byte[]> kafka;
    private static final long[] DELAYS = {1000,10000,60000};

    Replies(Wire wire, Saga saga, Tracing tracing, KafkaTemplate<String,byte[]> kafka) {
        this.wire = wire;
        this.saga = saga;
        this.tracing = tracing;
        this.kafka = kafka;
    }

    static String header(Headers headers, String name) {
        var h = headers.lastHeader(name);
        return h == null || h.value() == null ? "" : new String(h.value(), StandardCharsets.UTF_8);
    }

    private static void set(Headers headers, String name, String value) {
        headers.remove(name).add(name, value.getBytes(StandardCharsets.UTF_8));
    }

    @KafkaListener(topics={"inventory.events","payment.events"}, concurrency="3")
    @KafkaListener(topics={"inventory.events.order.retry.1","payment.events.order.retry.1"})
    @KafkaListener(topics={"inventory.events.order.retry.2","payment.events.order.retry.2"})
    @KafkaListener(topics={"inventory.events.order.retry.3","payment.events.order.retry.3"})
    void consume(ConsumerRecord<String,byte[]> record, Acknowledgment ack) {
        String[] parts = record.topic().split("\\.order\\.retry\\.");
        String topic = parts[0];
        int attempt = parts.length == 1 ? 0 : Integer.parseInt(parts[1]);
        try {
            if (attempt > 0) {
                long due = Long.parseLong(header(record.headers(),"retry-at"));
                long remaining = Math.min(due - System.currentTimeMillis(), DELAYS[attempt-1]);
                if (remaining > 0) {
                    ack.nack(Duration.ofMillis(remaining));
                    return;
                }
            }
            var e = wire.decode(topic, record.value());
            if (!e.getAggregateId().equals(record.key()) || e.getVersion() <= 0 || !e.hasOccurredAt())
                throw new IllegalArgumentException("Invalid metadata");
            boolean valid = switch(e.getPayloadCase()) {
                case INVENTORY_RESERVED, INVENTORY_REJECTED, INVENTORY_RELEASED, INVENTORY_RELEASE_FAILED ->
                    topic.equals("inventory.events");
                case PAYMENT_COMPLETED, PAYMENT_FAILED -> topic.equals("payment.events");
                default -> false;
            };
            if (!valid) throw new IllegalArgumentException("Wrong topic");
            String parent = header(record.headers(), "traceparent");
            try (var ignored = tracing.start("consume " + topic, SpanKind.CONSUMER,
                    parent.isEmpty() ? e.getTraceparent() : parent, header(record.headers(), "tracestate"))) {
                saga.receive(e);
            }
        } catch (RuntimeException error) {
            boolean retry = !(error instanceof IllegalArgumentException) && attempt < DELAYS.length;
            String target = topic + ".order." + (retry ? "retry." + (attempt+1) : "dlq");
            var next = new ProducerRecord<>(target, record.partition(), record.key(), record.value());
            record.headers().forEach(h -> next.headers().add(h));
            if (attempt == 0) set(next.headers(), "source", topic + ":" + record.partition() + ":" + record.offset());
            set(next.headers(), "error", error.getClass().getSimpleName());
            if (retry) set(next.headers(), "retry-at", String.valueOf(System.currentTimeMillis()+DELAYS[attempt]));
            try {
                kafka.send(next).orTimeout(12, TimeUnit.SECONDS).join();
            } catch (RuntimeException unavailable) {
                ack.nack(Duration.ofSeconds(1));
                return;
            }
        }
        ack.acknowledge();
    }
}
