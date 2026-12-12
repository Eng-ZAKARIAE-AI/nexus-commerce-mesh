package com.fulfil.orders;

import com.fulfil.contracts.v1.Envelope;
import com.google.protobuf.InvalidProtocolBufferException;
import io.opentelemetry.api.trace.SpanKind;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
class Outbox {
    private final JdbcTemplate db;
    private final KafkaTemplate<String,byte[]> kafka;
    private final Wire wire;
    private final Tracing tracing;

    Outbox(JdbcTemplate db, KafkaTemplate<String,byte[]> kafka, Wire wire, Tracing tracing) {
        this.db = db;
        this.kafka = kafka;
        this.wire = wire;
        this.tracing = tracing;
    }

    private record Head(long seq, String topic, Envelope event, String state) {}

    @Transactional
    public int publish() {
        var heads = db.query("""
            select seq, topic, payload, tracestate from outbox o
            where published_at is null and available_at <= now()
              and not exists (select 1 from outbox p where p.aggregate_id=o.aggregate_id
                              and p.seq<o.seq and p.published_at is null)
            order by seq limit 100 for update of o skip locked
            """, (r,i) -> {
                try {
                    return new Head(r.getLong(1), r.getString(2), Envelope.parseFrom(r.getBytes(3)), r.getString(4));
                } catch (InvalidProtocolBufferException ex) { throw new SQLException(ex); }
            });
        if (heads.isEmpty()) return 0;
        var sends = heads.stream().map(head -> {
            try (var ignored = tracing.start("publish " + head.topic, SpanKind.PRODUCER,
                    head.event.getTraceparent(), head.state)) {
                var headers = Tracing.headers();
                var event = head.event.toBuilder().setTraceparent(headers.get("traceparent")).build();
                var record = new ProducerRecord<>(head.topic, event.getAggregateId(), wire.encode(head.topic, event));
                headers.forEach((name,value) -> record.headers().add(name, value.getBytes(StandardCharsets.UTF_8)));
                return kafka.send(record);
            }
        }).toArray(CompletableFuture[]::new);
        CompletableFuture.allOf(sends).orTimeout(12, TimeUnit.SECONDS).join();
        db.batchUpdate("update outbox set published_at=now() where seq=?",
            heads.stream().map(h -> new Object[]{h.seq}).toList());
        return heads.size();
    }
}
