package com.fulfil.orders;

import java.time.Duration;
import java.util.*;
import org.apache.kafka.common.TopicPartition;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController
class Dlq {
    private final ConsumerFactory<String,byte[]> factory;

    Dlq(ConsumerFactory<String,byte[]> factory) { this.factory = factory; }

    record Entry(int partition, long offset, String error, long timestamp) {}

    @GetMapping("/admin/dlq")
    List<Entry> inspect(@RequestParam String topic) {
        if (!Set.of("inventory.events.order.dlq", "payment.events.order.dlq",
                "inventory.commands.inventory.dlq", "order.events.read.dlq",
                "order.events.payment.dlq", "chaos.events.read.dlq").contains(topic))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown DLQ");
        var entries = new ArrayList<Entry>();
        try (var reader = factory.createConsumer("dlq-inspector", null)) {
            var partitions = reader.partitionsFor(topic, Duration.ofSeconds(3)).stream()
                .map(p -> new TopicPartition(topic, p.partition())).toList();
            reader.assign(partitions);
            var start = reader.beginningOffsets(partitions, Duration.ofSeconds(3));
            var end = reader.endOffsets(partitions, Duration.ofSeconds(3));
            partitions.forEach(p -> reader.seek(p, Math.max(start.get(p), end.get(p)-50)));
            long deadline = System.nanoTime() + 3_000_000_000L;
            while (partitions.stream().anyMatch(p -> reader.position(p) < end.get(p))) {
                if (System.nanoTime() >= deadline) throw new ResponseStatusException(HttpStatus.GATEWAY_TIMEOUT);
                reader.poll(Duration.ofMillis(200)).forEach(r -> entries.add(
                    new Entry(r.partition(), r.offset(), Replies.header(r.headers(),"error"), r.timestamp())));
            }
        }
        return entries.stream().sorted(Comparator.comparingLong(Entry::timestamp).reversed()).limit(50).toList();
    }
}
