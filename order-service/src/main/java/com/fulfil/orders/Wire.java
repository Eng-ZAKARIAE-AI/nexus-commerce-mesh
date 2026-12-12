package com.fulfil.orders;

import com.fasterxml.jackson.databind.JsonNode;
import com.fulfil.contracts.v1.Envelope;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.core.io.ClassPathResource;
import org.springframework.stereotype.Component;

@Component
class Wire {
    private final Map<String,Integer> subjects = new HashMap<>();
    private final Set<String> known = ConcurrentHashMap.newKeySet();
    private final Directory directory;

    Wire(Directory directory) throws IOException {
        this.directory = directory;
        String schema = new ClassPathResource("fulfil/v1/envelope.proto").getContentAsString(StandardCharsets.UTF_8);
        String registry = directory.url("registry");
        for (String topic : List.of("inventory.commands","order.events","inventory.events","payment.events")) {
            var result = directory.http.post().uri(registry + "/subjects/" + topic + "-value")
                .body(Map.of("schemaType", "PROTOBUF", "schema", schema)).retrieve().body(JsonNode.class);
            subjects.put(topic, result.required("id").asInt());
            known.add(topic + ":" + subjects.get(topic));
        }
    }

    // Confluent framing: magic, big-endian schema ID, compact message-index path [0].
    byte[] encode(String topic, Envelope event) {
        return ByteBuffer.allocate(6 + event.getSerializedSize()).put((byte)0)
            .putInt(subjects.get(topic)).put((byte)0).put(event.toByteArray()).array();
    }

    Envelope decode(String topic, byte[] data) {
        if (data == null || data.length < 7) throw new IllegalArgumentException("Truncated frame");
        var buffer = ByteBuffer.wrap(data);
        if (buffer.get() != 0) throw new IllegalArgumentException("Bad magic byte");
        int id = buffer.getInt();
        if (buffer.get() != 0 || !registered(topic, id))
            throw new IllegalArgumentException("Unexpected subject or record");
        try { return Envelope.parseFrom(buffer.slice()); }
        catch (InvalidProtocolBufferException ex) { throw new IllegalArgumentException("Bad protobuf", ex); }
    }

    private boolean registered(String topic, int id) {
        if (id < 1 || !subjects.containsKey(topic)) return false;
        String key = topic + ":" + id;
        if (known.contains(key)) return true;
        try {
            var versions = directory.http.get().uri(directory.url("registry") + "/schemas/ids/{id}/versions", id)
                .retrieve().body(JsonNode.class);
            for (var version : versions) {
                if ((topic + "-value").equals(version.path("subject").asText())) {
                    known.add(key);
                    return true;
                }
            }
        } catch (HttpClientErrorException.NotFound ignored) {
            return false;
        }
        return false;
    }
}
