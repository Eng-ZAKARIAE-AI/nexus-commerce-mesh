package com.fulfil.orders;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.ContextClosedEvent;
import org.springframework.context.event.EventListener;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
class Directory {
    final RestClient http;
    final String consul;
    private final String id = "order-service-" + UUID.randomUUID();

    Directory(@Value("${fulfil.consul}") String consul) {
        this.consul = consul;
        var factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(1000);
        factory.setReadTimeout(4000);
        http = RestClient.builder().requestFactory(factory).build();
    }

    String address(String name) {
        JsonNode nodes = http.get().uri(consul + "/v1/health/service/{name}?passing=true", name)
            .retrieve().body(JsonNode.class);
        if (nodes == null || nodes.isEmpty()) throw new IllegalStateException("Unavailable: " + name);
        var node = nodes.get(ThreadLocalRandom.current().nextInt(nodes.size())).required("Service");
        return node.required("Address").asText() + ":" + node.required("Port").asInt();
    }

    String url(String name) {
        return "http://" + address(name);
    }

    @EventListener
    void register(ApplicationReadyEvent event) {
        var env = event.getApplicationContext().getEnvironment();
        var host = env.getRequiredProperty("fulfil.host");
        int port = env.getRequiredProperty("local.server.port", Integer.class);
        http.put().uri(consul + "/v1/agent/service/register").body(Map.of(
            "Name", "order-service", "ID", id, "Address", host, "Port", port,
            "Check", Map.of("HTTP", "http://" + host + ":" + port + "/actuator/health",
                "Interval", "5s", "Timeout", "3s", "DeregisterCriticalServiceAfter", "1m")
        )).retrieve().toBodilessEntity();
    }

    @EventListener
    void deregister(ContextClosedEvent event) {
        http.put().uri(consul + "/v1/agent/service/deregister/" + id).retrieve().toBodilessEntity();
    }
}
