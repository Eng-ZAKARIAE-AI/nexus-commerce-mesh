package com.fulfil.orders;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

final class Peers {
    private static final HttpServer http;
    static final String base;
    static volatile int status = 200, delay, threshold = 50;
    static volatile String paymentKey, trace, correlation;
    static final AtomicInteger calls = new AtomicInteger();

    static {
        try { http = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0); }
        catch (IOException e) { throw new ExceptionInInitializerError(e); }
        int port = http.getAddress().getPort();
        base = "http://127.0.0.1:" + port;
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                String body;
                int code = 200;
                exchange.getRequestBody().readAllBytes();
                if (path.startsWith("/v1/health/")) {
                    body = """
                        [{"Service":{"Address":"127.0.0.1","Port":%d}}]
                        """.formatted(port);
                } else if (path.equals("/v1/kv/config/catalog/data")) {
                    body = """
                        {"version":1,"currency":"USD","pricesMinor":{"SKU-1":1200}}
                        """;
                } else if (path.equals("/v1/kv/config/order-service/data")) {
                    exchange.getResponseHeaders().set("X-Consul-Index", "7");
                    body = """
                        {"payment":{"failureRateThreshold":%d,"slowCallDurationThresholdMs":500,
                        "window":4,"minimumCalls":2,"coreThreads":1,"maxThreads":2,
                        "queueCapacity":4,"timeLimitMs":900,"retryAttempts":2,"jitter":0.5},
                        "saga":{"pendingMs":5000,"inventoryReservedMs":2000,"paymentPendingMs":6000,
                        "paymentCompletedMs":1000,"compensatingMs":3000,"recoveryMs":500,
                        "backoffMs":250,"maxAttempts":3}}
                        """.formatted(threshold);
                } else if (path.startsWith("/subjects/")) body = "{\"id\":1}";
                else if (path.equals("/schemas/ids/2/versions")) body = "[{\"subject\":\"inventory.events-value\",\"version\":1}]";
                else if (path.endsWith("/token")) body = "{\"access_token\":\"test\",\"expires_in\":60}";
                else if (path.equals("/payments")) {
                    var h = exchange.getRequestHeaders();
                    paymentKey = h.getFirst("Idempotency-Key");
                    trace = h.getFirst("traceparent");
                    correlation = h.getFirst("X-Correlation-ID");
                    calls.incrementAndGet();
                    code = "Bearer test".equals(h.getFirst("Authorization")) ? status : 401;
                    try { Thread.sleep(delay); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                    body = "{\"outcome\":\"COMPLETED\"}";
                } else body = "true";
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                byte[] data = body.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(code, data.length);
                exchange.getResponseBody().write(data);
            }
        });
        http.start();
    }

    static void stop() { http.stop(0); }
}
