package com.fulfil.orders;

import com.fasterxml.jackson.databind.JsonNode;
import io.opentelemetry.api.trace.SpanKind;
import jakarta.annotation.PreDestroy;
import java.time.Instant;
import java.util.Map;
import java.util.concurrent.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.web.client.*;

@Component
class Payments {
    static class TransientFailure extends RuntimeException {
        TransientFailure(Throwable cause) { super(cause); }
    }
    private final Directory directory;
    private final Settings settings;
    private final String secret;
    private final Tracing tracing;
    private final Saga saga;
    private final ExecutorService callbacks = Executors.newVirtualThreadPerTaskExecutor();
    private volatile Token token;
    private record Token(String value, Instant expires) {}

    Payments(Directory directory, Settings settings, @Value("${fulfil.client-secret}") String secret,
             Tracing tracing, Saga saga) {
        this.directory = directory;
        this.settings = settings;
        this.secret = secret;
        this.tracing = tracing;
        this.saga = saga;
    }

    CompletionStage<Void> dispatch(Saga.Row row) {
        var limits = settings.current().limits();
        var until = Instant.now().plusMillis(limits.policy().timeLimitMs());
        try {
            return limits.circuit().executeCompletionStage(() ->
                limits.timer().executeCompletionStage(settings.timer, () ->
                    limits.pool().executeSupplier(() -> limits.retry().executeSupplier(() -> call(row, until)))))
                .handleAsync((result, error) -> {
                    if (error != null) fail(row, error);
                    return null;
                }, callbacks);
        } catch (RuntimeException error) {
            fail(row, error);
            return CompletableFuture.completedFuture(null);
        }
    }

    private void fail(Saga.Row row, Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) error = error.getCause();
        try (var ignored = tracing.start("payment.compensate", SpanKind.INTERNAL, row.parent(), row.traceState())) {
            saga.paymentUnavailable(row.sagaId(), error.getClass().getSimpleName());
        }
    }

    private String call(Saga.Row row, Instant until) {
        try (var ignored = tracing.start("POST /payments", SpanKind.CLIENT, row.parent(), row.traceState())) {
            var url = directory.url("payment-service");
            var bearer = accessToken();
            if (!Instant.now().isBefore(until) || !Instant.now().isBefore(row.deadline()))
                throw new IllegalStateException("Payment deadline elapsed");
            var response = directory.http.post().uri(url + "/payments")
                .headers(h -> {
                    h.setBearerAuth(bearer);
                    h.set("Idempotency-Key", row.sagaId().toString());
                    Tracing.headers().forEach(h::set);
                })
                .body(Map.of("orderId", row.orderId(), "version", row.version(),
                    "amountMinor", row.order().getAmountMinor(), "currency", row.order().getCurrency(),
                    "expiresAt", row.deadline().toString()))
                .retrieve().body(JsonNode.class);
            String outcome = response.required("outcome").asText();
            if (!outcome.equals("FAILED") && !outcome.equals("COMPLETED"))
                throw new IllegalArgumentException("Invalid payment outcome");
            return outcome; // Both decisions arrive through payment.events.
        } catch (ResourceAccessException ex) {
            throw new TransientFailure(ex);
        } catch (HttpStatusCodeException ex) {
            switch (ex.getStatusCode().value()) {
                case 502, 503, 504 -> throw new TransientFailure(ex);
                default -> throw ex;
            }
        }
    }

    private synchronized String accessToken() {
        if (token != null && token.expires.isAfter(Instant.now().plusSeconds(15))) return token.value;
        var form = new LinkedMultiValueMap<String,String>();
        form.add("grant_type","client_credentials");
        form.add("client_id","order-service");
        form.add("client_secret",secret);
        var data = directory.http.post()
            .uri(directory.url("keycloak") + "/realms/fulfil/protocol/openid-connect/token")
            .contentType(MediaType.APPLICATION_FORM_URLENCODED).body(form).retrieve().body(JsonNode.class);
        token = new Token(data.required("access_token").asText(),
            Instant.now().plusSeconds(data.required("expires_in").asLong()));
        return token.value;
    }

    @PreDestroy
    void close() { callbacks.close(); }
}
