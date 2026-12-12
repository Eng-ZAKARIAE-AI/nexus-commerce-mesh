package com.fulfil.orders;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.core.JsonProcessingException;
import io.github.resilience4j.bulkhead.*;
import io.github.resilience4j.circuitbreaker.*;
import io.github.resilience4j.core.IntervalFunction;
import io.github.resilience4j.retry.*;
import io.github.resilience4j.timelimiter.*;
import jakarta.annotation.PreDestroy;
import jakarta.validation.*;
import jakarta.validation.constraints.*;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.*;
import org.slf4j.*;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
class Settings {
    record Policy(@Min(1) @Max(100) int failureRateThreshold,
                  @Positive long slowCallDurationThresholdMs, @Positive int window, @Positive int minimumCalls,
                  @Positive int coreThreads, @Positive @Max(128) int maxThreads, @Positive int queueCapacity,
                  @Positive @Max(60000) long timeLimitMs, @Min(1) @Max(8) int retryAttempts,
                  @DecimalMin("0.01") @DecimalMax("1") double jitter) {}
    record Deadlines(@Positive int pendingMs, @Positive int inventoryReservedMs,
                     @Positive int paymentPendingMs, @Positive int paymentCompletedMs,
                     @Positive int compensatingMs, @Positive int recoveryMs,
                     @Positive int backoffMs, @Min(1) @Max(20) int maxAttempts) {}
    record Config(@Valid @NotNull Policy payment, @Valid @NotNull Deadlines saga) {}
    record Catalog(@Positive int version, @NotNull @Pattern(regexp="[A-Z]{3}") String currency,
                   @NotEmpty Map<String,@Positive @Max(90071992547L) Long> pricesMinor) {}
    record Limits(Policy policy, CircuitBreaker circuit, ThreadPoolBulkhead pool,
                  TimeLimiter timer, Retry retry) {
        static Limits build(Policy p) {
            if (p.minimumCalls > p.window || p.coreThreads > p.maxThreads)
                throw new IllegalArgumentException("Inconsistent payment policy");
            var circuit = CircuitBreakerRegistry.ofDefaults().circuitBreaker("payment",
                CircuitBreakerConfig.custom().failureRateThreshold(p.failureRateThreshold)
                .slidingWindowSize(p.window).minimumNumberOfCalls(p.minimumCalls)
                .slowCallDurationThreshold(Duration.ofMillis(p.slowCallDurationThresholdMs)).build());
            var timer = TimeLimiterRegistry.ofDefaults().timeLimiter("payment",
                TimeLimiterConfig.custom().timeoutDuration(Duration.ofMillis(p.timeLimitMs)).build());
            var retry = RetryRegistry.ofDefaults().retry("payment", RetryConfig.custom()
                .maxAttempts(p.retryAttempts).retryExceptions(Payments.TransientFailure.class)
                .intervalFunction(IntervalFunction.ofExponentialRandomBackoff(75L, 2.0, p.jitter)).build());
            var pool = ThreadPoolBulkheadRegistry.ofDefaults().bulkhead("payment",
                ThreadPoolBulkheadConfig.custom().coreThreadPoolSize(p.coreThreads)
                .maxThreadPoolSize(p.maxThreads).queueCapacity(p.queueCapacity).build());
            return new Limits(p, circuit, pool, timer, retry);
        }
    }
    record Live(Limits limits, Deadlines deadlines) {}

    private static final Logger log = LoggerFactory.getLogger(Settings.class);
    private final Directory directory;
    private final Validator validator;
    private final ObjectMapper mapper;
    final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService retired = Executors.newVirtualThreadPerTaskExecutor();
    private volatile Live live;
    private volatile Catalog catalog;
    private String index = "0";

    Settings(Directory directory, Validator validator, ObjectMapper mapper) {
        this.mapper = mapper;
        this.directory = directory;
        this.validator = validator;
        reload();
        refreshCatalog();
    }

    Live current() { return live; }
    Catalog catalog() { return catalog; }

    private <T> T parse(String body, Class<T> type) {
        T value;
        try { value = mapper.readValue(body, type); }
        catch (JsonProcessingException ex) { throw new IllegalArgumentException("Malformed KV document", ex); }
        var errors = validator.validate(value);
        if (!errors.isEmpty()) throw new ConstraintViolationException(errors);
        return value;
    }

    @Scheduled(fixedDelay=1000, initialDelay=1000)
    void watch() {
        try { reload(); }
        catch (RuntimeException ex) { log.warn("Keeping last valid payment and saga settings", ex); }
    }

    @Scheduled(fixedDelay=5000, initialDelay=5000)
    void refreshCatalog() {
        catalog = parse(directory.http.get().uri(directory.consul + "/v1/kv/config/catalog/data?raw")
            .retrieve().body(String.class), Catalog.class);
    }

    synchronized void reload() {
        var reply = directory.http.get().uri(directory.consul +
            "/v1/kv/config/order-service/data?raw&index={index}&wait=2s", index)
            .retrieve().toEntity(String.class);
        var next = parse(reply.getBody(), Config.class);
        var old = live;
        var limits = old != null && old.limits.policy.equals(next.payment)
            ? old.limits : Limits.build(next.payment);
        live = new Live(limits, next.saga);
        index = reply.getHeaders().getFirst("X-Consul-Index");
        if (old != null && old.limits != limits) {
            retired.submit(() -> {
                try { Thread.sleep(old.limits.policy.timeLimitMs + 1000); }
                catch (InterruptedException ex) { Thread.currentThread().interrupt(); }
                finally { close(old.limits); }
            });
            log.info("Rebuilt payment resilience registries at Consul index {}", index);
        }
    }

    private void close(Limits limits) {
        try { limits.pool.close(); }
        catch (Exception ex) { log.warn("Closing retired pool", ex); }
    }

    @PreDestroy
    void stop() { timer.shutdown(); retired.shutdownNow(); close(live.limits); }
}
