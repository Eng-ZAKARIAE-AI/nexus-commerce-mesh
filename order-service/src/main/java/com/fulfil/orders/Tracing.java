package com.fulfil.orders;

import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.trace.*;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.*;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.exporter.otlp.metrics.OtlpGrpcMetricExporter;
import io.opentelemetry.sdk.metrics.*;
import io.opentelemetry.sdk.metrics.export.PeriodicMetricReader;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import jakarta.annotation.PreDestroy;
import jakarta.servlet.*;
import jakarta.servlet.http.*;
import java.io.IOException;
import java.time.Duration;
import java.util.*;
import java.util.function.LongSupplier;
import org.slf4j.*;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.annotation.Order;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

@Component
@Order(Integer.MIN_VALUE + 10)
class Tracing extends OncePerRequestFilter {
    private static final Logger log = LoggerFactory.getLogger(Tracing.class);
    private static final W3CTraceContextPropagator W3C = W3CTraceContextPropagator.getInstance();
    private static final TextMapGetter<Map<String,String>> GET = new TextMapGetter<>() {
        public Iterable<String> keys(Map<String,String> headers) { return headers.keySet(); }
        public String get(Map<String,String> headers, String key) { return headers.get(key); }
    };
    private final SdkTracerProvider spans;
    private final SdkMeterProvider metrics;

    Tracing(@Value("${fulfil.collector}") String endpoint) {
        var resource = Resource.getDefault().merge(Resource.create(
            Attributes.of(AttributeKey.stringKey("service.name"), "order-service")));
        var traces = SdkTracerProvider.builder().setResource(resource);
        var meters = SdkMeterProvider.builder().setResource(resource);
        if (!endpoint.isBlank()) {
            traces.addSpanProcessor(BatchSpanProcessor.builder(
                OtlpGrpcSpanExporter.builder().setEndpoint(endpoint).build()).build());
            meters.registerMetricReader(PeriodicMetricReader.builder(
                OtlpGrpcMetricExporter.builder().setEndpoint(endpoint).build())
                .setInterval(Duration.ofSeconds(5)).build());
        }
        spans = traces.build();
        metrics = meters.build();
    }

    void stuckMetric(LongSupplier count) {
        metrics.get("fulfil").counterBuilder("saga_compensation_failed")
            .buildWithCallback(m -> m.record(count.getAsLong()));
    }

    static Map<String,String> headers() {
        Map<String,String> map = new HashMap<>();
        W3C.inject(Context.current(), map, Map::put);
        map.put("X-Correlation-ID", Span.current().getSpanContext().getTraceId());
        return map;
    }

    SpanScope start(String name, SpanKind kind, String parent, String state) {
        var context = W3C.extract(Context.root(), Map.of("traceparent", Objects.toString(parent, ""),
            "tracestate", Objects.toString(state, "")), GET);
        Span span = spans.get("fulfil").spanBuilder(name).setSpanKind(kind).setParent(context).startSpan();
        String id = span.getSpanContext().getTraceId();
        span.setAttribute("X-Correlation-ID", id);
        var scope = new SpanScope(span, span.makeCurrent(), MDC.get("traceId"));
        MDC.put("traceId", id);
        log.info("{}", name);
        return scope;
    }

    record SpanScope(Span span, Scope current, String prior) implements AutoCloseable {
        public void close() {
            current.close();
            span.end();
            if (prior == null) MDC.remove("traceId"); else MDC.put("traceId", prior);
        }
    }

    @Override
    protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
            throws IOException, ServletException {
        if (req.getRequestURI().startsWith("/actuator/")) {
            chain.doFilter(req, res);
            return;
        }
        try (var scope = start(req.getMethod() + " " + req.getRequestURI(), SpanKind.SERVER,
                req.getHeader("traceparent"), req.getHeader("tracestate"))) {
            res.setHeader("X-Correlation-ID", scope.span().getSpanContext().getTraceId());
            chain.doFilter(req, res);
            scope.span().setAttribute("http.response.status_code", res.getStatus());
            if (res.getStatus() >= 500) scope.span().setStatus(StatusCode.ERROR);
        }
    }

    @PreDestroy
    void shutdown() { metrics.close(); spans.close(); }
}
