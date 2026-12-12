package com.fulfil.orders;

import com.fulfil.contracts.v1.*;
import com.google.protobuf.InvalidProtocolBufferException;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.FunctionCounter;
import io.opentelemetry.api.trace.SpanKind;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Instant;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;
import static com.fulfil.contracts.v1.Status.*;

@Service
class Saga {
    private final JdbcTemplate db;
    private final Settings settings;
    private final Tracing tracing;

    Saga(JdbcTemplate db, Settings settings, Tracing tracing, MeterRegistry metrics) {
        this.db = db;
        this.settings = settings;
        this.tracing = tracing;
        tracing.stuckMetric(this::stuck);
        FunctionCounter.builder("saga.compensation.failed", this, Saga::stuck).register(metrics);
    }

    private long stuck() {
        return db.queryForObject("select count(*) from saga_instance where state='COMPENSATION_FAILED'", Long.class);
    }

    record Row(UUID orderId, UUID sagaId, Status state, int attempt, Order order,
               String parent, String traceState, Instant deadline) {
        int version() { return order.getTimelineCount(); }
    }

    static final String SELECT = """
        select s.*, o.snapshot from saga_instance s join orders o on o.id=s.order_id
        """;

    static Row load(ResultSet rs, int i) throws SQLException {
        try {
            Timestamp deadline = rs.getTimestamp("deadline");
            return new Row(rs.getObject("order_id", UUID.class), rs.getObject("id", UUID.class),
                Status.valueOf(rs.getString("state")), rs.getInt("attempt"),
                Order.parseFrom(rs.getBytes("snapshot")), rs.getString("traceparent"),
                rs.getString("tracestate"), deadline == null ? null : deadline.toInstant());
        } catch (InvalidProtocolBufferException e) { throw new SQLException(e); }
    }

    static void requireTransition(Status from, Status to) {
        boolean valid = switch (from) {
            case PENDING -> to == INVENTORY_RESERVED || to == CANCELLED_OUT_OF_STOCK || to == COMPENSATING;
            case INVENTORY_RESERVED -> to == PAYMENT_PENDING || to == COMPENSATING;
            case PAYMENT_PENDING -> to == PAYMENT_COMPLETED || to == COMPENSATING;
            case PAYMENT_COMPLETED -> to == CONFIRMED;
            case COMPENSATING -> to == COMPENSATING || to == CANCELLED_PAYMENT_FAILED || to == COMPENSATION_FAILED;
            default -> false;
        };
        if (!valid) throw new IllegalStateException(from + " -> " + to);
    }

    @Transactional
    public OrdersApi.Receipt create(String customer, String key, OrdersApi.Request request) {
        var lines = request.items().stream().map(i -> Line.newBuilder()
            .setSku(i.sku()).setQuantity(i.quantity()).build()).toList();
        var items = Order.newBuilder().addAllItems(lines);
        byte[] hash;
        try { hash = MessageDigest.getInstance("SHA-256").digest(items.build().toByteArray()); }
        catch (java.security.NoSuchAlgorithmException ex) { throw new IllegalStateException(ex); }

        UUID id = UUID.randomUUID();
        int inserted = db.update("""
            insert into orders(id,customer_id,request_key,request_hash,version,status,snapshot)
            values(?,?,?,?,1,'PENDING',?) on conflict(customer_id,request_key) do nothing
            """, id, customer, key, hash, new byte[0]);
        if (inserted == 0) {
            return db.queryForObject("select id, request_hash from orders where customer_id=? and request_key=?",
                (r,i) -> {
                    if (!MessageDigest.isEqual(hash, r.getBytes(2)))
                        throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY, "Key reused with different body");
                    return new OrdersApi.Receipt(r.getObject(1, UUID.class), 1);
                }, customer, key);
        }

        var catalog = settings.catalog();
        var seen = new HashSet<String>();
        long total = 0;
        for (Line line : lines) {
            Long price = catalog.pricesMinor().get(line.getSku());
            if (price == null || !seen.add(line.getSku()))
                throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown or duplicate SKU");
            total += price * line.getQuantity();
        }
        var order = items.setCustomerId(customer).setAmountMinor(total).setCurrency(catalog.currency())
            .addTimeline(transition(PENDING, "")).build();
        var headers = Tracing.headers();
        var row = new Row(id, UUID.randomUUID(), PENDING, 0, order, headers.get("traceparent"),
            headers.getOrDefault("tracestate",""), Instant.now().plusMillis(settings.current().deadlines().pendingMs()));
        db.update("update orders set snapshot=? where id=?", order.toByteArray(), id);
        db.update("""
            insert into saga_instance(id,order_id,state,deadline,traceparent,tracestate) values(?,?,'PENDING',?,?,?)
            """, row.sagaId, id, Timestamp.from(row.deadline), row.parent, row.traceState);
        enqueue(row, "order.events", Envelope.newBuilder().setOrderCreated(OrderCreated.newBuilder().setOrder(order)), 0);
        enqueue(row, "inventory.commands", Envelope.newBuilder().setReserveInventory(
            ReserveInventory.newBuilder().addAllItems(lines)), 0);
        return new OrdersApi.Receipt(id, 1);
    }

    @Transactional
    public void receive(Envelope e) {
        UUID order = UUID.fromString(e.getAggregateId());
        UUID saga = UUID.fromString(e.getSagaId());
        if (db.update("insert into inbox(event_id) values(?) on conflict do nothing",
                UUID.fromString(e.getEventId())) == 0) return;
        var rows = db.query(SELECT + "where s.id=? and s.order_id=? for update of s", Saga::load, saga, order);
        if (rows.isEmpty()) throw new IllegalArgumentException("Unknown saga");
        var row = rows.getFirst();
        if (e.getVersion() < row.version()) return;
        if (e.getVersion() != row.version()) throw new IllegalArgumentException("Future reply");
        switch (e.getPayloadCase()) {
            case INVENTORY_RESERVED -> move(move(row, INVENTORY_RESERVED, ""), PAYMENT_PENDING, "");
            case INVENTORY_REJECTED -> move(row, CANCELLED_OUT_OF_STOCK, e.getInventoryRejected().getSku());
            case PAYMENT_COMPLETED -> move(move(row, PAYMENT_COMPLETED, ""), CONFIRMED, "");
            case PAYMENT_FAILED -> {
                if (row.state != PAYMENT_PENDING) throw new IllegalStateException("Unexpected payment failure");
                compensate(row, e.getPaymentFailed().getReason());
            }
            case INVENTORY_RELEASED -> {
                int attempt = e.getInventoryReleased().getAttempt();
                if (attempt <= 0 || attempt > row.attempt) throw new IllegalArgumentException("Unexpected release");
                move(row, CANCELLED_PAYMENT_FAILED, "");
            }
            case INVENTORY_RELEASE_FAILED -> {
                int attempt = e.getInventoryReleaseFailed().getAttempt();
                if (attempt <= 0 || attempt > row.attempt) throw new IllegalArgumentException("Unexpected release");
                if (attempt == row.attempt) compensate(row, "release failed");
            }
            default -> throw new IllegalArgumentException("Unsupported reply");
        }
    }

    @Transactional
    public Optional<Row> claimPayment() {
        var rows = db.query(SELECT + """
            where s.payment_due and s.deadline>now() order by s.deadline limit 1 for update of s skip locked
            """, Saga::load);
        rows.forEach(row -> db.update("update saga_instance set payment_due=false where id=?", row.sagaId));
        return rows.stream().findFirst();
    }

    @Transactional
    public void paymentUnavailable(UUID id, String reason) {
        db.query(SELECT + "where s.id=? and s.state='PAYMENT_PENDING' for update of s", Saga::load, id)
            .forEach(row -> compensate(row, reason));
    }

    @Transactional
    public void recover() {
        var expired = db.query(SELECT + """
            where s.deadline<=now() order by s.deadline limit 200 for update of s skip locked
            """, Saga::load);
        for (Row row : expired) {
            try (var ignored = tracing.start("saga.recover", SpanKind.INTERNAL, row.parent, row.traceState)) {
                if (row.state == PAYMENT_COMPLETED) move(row, CONFIRMED, "");
                else compensate(row, row.state + " deadline");
            }
        }
    }

    private void compensate(Row row, String reason) {
        var d = settings.current().deadlines();
        if (row.state != COMPENSATING) row = move(row, COMPENSATING, reason);
        else if (row.attempt >= d.maxAttempts()) {
            move(row, COMPENSATION_FAILED, reason);
            return;
        } else requireTransition(row.state, COMPENSATING);
        long delay = row.attempt == 0 ? 0 : Math.min(60000L, (long)d.backoffMs() << (row.attempt - 1));
        db.update("update saga_instance set attempt=?, deadline=? where id=?", row.attempt + 1,
            Timestamp.from(Instant.now().plusMillis(delay + d.compensatingMs())), row.sagaId);
        enqueue(row, "inventory.commands", Envelope.newBuilder().setReleaseInventory(
            ReleaseInventory.newBuilder().setAttempt(row.attempt + 1)), delay);
    }

    private Row move(Row row, Status target, String reason) {
        requireTransition(row.state, target);
        Order snapshot = row.order.toBuilder().addTimeline(transition(target, reason)).build();
        var d = settings.current().deadlines();
        int duration = switch (target) {
            case INVENTORY_RESERVED -> d.inventoryReservedMs();
            case PAYMENT_PENDING -> d.paymentPendingMs();
            case PAYMENT_COMPLETED -> d.paymentCompletedMs();
            case COMPENSATING -> d.compensatingMs();
            default -> 0;
        };
        var h = Tracing.headers();
        Row next = new Row(row.orderId, row.sagaId, target, row.attempt, snapshot,
            h.get("traceparent"), h.getOrDefault("tracestate",""),
            duration == 0 ? null : Instant.now().plusMillis(duration));
        db.update("update orders set version=?,status=?,snapshot=? where id=?",
            next.version(), target.name(), snapshot.toByteArray(), row.orderId);
        db.update("""
            update saga_instance set state=?, deadline=?, payment_due=?, traceparent=?, tracestate=? where id=?
            """, target.name(), next.deadline == null ? null : Timestamp.from(next.deadline),
            target == PAYMENT_PENDING, next.parent, next.traceState, row.sagaId);
        var event = Envelope.newBuilder();
        switch (target) {
            case CONFIRMED -> event.setOrderConfirmed(OrderConfirmed.newBuilder().setOrder(snapshot));
            case CANCELLED_OUT_OF_STOCK, CANCELLED_PAYMENT_FAILED ->
                event.setOrderCancelled(OrderCancelled.newBuilder().setOrder(snapshot));
            case COMPENSATION_FAILED -> event.setSagaStuck(SagaStuck.newBuilder().setOrder(snapshot).setAttempts(row.attempt));
            default -> event.setOrderProgressed(OrderProgressed.newBuilder().setOrder(snapshot));
        }
        enqueue(next, "order.events", event, 0);
        return next;
    }

    private static com.google.protobuf.Timestamp now() {
        var t = Instant.now();
        return com.google.protobuf.Timestamp.newBuilder().setSeconds(t.getEpochSecond()).setNanos(t.getNano()).build();
    }

    private static Transition transition(Status status, String reason) {
        var t = Transition.newBuilder().setStatus(status).setAt(now());
        if (!reason.isBlank()) t.setReason(reason);
        return t.build();
    }

    private void enqueue(Row row, String topic, Envelope.Builder event, long delay) {
        UUID id = UUID.randomUUID();
        var payload = event.setEventId(id.toString()).setAggregateId(row.orderId.toString())
            .setSagaId(row.sagaId.toString()).setVersion(row.version()).setOccurredAt(now())
            .setTraceparent(row.parent).build();
        db.update("""
            insert into outbox(event_id,aggregate_id,topic,payload,tracestate,available_at) values(?,?,?,?,?,?)
            """, id, row.orderId, topic, payload.toByteArray(), row.traceState,
            Timestamp.from(Instant.now().plusMillis(delay)));
    }
}
