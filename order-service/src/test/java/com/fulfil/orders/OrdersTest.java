package com.fulfil.orders;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fulfil.contracts.v1.*;
import io.opentelemetry.api.trace.SpanKind;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.junit.jupiter.*;
import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static org.springframework.security.core.authority.AuthorityUtils.createAuthorityList;

@Testcontainers
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment=SpringBootTest.WebEnvironment.RANDOM_PORT, properties={
    "fulfil.workers=false","fulfil.collector=","fulfil.client-secret=test","logging.level.root=WARN",
    "spring.kafka.consumer.properties.allow.auto.create.topics=true"})
@AutoConfigureMockMvc
class OrdersTest {
    @Container static PostgreSQLContainer<?> pg = new PostgreSQLContainer<>("postgres:16.11-alpine");
    @Container static KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.0");

    @BeforeAll static void provisionTopics() throws Exception {
        try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
            var names = new ArrayList<>(List.of("order.events", "inventory.commands"));
            for (String source : List.of("inventory.events","payment.events")) {
                names.add(source);
                for (var suffix : List.of("retry.1","retry.2","retry.3","dlq"))
                    names.add(source + ".order." + suffix);
            }
            admin.createTopics(names.stream().map(t -> new NewTopic(t, 3, (short)1)).toList())
                .all().get(30,TimeUnit.SECONDS);
        }
    }

    @DynamicPropertySource
    static void configure(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", pg::getJdbcUrl);
        r.add("spring.datasource.username", pg::getUsername);
        r.add("spring.datasource.password", pg::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        r.add("fulfil.consul", () -> Peers.base);
        r.add("fulfil.jwks", () -> Peers.base + "/keys");
        r.add("fulfil.issuer", () -> Peers.base);
    }

    @Autowired MockMvc mvc;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper mapper;
    @Autowired Saga saga;
    @Autowired Outbox outbox;
    @Autowired Payments payments;
    @Autowired Settings settings;
    @Autowired Tracing tracing;
    @Autowired KafkaTemplate<String,byte[]> bus;
    @Autowired ConsumerFactory<String,byte[]> consumers;
    @Autowired Wire wire;
    @Autowired TransactionTemplate tx;

    @BeforeEach
    void reset() {
        db.execute("truncate orders, saga_instance, inbox, outbox");
        Peers.status=200;
        Peers.delay=0;
        Peers.calls.set(0);
        Peers.threshold=50;
        settings.reload();
        settings.current().limits().circuit().reset();
    }

    String postOrder(String key, int quantity, int status) throws Exception {
        var req = post("/orders").with(jwt().authorities(createAuthorityList("ROLE_CUSTOMER")))
            .contentType("application/json").content("""
                {"items":[{"sku":"SKU-1","quantity":%d}]}
                """.formatted(quantity));
        if (key != null) req.header("Idempotency-Key", key);
        return mvc.perform(req).andExpect(status().is(status)).andReturn().getResponse().getContentAsString();
    }

    Saga.Row create() throws Exception {
        var json = mapper.readTree(postOrder(UUID.randomUUID().toString(), 1, 202));
        return row(UUID.fromString(json.get("orderId").asText()));
    }

    Saga.Row row(UUID orderId) {
        return db.queryForObject(Saga.SELECT + "where order_id=?", Saga::load, orderId);
    }

    Envelope reply(Saga.Row row, Envelope.Builder b) {
        return b.setEventId(UUID.randomUUID().toString()).setAggregateId(row.orderId().toString())
            .setSagaId(row.sagaId().toString()).setVersion(row.version()).setTraceparent(row.parent())
            .setOccurredAt(com.google.protobuf.Timestamp.newBuilder().setSeconds(Instant.now().getEpochSecond())).build();
    }

    void receive(Envelope e) {
        try (var scope = tracing.start("test", SpanKind.CONSUMER, e.getTraceparent(), "")) { saga.receive(e); }
    }

    Saga.Row pendingPayment() throws Exception {
        var order = create();
        receive(reply(order, Envelope.newBuilder().setInventoryReserved(InventoryReserved.getDefaultInstance())));
        return saga.claimPayment().orElseThrow();
    }

    @Test void idempotentApi() throws Exception {
        postOrder(null,1,400);
        postOrder(" ",1,400);
        var result = postOrder("abc",1,202);
        assertThat(postOrder("abc",1,202)).isEqualTo(result);
        postOrder("abc",2,422);
        assertThat(db.queryForObject("select count(*) from outbox",Integer.class)).isEqualTo(2);
        mvc.perform(post("/orders")).andExpect(status().isUnauthorized());
        mvc.perform(get("/admin/dlq").with(jwt().authorities(createAuthorityList("ROLE_CUSTOMER"))))
            .andExpect(status().isForbidden());
    }

    @Test void atomicRollback() {
        assertThatThrownBy(() -> tx.executeWithoutResult(t -> {
            try (var scope = tracing.start("test", SpanKind.SERVER, "", "")) {
                saga.create("u","a",new OrdersApi.Request(List.of(new OrdersApi.Item("SKU-1",1))));
                throw new IllegalStateException("rollback");
            }
        })).isInstanceOf(IllegalStateException.class);
        for (var name : List.of("orders","saga_instance","outbox"))
            assertThat(db.queryForObject("select count(*) from "+name,Integer.class)).isZero();
    }

    @Test void happyPathAndDuplicateDelivery() throws Exception {
        var order = create();
        var reserved = reply(order, Envelope.newBuilder().setInventoryReserved(InventoryReserved.getDefaultInstance()));
        var bytes = wire.encode("inventory.events", reserved);
        for (int i=0;i<2;i++) bus.send("inventory.events",order.orderId().toString(),bytes).get(10,TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(30)).until(() -> row(order.orderId()).version()==3);
        var work = saga.claimPayment().orElseThrow();
        payments.dispatch(work).toCompletableFuture().get(4,TimeUnit.SECONDS);
        assertThat(Peers.paymentKey).isEqualTo(work.sagaId().toString());
        assertThat(Peers.trace).contains(Peers.correlation);
        assertThat(order.parent()).contains(Peers.correlation);
        var paid = reply(work, Envelope.newBuilder().setPaymentCompleted(PaymentCompleted.getDefaultInstance()));
        receive(paid);
        receive(paid);
        assertThat(row(order.orderId()).state()).isEqualTo(Status.CONFIRMED);
        assertThat(row(order.orderId()).version()).isEqualTo(5);
        assertThat(db.queryForObject("select count(*) from inbox",Integer.class)).isEqualTo(2);
    }

    @Test void compensateAndIgnoreLatePayment() throws Exception {
        var work = pendingPayment();
        receive(reply(work, Envelope.newBuilder().setPaymentFailed(PaymentFailed.newBuilder().setReason("declined"))));
        var current = row(work.orderId());
        assertThat(current.state()).isEqualTo(Status.COMPENSATING);
        receive(reply(work, Envelope.newBuilder().setPaymentCompleted(PaymentCompleted.getDefaultInstance())));
        receive(reply(current, Envelope.newBuilder().setInventoryReleased(InventoryReleased.newBuilder().setAttempt(1))));
        assertThat(row(work.orderId()).state()).isEqualTo(Status.CANCELLED_PAYMENT_FAILED);
    }

    @Test void lostPaymentWorkerAndReleaseBackoff() throws Exception {
        var row = pendingPayment();
        assertThat(saga.claimPayment()).isEmpty();
        db.update("update saga_instance set deadline=now()-interval '1 second'");
        saga.recover();
        var releasing = row(row.orderId());
        assertThat(releasing.state()).isEqualTo(Status.COMPENSATING);
        var failed = reply(releasing,Envelope.newBuilder().setInventoryReleaseFailed(
            InventoryReleaseFailed.newBuilder().setAttempt(1).setReason("temporary")));
        receive(failed);
        receive(failed);
        assertThat(row(row.orderId()).attempt()).isEqualTo(2);
        assertThat(db.queryForObject("""
            select extract(epoch from (s.deadline-o.available_at))*1000
            from outbox o join saga_instance s on s.order_id=o.aggregate_id
            order by o.seq desc limit 1
            """,Long.class)).isBetween(2500L,3000L);
        receive(reply(releasing,Envelope.newBuilder().setInventoryReleased(
            InventoryReleased.newBuilder().setAttempt(1))));
        assertThat(row(row.orderId()).state()).isEqualTo(Status.CANCELLED_PAYMENT_FAILED);
    }

    @Test void recoverDeadlinesAndStopRetrying() throws Exception {
        var order = create();
        for (int i=1;i<=4;i++) {
            db.update("update saga_instance set deadline=now()-interval '1 second'");
            saga.recover();
            assertThat(row(order.orderId()).attempt()).isEqualTo(Math.min(i,3));
        }
        assertThat(row(order.orderId()).state()).isEqualTo(Status.COMPENSATION_FAILED);
        assertThat(row(order.orderId()).deadline()).isNull();
        var last = db.queryForObject("select payload from outbox order by seq desc limit 1",byte[].class);
        assertThat(Envelope.parseFrom(last).getSagaStuck().getAttempts()).isEqualTo(3);
    }

    @Test void illegalTransitionsRollbackInbox() throws Exception {
        var order = create();
        var invalid = reply(order,Envelope.newBuilder().setPaymentCompleted(PaymentCompleted.getDefaultInstance()));
        assertThatThrownBy(() -> receive(invalid)).isInstanceOf(IllegalStateException.class);
        assertThat(db.queryForObject("select count(*) from inbox",Integer.class)).isZero();
        receive(reply(order,Envelope.newBuilder().setInventoryRejected(InventoryRejected.newBuilder().setSku("SKU-1"))));
        assertThat(row(order.orderId()).state()).isEqualTo(Status.CANCELLED_OUT_OF_STOCK);
    }

    @Test void publisherKilledAfterKafkaAckReplaysStableIds() throws Exception {
        var one = create();
        create();
        db.execute("""
            create function pause_publish() returns trigger language plpgsql as $$
            begin perform pg_sleep(30); return new; end $$;
            create trigger pause_publish before update of published_at on outbox
            for each row execute function pause_publish()
            """);
        try (var reader = consumers.createConsumer("outbox-test", null)) {
            var partitions = reader.partitionsFor("order.events").stream()
                .map(p -> new TopicPartition(p.topic(),p.partition())).toList();
            reader.assign(partitions);
            reader.seekToEnd(partitions);
            partitions.forEach(reader::position);
            var batch = CompletableFuture.supplyAsync(outbox::publish);
            try {
                await().atMost(Duration.ofSeconds(20)).until(() -> db.queryForObject("""
                    select count(*) from pg_stat_activity where query like 'update outbox set published_at%'
                    and wait_event='PgSleep'
                    """,Integer.class) == 1);
                assertThat(outbox.publish()).isZero();
                assertThat(db.queryForObject("""
                    select pg_terminate_backend(pid) from pg_stat_activity
                    where query like 'update outbox set published_at%' and wait_event='PgSleep'
                    """,Boolean.class)).isTrue();
                assertThatThrownBy(batch::join).isInstanceOf(CompletionException.class);
            } finally {
                db.execute("drop trigger pause_publish on outbox; drop function pause_publish()");
            }
            assertThat(db.queryForObject("select count(*) from outbox where published_at is null",Integer.class))
                .isEqualTo(4);
            assertThat(outbox.publish()).isEqualTo(2);
            assertThat(outbox.publish()).isEqualTo(2);
            var ids = new ArrayList<String>();
            await().atMost(Duration.ofSeconds(10)).until(() -> {
                reader.poll(Duration.ofMillis(200)).forEach(r -> {
                    if (r.key().equals(one.orderId().toString())) {
                        assertThat(Replies.header(r.headers(),"traceparent")).contains(one.parent().split("-")[1]);
                        ids.add(wire.decode(r.topic(),r.value()).getEventId());
                    }
                });
                return ids.size() >= 2;
            });
            assertThat(ids).hasSize(2).containsOnly(ids.getFirst());
        }
    }

    @Test void hotReloadAndTimeLimit() throws Exception {
        var before = settings.current().limits();
        Peers.threshold=60;
        settings.reload();
        var current = settings.current().limits();
        assertThat(current.circuit()).isNotSameAs(before.circuit());
        assertThat(current.circuit().getCircuitBreakerConfig().getFailureRateThreshold()).isEqualTo(60);
        Peers.threshold=0;
        assertThatThrownBy(settings::reload).isInstanceOf(jakarta.validation.ConstraintViolationException.class);
        assertThat(settings.current().limits()).isSameAs(current);
        Peers.threshold=60;
        Peers.delay=2000;
        var row = pendingPayment();
        payments.dispatch(row).toCompletableFuture().get(4,TimeUnit.SECONDS);
        assertThat(row(row.orderId()).state()).isEqualTo(Status.COMPENSATING);
        assertThat(Peers.calls.get()).isOne();
    }

    @Test void transientRetryAndOpenCircuit() throws Exception {
        Peers.status=503;
        for (int i=0;i<3;i++) {
            var row = pendingPayment();
            payments.dispatch(row).toCompletableFuture().get(4,TimeUnit.SECONDS);
            assertThat(row(row.orderId()).state()).isEqualTo(Status.COMPENSATING);
        }
        assertThat(Peers.calls.get()).isEqualTo(4);
        assertThat(settings.current().limits().circuit().getState().name()).isEqualTo("OPEN");
    }

    @Test void nonTransientPaymentErrorsAreNotRetried() throws Exception {
        Peers.status=422;
        var work = pendingPayment();
        payments.dispatch(work).toCompletableFuture().get(4,TimeUnit.SECONDS);
        assertThat(Peers.calls.get()).isOne();
        assertThat(row(work.orderId()).state()).isEqualTo(Status.COMPENSATING);
    }

    @Test void previousRegisteredSchemaIdCanBeReplayed() throws Exception {
        var order = create();
        var event = reply(order, Envelope.newBuilder().setInventoryReserved(InventoryReserved.getDefaultInstance()));
        var data = wire.encode("inventory.events", event);
        java.nio.ByteBuffer.wrap(data).putInt(1, 2);
        assertThat(wire.decode("inventory.events",data)).isEqualTo(event);
        assertThatThrownBy(() -> wire.decode("payment.events",data)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test void poisonDoesNotBlockPartition() throws Exception {
        var order = create();
        var key = order.orderId().toString();
        bus.send("inventory.events", key, new byte[]{7}).get(10,TimeUnit.SECONDS);
        var valid = reply(order, Envelope.newBuilder().setInventoryRejected(
            InventoryRejected.newBuilder().setSku("SKU-1")));
        bus.send("inventory.events", key, wire.encode("inventory.events",valid)).get(10,TimeUnit.SECONDS);
        await().atMost(Duration.ofSeconds(25)).until(() -> row(order.orderId()).state()==Status.CANCELLED_OUT_OF_STOCK);
        mvc.perform(get("/admin/dlq").param("topic","inventory.events.order.dlq")
            .with(jwt().authorities(createAuthorityList("ROLE_ADMIN"))))
            .andExpect(status().isOk()).andExpect(jsonPath("$[0].error").value("IllegalArgumentException"));
    }
}
