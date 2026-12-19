package com.squarebeam.payments.delivery;

import com.squarebeam.payments.PaymentsApplication;
import com.squarebeam.payments.provider.PaymentProvider;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.*;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

class DeliveryTest {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    static final KafkaContainer broker = new KafkaContainer("apache/kafka:4.4.0");
    static final Map<UUID, PaymentProvider.Status> outcomes = new ConcurrentHashMap<>();
    static final PaymentProvider provider = new PaymentProvider() {
        public Intent create(Purchase purchase, String key) { throw new AssertionError(); }
        public Intent cancel(Purchase purchase, String key) { throw new AssertionError(); }
        public Intent retrieve(Purchase purchase) {
            var status = outcomes.get(purchase.paymentId());
            if (status == null) throw new Retry();
            return new Intent(purchase.externalId(), status, null);
        }
    };
    static ConfigurableApplicationContext first, second;
    static JdbcClient jdbc;
    static KafkaTemplate<String, String> kafka;

    static ConfigurableApplicationContext app() {
        return new SpringApplicationBuilder(PaymentsApplication.class)
                .initializers(ctx -> ctx.getBeanFactory().registerSingleton("stubProvider", provider))
                .run("--server.port=0", "--server.address=127.0.0.1", "--logging.level.root=WARN",
                        "--payments.stripe.enabled=false", "--payments.sandbox.account=acct_test",
                        "--payments.delivery.enabled=true", "--payments.delivery.local=true",
                        "--spring.kafka.bootstrap-servers=" + broker.getBootstrapServers(),
                        "--PAYMENTS_JWT_ISSUER_URI=http://127.0.0.1", "--PAYMENTS_JWT_AUDIENCE=payments",
                        "--PAYMENTS_DB_URL=" + postgres.getJdbcUrl(), "--PAYMENTS_DB_USER=" + postgres.getUsername(),
                        "--PAYMENTS_DB_PASSWORD=" + postgres.getPassword());
    }

    @BeforeAll static void start() throws Exception {
        postgres.start();
        broker.start();
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", broker.getBootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(Capture.TOPIC, 2, (short) 1))).all().get(30, TimeUnit.SECONDS);
        }
        first = app();
        second = app();
        jdbc = first.getBean(JdbcClient.class);
        kafka = first.getBean(KafkaTemplate.class);
    }

    @AfterAll static void stop() {
        if (second != null) second.close();
        if (first != null) first.close();
        broker.stop();
        postgres.stop();
    }

    final UUID order = UUID.randomUUID(), payment = UUID.randomUUID(), event = UUID.randomUUID();
    final Capture capture = new Capture(event, order, payment, 4900, "USD", 1, 1, Capture.TYPE);

    void seed(PaymentProvider.Status status, boolean due) {
        outcomes.put(payment, status);
        jdbc.sql("""
                INSERT INTO orders(id,user_id,checkout_id,line_items,total_minor,currency,expires_at,status)
                VALUES (?,gen_random_uuid(),gen_random_uuid(),'[{},{}]',4900,'USD',now()+interval '1 hour','PAID')
                """).param(order).update();
        jdbc.sql("""
                INSERT INTO payments(id,order_id,amount_minor,currency,provider,account,environment,provider_payment_id,state)
                VALUES (?,?,4900,'USD','stripe','acct_test','SANDBOX',?,'PAID')
                """).params(payment, order, "pi_" + payment).update();
        jdbc.sql("""
                INSERT INTO outbox(event_id,aggregate_id,version,type,schema_version,payload,next_attempt_at)
                VALUES (?,?,1,'PaymentCaptured',1,jsonb_build_object('orderId',?,'paymentId',?,'amountMinor',4900,'currency','USD'),
                    CASE WHEN ? THEN now() ELSE now()+interval '1 hour' END)
                """).params(event, order, order, payment, due).update();
    }

    static void await(BooleanSupplier done) throws InterruptedException {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!done.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Timed out waiting for delivery");
            Thread.sleep(100);
        }
    }

    int count(String sql, UUID id) {
        return jdbc.sql("SELECT count(*) FROM " + sql).param(id).query(Integer.class).single();
    }

    void send(String value) throws Exception {
        kafka.send(Capture.TOPIC, order.toString(), value).get(15, TimeUnit.SECONDS);
    }

    @Test void crashBeforePublicationMarkerAndRedeliveryAfterCommit() throws Exception {
        seed(PaymentProvider.Status.CAPTURED, false);
        send(capture.encode());
        await(() -> count("entitlements WHERE order_id = ?", order) == 2);
        jdbc.sql("UPDATE outbox SET next_attempt_at = now() WHERE event_id = ?").param(event).update();
        await(() -> count("outbox WHERE published_at IS NOT NULL AND event_id = ?", event) == 1);
        second.getBean(FulfillmentConsumer.class).receive(new ConsumerRecord<>(Capture.TOPIC, 0, 0, order.toString(), capture.encode()));
        assertEquals(1, count("consumer_inbox WHERE event_id = ?", event));
        assertEquals(1, count("fulfillments WHERE status = 'FULFILLED' AND order_id = ?", order));
        assertEquals(2, count("entitlements WHERE order_id = ?", order));
    }

    @Test void forgedAmountIsRejectedThenValidPublicationSucceeds() throws Exception {
        seed(PaymentProvider.Status.CAPTURED, false);
        send(capture.encode().replace("4900", "4901"));
        await(() -> count("delivery_failures WHERE event_id = ?", event) == 1);
        assertEquals(0, count("consumer_inbox WHERE event_id = ?", event));
        assertEquals(0, count("entitlements WHERE order_id = ?", order));
        jdbc.sql("UPDATE outbox SET next_attempt_at = now() WHERE event_id = ?").param(event).update();
        await(() -> count("entitlements WHERE order_id = ?", order) == 2);
    }

    @Test void refundedBeforeDeliveryBlocksGrant() throws Exception {
        seed(PaymentProvider.Status.REVIEW, true);
        await(() -> count("fulfillments WHERE status = 'BLOCKED' AND order_id = ?", order) == 1);
        assertEquals(0, count("entitlements WHERE order_id = ?", order));
    }

    @Test void refundAfterGrantSuspendsEntitlementsAndReplayCannotRestoreThem() throws Exception {
        seed(PaymentProvider.Status.CAPTURED, true);
        await(() -> count("entitlements WHERE order_id = ?", order) == 2);
        outcomes.put(payment, PaymentProvider.Status.REVIEW);
        jdbc.sql("UPDATE fulfillments SET check_after = now() WHERE order_id = ?").param(order).update();
        await(() -> count("fulfillments WHERE status = 'REVIEW' AND order_id = ?", order) == 1);
        second.getBean(FulfillmentConsumer.class).receive(new ConsumerRecord<>(Capture.TOPIC, 0, 0, order.toString(), capture.encode()));
        assertEquals(2, count("entitlements WHERE revoked_at IS NOT NULL AND order_id = ?", order));
    }

    @Test void providerOutageDeadLettersThenReplaysOriginalEvent() throws Exception {
        seed(PaymentProvider.Status.CAPTURED, false);
        outcomes.remove(payment);
        send(capture.encode());
        await(() -> count("delivery_failures WHERE event_id = ?", event) == 1);
        assertEquals(0, count("consumer_inbox WHERE event_id = ?", event));
        assertEquals(0, count("entitlements WHERE order_id = ?", order));
        outcomes.put(payment, PaymentProvider.Status.CAPTURED);
        jdbc.sql("UPDATE outbox SET next_attempt_at = now() WHERE event_id = ?").param(event).update();
        await(() -> count("entitlements WHERE order_id = ?", order) == 2);
    }

    @Test void localTransportRejectsRemoteBrokers() {
        assertThrows(IllegalArgumentException.class, () -> new DeliveryConfiguration("remote.example:9092", true, null));
    }

    @Test void stalePublisherCannotAcknowledgeAReplacementLease() {
        seed(PaymentProvider.Status.CAPTURED, false);
        var publisher = first.getBean(OutboxPublisher.class);
        first.getBean(org.springframework.transaction.support.TransactionTemplate.class).executeWithoutResult(tx -> {
            jdbc.sql("UPDATE outbox SET next_attempt_at = now()-interval '1 day' WHERE event_id = ?").param(event).update();
            var old = publisher.claim();
            assertEquals(event, old.eventId());
            jdbc.sql("UPDATE outbox SET lease_until = now(), attempts = 9 WHERE event_id = ?").param(event).update();
            var current = publisher.claim();
            publisher.acknowledge(old);
            publisher.retry(current);
            assertEquals(1, count("outbox WHERE published_at IS NULL AND failed_at IS NOT NULL AND event_id = ?", event));
        });
    }
}
