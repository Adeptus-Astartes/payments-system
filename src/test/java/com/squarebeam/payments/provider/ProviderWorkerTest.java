package com.squarebeam.payments.provider;

import com.sun.net.httpserver.HttpServer;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.InetSocketAddress;
import java.net.URI;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class ProviderWorkerTest {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    static JdbcClient jdbc;
    static TransactionTemplate tx;
    final UUID owner = UUID.randomUUID(), payment = UUID.randomUUID(), order = UUID.randomUUID();
    final CopyOnWriteArrayList<String> creates = new CopyOnWriteArrayList<>();
    volatile String status = "requires_payment_method";
    volatile int captured = 4900;
    volatile boolean fail;
    volatile String chargeOverride;
    HttpServer server;
    StripeSandbox stripe;
    ProviderWorker worker;

    @BeforeAll static void start() {
        postgres.start();
        var ds = new DriverManagerDataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
        Flyway.configure().dataSource(ds).load().migrate();
        jdbc = JdbcClient.create(ds);
        tx = new TransactionTemplate(new DataSourceTransactionManager(ds));
    }

    @AfterAll static void stop() { postgres.stop(); }

    @BeforeEach void setup() throws Exception {
        jdbc.sql("UPDATE provider_operations SET state = 'REVIEW', lease_token = NULL, lease_until = NULL WHERE state IN ('READY','RETRY','IN_PROGRESS')").update();
        jdbc.sql("""
                INSERT INTO orders(id,user_id,checkout_id,line_items,total_minor,currency,expires_at,status)
                VALUES (?,?,gen_random_uuid(),'[{}]',4900,'USD',now()+interval '1 hour','PENDING')
                """).params(order, owner).update();
        jdbc.sql("""
                INSERT INTO payments(id,order_id,amount_minor,currency,provider,account,environment)
                VALUES (?,?,4900,'USD','stripe','acct_test','SANDBOX')
                """).params(payment, order).update();
        tx.executeWithoutResult(t -> new ProviderOperationRepository(jdbc).enqueueCreate(payment));
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                if (path.equals("/v1/payment_intents")) {
                    creates.add(exchange.getRequestHeaders().getFirst("Idempotency-Key") + ":" +
                            new String(exchange.getRequestBody().readAllBytes(), UTF_8));
                }
                String body = path.equals("/v1/account") ? "{\"id\":\"acct_test\"}" : """
                        {"id":"pi_test","livemode":false,"amount":4900,"currency":"usd","status":"%s",
                         "metadata":{"paymentId":"%s","orderId":"%s"},"client_secret":"pi_test_secret_example",
                         "amount_received":4900,"latest_charge":{"amount":4900,"currency":"usd","livemode":false,
                         "payment_intent":"pi_test","amount_captured":%d,"amount_refunded":0,
                         "status":"succeeded","refunded":false,"paid":true,"captured":true,"disputed":false}}
                        """.formatted(status, payment, order, captured).replace("pi_test", "pi_" + payment.toString().replace("-", ""));
                if (chargeOverride != null) body = body.replace(chargeOverride + "false", chargeOverride + "true");
                if (path.equals("/v1/charges")) {
                    boolean more = !exchange.getRequestURI().getQuery().contains("starting_after=ch_first");
                    body = """
                            {"has_more":%s,"data":[{"id":"%s","livemode":false,"captured":true,
                             "payment_intent":"%s","amount_captured":4900,"currency":"usd"}]}
                            """.formatted(more, more ? "ch_first" : "ch_last", intentId());
                }
                byte[] bytes = body.getBytes(UTF_8);
                exchange.sendResponseHeaders(fail && path.equals("/v1/payment_intents") ? 500 : 200, bytes.length);
                exchange.getResponseBody().write(bytes);
            }
        });
        server.start();
        stripe = new StripeSandbox("sk_test_mock", "acct_test", URI.create("http://127.0.0.1:" + server.getAddress().getPort()));
        worker = new ProviderWorker(jdbc, tx, stripe, "acct_test");
    }

    @AfterEach void close() {
        if (stripe != null) stripe.close();
        if (server != null) server.stop(0);
    }

    String state() {
        return jdbc.sql("SELECT state FROM payments WHERE id = ?").param(payment).query(String.class).single();
    }

    String intentId() {
        return "pi_" + payment.toString().replace("-", "");
    }

    void deliver(String suffix, String type) {
        jdbc.sql("""
                INSERT INTO webhook_inbox(provider, account, environment, event_id, object_id, event_type)
                VALUES ('stripe','acct_test','SANDBOX',?,?,?)
                """).params("evt_" + suffix + payment, intentId(), "payment_intent." + type).update();
    }

    String inboxState(String suffix) {
        return jdbc.sql("SELECT state FROM webhook_inbox WHERE event_id = ?")
                .param("evt_" + suffix + payment).query(String.class).single();
    }

    int captures() {
        return jdbc.sql("""
                SELECT count(*) FROM outbox WHERE aggregate_id = ? AND type = 'PaymentCaptured'
                  AND payload->>'paymentId' = ?
                """).params(order, payment.toString()).query(Integer.class).single();
    }

    @Test void webhookWakesVerifierWithoutTrustingReportedStatus() {
        deliver("early", "succeeded");
        worker.reconcileInbox();
        assertEquals("RETRY", inboxState("early"));
        worker.run();
        worker.run();
        assertEquals("PENDING", state());
        assertEquals(0, captures());
        assertEquals("PROCESSED", inboxState("early"));
        jdbc.sql("UPDATE provider_operations SET next_retry_at = now() + interval '1 hour' WHERE payment_id = ?")
                .param(payment).update();
        status = "succeeded";
        deliver("one", "succeeded");
        deliver("two", "succeeded");
        worker.run();
        assertEquals("PAID", state());
        assertEquals("PROCESSED", inboxState("one"));
        assertEquals("PROCESSED", inboxState("two"));
        deliver("late", "payment_failed");
        worker.reconcileInbox();
        assertEquals("PROCESSED", inboxState("late"));
        assertEquals("PAID", state());
        assertEquals(1, captures());
    }

    @Test void outboxFailureRollsBackCaptureAndRecoveryFencesOldLease() {
        worker.run();
        deliver("one", "succeeded");
        var job = tx.execute(ignored -> worker.claim());
        jdbc.sql("INSERT INTO outbox(aggregate_id,version,type,schema_version,payload) VALUES (?,1,'PaymentCaptured',1,'{}')")
                .param(order).update();
        assertThrows(org.springframework.dao.DuplicateKeyException.class,
                () -> worker.finish(job, "PAID", intentId()));
        assertEquals("PENDING", state());
        assertEquals("IN_PROGRESS", inboxState("one"));
        jdbc.sql("DELETE FROM outbox WHERE aggregate_id = ?").param(order).update();
        jdbc.sql("UPDATE provider_operations SET lease_until = now() WHERE lease_token = ?").param(job.leaseToken()).update();
        jdbc.sql("UPDATE webhook_inbox SET lease_until = now() WHERE lease_token = ?").param(job.leaseToken()).update();
        status = "succeeded";
        worker.run();
        worker.finish(job, "CANCELED", intentId());
        assertEquals("PROCESSED", inboxState("one"));
        assertEquals(1, captures());
        assertEquals("PAID", state());
    }

    @Test void unmatchedEventIsQuarantinedWithoutBindingFromMetadata() {
        deliver("unknown", "succeeded");
        jdbc.sql("UPDATE webhook_inbox SET attempts = 6 WHERE object_id = ?").param(intentId()).update();
        worker.reconcileInbox();
        assertEquals("QUARANTINED", inboxState("unknown"));
        assertEquals("CREATING", state());
        assertEquals(0, captures());
    }

    @Test void chargeAuditResumesAcrossReplicas() {
        worker.run();
        status = "succeeded";
        worker.run();
        new StripeChargeAudit(jdbc, stripe, "acct_test").scan();
        assertEquals("ch_first", jdbc.sql("SELECT after_charge FROM stripe_charge_audit").query(String.class).single());
        new StripeChargeAudit(jdbc, stripe, "acct_test").scan();
        assertTrue(jdbc.sql("""
                SELECT after_charge IS NULL AND next_page_at > now() + interval '23 hours' FROM stripe_charge_audit
                """).query(Boolean.class).single());
        assertEquals(1, captures());
    }

    @Test void retryBindAuthorizeAndVerifyCapture() {
        fail = true;
        worker.run();
        assertEquals("CREATING", state());
        fail = false;
        jdbc.sql("UPDATE provider_operations SET next_retry_at = now() WHERE payment_id = ?").param(payment).update();
        worker.run();
        assertEquals(2, creates.size());
        assertEquals(creates.getFirst(), creates.getLast());
        assertTrue(creates.getFirst().startsWith("create:" + payment + ":amount=4900&currency=usd"));
        assertTrue(creates.getFirst().contains("confirm=false"));
        assertEquals("PENDING", state());
        var controller = new StripeCheckoutController(jdbc, stripe, "acct_test");
        assertEquals(404, controller.checkout(() -> UUID.randomUUID().toString(), payment).getStatusCode().value());
        var response = controller.checkout(owner::toString, payment);
        assertEquals(200, response.getStatusCode().value());
        assertEquals("no-store", response.getHeaders().getCacheControl());
        status = "succeeded";
        worker.run();
        assertEquals("PAID", state());
        assertEquals(1, captures());
        assertEquals(404, controller.checkout(owner::toString, payment).getStatusCode().value());
    }

    @Test void staleLeaseCannotBindAndPartialCaptureRequiresReview() {
        var job = worker.claim();
        jdbc.sql("UPDATE provider_operations SET lease_until = now() WHERE payment_id = ?").param(payment).update();
        worker.finish(job, "PENDING", "pi_wrong");
        assertEquals("CREATING", state());
        worker.run();
        status = "succeeded";
        captured = 1;
        deliver("partial", "succeeded");
        worker.run();
        assertEquals("QUARANTINED", inboxState("partial"));
        assertEquals(0, captures());
        assertEquals("REVIEW", state());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"\"disputed\":", "\"refunded\":"})
    void disputedOrRefundedChargeCannotUnlockOrder(String override) {
        worker.run();
        status = "succeeded";
        chargeOverride = override;
        deliver("unsafe", "succeeded");
        worker.run();
        assertEquals("REVIEW", state());
        assertEquals("QUARANTINED", inboxState("unsafe"));
        assertEquals(0, captures());
    }

    @Test void cancellationClosesOrder() {
        worker.run();
        status = "canceled";
        worker.run();
        assertEquals("CANCELED", state());
        assertEquals("CANCELED", jdbc.sql("SELECT status FROM orders WHERE id = ?").param(order).query(String.class).single());
    }

    @Test void stopsBeforeStripeIdempotencyWindowExpires() {
        jdbc.sql("UPDATE provider_operations SET first_attempt_at = now() - interval '23 hours' WHERE payment_id = ?")
                .param(payment).update();
        worker.run();
        assertEquals("REVIEW", state());
        assertTrue(creates.isEmpty());
    }
}
