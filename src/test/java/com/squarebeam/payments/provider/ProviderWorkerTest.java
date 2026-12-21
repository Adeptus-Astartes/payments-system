package com.squarebeam.payments.provider;

import com.squarebeam.payments.payment.PaymentState;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.node.ObjectNode;

import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class ProviderWorkerTest {
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    static JdbcClient jdbc;
    static TransactionTemplate tx;
    final UUID owner = UUID.randomUUID(), payment = UUID.randomUUID(), order = UUID.randomUUID();
    StripeTestServer server;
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

    @BeforeEach void setup(TestInfo info) throws Exception {
        boolean expired = info.getTags().contains("expired");
        jdbc.sql("UPDATE provider_operations SET state = 'REVIEW', lease_token = NULL, lease_until = NULL WHERE state IN ('READY','RETRY','IN_PROGRESS')").update();
        jdbc.sql("""
                INSERT INTO orders(id,user_id,checkout_id,line_items,total_minor,currency,expires_at,status)
                VALUES (?,?,gen_random_uuid(),'[{}]',4900,'USD',now() + ? * interval '1 hour','PENDING')
                """).params(order, owner, expired ? -1 : 1).update();
        jdbc.sql("""
                INSERT INTO payments(id,order_id,amount_minor,currency,provider,account,environment)
                VALUES (?,?,4900,'USD','stripe','acct_test','SANDBOX')
                """).params(payment, order).update();
        tx.executeWithoutResult(t -> new ProviderOperationRepository(jdbc).enqueueCreate(payment));
        server = new StripeTestServer(payment, order);
        stripe = server.client();
        worker = new ProviderWorker(jdbc, tx, stripe, "acct_test");
    }

    @AfterEach void close() {
        if (stripe != null) stripe.close();
        if (server != null) server.close();
    }

    String state() {
        return jdbc.sql("SELECT state FROM payments WHERE id = ?").param(payment).query(String.class).single();
    }

    void deliver(String suffix, String type) {
        jdbc.sql("""
                INSERT INTO webhook_inbox(provider, account, environment, event_id, object_id, event_type)
                VALUES ('stripe','acct_test','SANDBOX',?,?,?)
                """).params("evt_" + suffix + payment, server.intentId, "payment_intent." + type).update();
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
        server.status = "succeeded";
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
                () -> worker.finish(job, "PAID", server.intentId));
        assertEquals("PENDING", state());
        assertEquals("IN_PROGRESS", inboxState("one"));
        jdbc.sql("DELETE FROM outbox WHERE aggregate_id = ?").param(order).update();
        jdbc.sql("UPDATE provider_operations SET lease_until = now() WHERE lease_token = ?").param(job.leaseToken()).update();
        jdbc.sql("UPDATE webhook_inbox SET lease_until = now() WHERE lease_token = ?").param(job.leaseToken()).update();
        server.status = "succeeded";
        worker.run();
        worker.finish(job, "CANCELED", server.intentId);
        assertEquals("PROCESSED", inboxState("one"));
        assertEquals(1, captures());
        assertEquals("PAID", state());
    }

    @Test void unmatchedEventIsQuarantinedWithoutBindingFromMetadata() {
        deliver("unknown", "succeeded");
        jdbc.sql("UPDATE webhook_inbox SET attempts = 6 WHERE object_id = ?").param(server.intentId).update();
        worker.reconcileInbox();
        assertEquals("QUARANTINED", inboxState("unknown"));
        assertEquals("CREATING", state());
        assertEquals(0, captures());
    }

    @Test void unmatchedAuditCaptureIncrementsCounter() {
        var meters = new SimpleMeterRegistry();
        new StripeChargeAudit(jdbc, stripe, "acct_unbound", meters).scan();
        assertEquals(1.0, meters.get("payments_stripe_unmatched_captures").counter().count());
    }

    @Test void chargeAuditResumesAcrossReplicas() {
        var meters = new SimpleMeterRegistry();
        worker.run();
        server.status = "succeeded";
        worker.run();
        new StripeChargeAudit(jdbc, stripe, "acct_test", meters).scan();
        assertEquals(0.0, meters.get("payments_stripe_unmatched_captures").counter().count());
        assertEquals("ch_first", jdbc.sql("SELECT after_charge FROM stripe_charge_audit WHERE account='acct_test'").query(String.class).single());
        new StripeChargeAudit(jdbc, stripe, "acct_test", meters).scan();
        assertTrue(jdbc.sql("""
                SELECT after_charge IS NULL AND next_page_at > now() + interval '23 hours' FROM stripe_charge_audit WHERE account='acct_test'
                """).query(Boolean.class).single());
        assertEquals(1, captures());
    }

    @ParameterizedTest
    @ValueSource(ints = {409, 429})
    void retryBindAuthorizeAndVerifyCapture(int code) {
        server.createCode = code;
        worker.run();
        assertEquals("CREATING", state());
        server.createCode = 200;
        retryNow();
        worker.run();
        assertEquals(2, server.creates.size());
        assertEquals(server.creates.getFirst(), server.creates.getLast());
        assertEquals(ProviderOperation.CREATE.keyFor(payment), server.creates.getFirst().key());
        assertTrue(server.creates.getFirst().parameters().startsWith("amount=4900&currency=usd"));
        assertTrue(server.creates.getFirst().parameters().contains("confirm=false"));
        assertEquals("PENDING", state());
        var controller = new StripeCheckoutController(jdbc, stripe, "acct_test");
        assertEquals(404, controller.checkout(() -> UUID.randomUUID().toString(), payment).getStatusCode().value());
        var response = controller.checkout(owner::toString, payment);
        assertEquals(200, response.getStatusCode().value());
        assertEquals("no-store", response.getHeaders().getCacheControl());
        server.status = "succeeded";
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
        server.status = "succeeded";
        server.change = intent -> charge(intent).put("amount_captured", 1);
        deliver("partial", "succeeded");
        worker.run();
        assertEquals("QUARANTINED", inboxState("partial"));
        assertEquals(0, captures());
        assertEquals("REVIEW", state());
    }

    private static ObjectNode charge(ObjectNode intent) {
        return (ObjectNode) intent.get("latest_charge");
    }

    private void retryNow() {
        assertEquals(1, jdbc.sql("""
                UPDATE provider_operations SET next_retry_at = now()
                WHERE payment_id = ? AND state = 'RETRY' AND lease_token IS NULL AND lease_until IS NULL
                """).param(payment).update());
    }

    private void assertUnbound() {
        assertEquals(PaymentState.CREATING.name(), state());
        assertTrue(jdbc.sql("SELECT provider_payment_id IS NULL FROM payments WHERE id = ?")
                .param(payment).query(Boolean.class).single());
        assertEquals(0, captures());
        var controller = new StripeCheckoutController(jdbc, stripe, "acct_test");
        assertEquals(404, controller.checkout(owner::toString, payment).getStatusCode().value());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void lostCreationResponseRecoversOriginalIntentAcrossWorkers(boolean crashBeforeRetry) {
        server.disconnect = true;
        if (crashBeforeRetry) {
            var job = tx.execute(ignored -> worker.claim());
            assertThrows(PaymentProvider.Retry.class, () -> stripe.create(job.purchase(), job.providerKey()));
            // The first worker disappears without releasing its lease or recording the result.
            assertNull(tx.execute(ignored -> worker.claim()));
            assertEquals(1, jdbc.sql("UPDATE provider_operations SET lease_until = now() WHERE lease_token = ?")
                    .param(job.leaseToken()).update());
        } else {
            worker.run();
            retryNow();
        }
        assertUnbound();
        String key = ProviderOperation.CREATE.keyFor(payment);
        assertEquals(200, server.saved.get(key).code());
        assertTrue(server.saved.get(key).body().contains(server.intentId));
        server.disconnect = false;
        try (var client = server.client()) {
            var replacement = new ProviderWorker(jdbc, tx, client, "acct_test");
            replacement.run();
            assertEquals(PaymentState.PENDING.name(), state());
            assertEquals(server.intentId, jdbc.sql("SELECT provider_payment_id FROM payments WHERE id = ?")
                    .param(payment).query(String.class).single());
            assertEquals(0, captures());
            server.status = "succeeded";
            replacement.run();
            assertEquals(PaymentState.PAID.name(), state());
            assertEquals(1, captures());
        }
        assertEquals(2, server.creates.size());
        assertEquals(server.creates.getFirst(), server.creates.getLast());
        assertEquals(1, server.saved.size());
    }

    @Test void cachedServerFailureCannotBeBypassedWithANewKey() {
        server.createCode = 500;
        worker.run();
        assertUnbound();
        retryNow();
        server.createCode = 200;
        worker.run();
        assertUnbound();
        assertEquals(2, server.creates.size());
        assertEquals(server.creates.getFirst(), server.creates.getLast());
        assertEquals(1, server.saved.size());
        assertEquals(500, server.saved.get(ProviderOperation.CREATE.keyFor(payment)).code());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 429, 503})
    void interruptedVerificationRetriesTheSameDelivery(int responseCode) {
        worker.run();
        server.status = "succeeded";
        deliver("retry", "succeeded");
        server.disconnect = responseCode == 0;
        if (!server.disconnect) server.retrieveCode = responseCode;
        worker.run();
        assertEquals(PaymentState.PENDING.name(), state());
        assertEquals("RETRY", inboxState("retry"));
        assertEquals(0, captures());
        server.retrieveCode = 200;
        server.disconnect = false;
        retryNow();
        worker.run();
        assertEquals(PaymentState.PAID.name(), state());
        assertEquals("PROCESSED", inboxState("retry"));
        assertEquals(1, server.creates.size());
        assertEquals(1, captures());
    }

    @Test void wrongMerchantPreventsCreation() {
        server.account = "acct_other";
        worker.run();
        assertEquals(PaymentState.REVIEW.name(), state());
        assertTrue(server.creates.isEmpty());
        assertEquals(0, captures());
    }

    private static Arguments invalid(String label, Consumer<ObjectNode> change) {
        return Arguments.of(label, change);
    }

    static Stream<Arguments> invalidCaptures() {
        return Stream.of(
                invalid("wrong intent", i -> i.put("id", "pi_other")),
                invalid("wrong order", i -> ((ObjectNode) i.get("metadata")).put("orderId", UUID.randomUUID().toString())),
                invalid("wrong payment", i -> ((ObjectNode) i.get("metadata")).put("paymentId", UUID.randomUUID().toString())),
                invalid("different merchant", i -> i.put("on_behalf_of", "acct_other")),
                invalid("transfer destination", i -> i.putObject("transfer_data").put("destination", "acct_other")),
                invalid("live intent", i -> i.put("livemode", true)),
                invalid("wrong amount", i -> i.put("amount", 4901)),
                invalid("wrong currency", i -> i.put("currency", "eur")),
                invalid("underpayment", i -> i.put("amount_received", 4899)),
                invalid("overpayment", i -> i.put("amount_received", 4901)),
                invalid("fractional minor units", i -> i.put("amount_received", 4900.5)),
                invalid("string amount", i -> charge(i).put("amount_captured", "4900")),
                invalid("fractional refund", i -> charge(i).put("amount_refunded", 0.1)),
                invalid("authorization only", i -> i.put("status", "requires_capture")),
                invalid("missing charge", i -> i.remove("latest_charge")),
                invalid("unexpanded charge", i -> i.put("latest_charge", "ch_test")),
                invalid("charge from another intent", i -> charge(i).put("payment_intent", "pi_other")),
                invalid("live charge", i -> charge(i).put("livemode", true)),
                invalid("wrong charge currency", i -> charge(i).put("currency", "eur")),
                invalid("wrong charge amount", i -> charge(i).put("amount", 4901)),
                invalid("failed charge", i -> charge(i).put("status", "failed")),
                invalid("unpaid", i -> charge(i).put("paid", false)),
                invalid("uncaptured", i -> charge(i).put("captured", false)),
                invalid("invalid capture flag", i -> charge(i).put("captured", "true")),
                invalid("partial refund", i -> charge(i).put("amount_refunded", 1)),
                invalid("refunded", i -> charge(i).put("refunded", true)),
                invalid("disputed", i -> charge(i).put("disputed", true)),
                invalid("unknown dispute status", i -> charge(i).remove("disputed")));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("invalidCaptures")
    void unverifiedSuccessCannotUnlockOrder(String label, Consumer<ObjectNode> change) {
        worker.run();
        server.status = "succeeded";
        server.change = change;
        deliver("unsafe", "succeeded");
        worker.run();
        assertEquals(PaymentState.REVIEW.name(), state());
        assertEquals("REVIEW", jdbc.sql("SELECT status FROM orders WHERE id = ?").param(order).query(String.class).single());
        assertEquals("QUARANTINED", inboxState("unsafe"));
        assertEquals(0, captures());
        assertEquals(0, jdbc.sql("SELECT count(*) FROM payment_transitions WHERE payment_id = ? AND next_state = ?")
                .params(payment, PaymentState.PAID.name()).query(Integer.class).single());
    }

    @Test void cancellationClosesOrder() {
        worker.run();
        server.status = "canceled";
        worker.run();
        assertEquals("CANCELED", state());
        assertEquals("CANCELED", jdbc.sql("SELECT status FROM orders WHERE id = ?").param(order).query(String.class).single());
    }

    private void bindExpiredPurchase() {
        // A CREATE started while payable can finish after the order expired.
        var job = tx.execute(ignored -> worker.claim());
        assertTrue(job.expired());
        var created = stripe.create(job.purchase(), job.providerKey());
        worker.finish(job, PaymentState.PENDING.name(), created.id());
        jdbc.sql("INSERT INTO product_reservations(order_id, product_id) VALUES (?, 'studio-hour')")
                .param(order).update();
    }

    private boolean reserved() {
        return jdbc.sql("SELECT EXISTS (SELECT 1 FROM product_reservations WHERE order_id = ?)")
                .param(order).query(Boolean.class).single();
    }

    @Test @Tag("expired")
    void lostCancellationResponseKeepsStockUntilCancellationIsVerified() {
        bindExpiredPurchase();
        server.loseCancellation = true;
        worker.run();
        assertEquals(PaymentState.PENDING.name(), state());
        assertTrue(reserved());
        assertEquals("canceled", server.status);
        retryNow();
        worker.run();
        assertEquals(PaymentState.CANCELED.name(), state());
        assertFalse(reserved());
        assertEquals(1, server.cancellations.size());
        assertEquals(ProviderOperation.CANCEL.keyFor(payment), server.cancellations.getFirst());
        assertEquals(0, captures());
    }

    @ParameterizedTest
    @Tag("expired")
    @ValueSource(booleans = {false, true})
    void lateCaptureBeforeOrDuringCancellationRequiresReview(boolean duringCancellation) {
        bindExpiredPurchase();
        if (duringCancellation) server.captureDuringCancellation = true;
        else server.status = "succeeded";
        worker.run();
        assertEquals("succeeded", server.status);
        assertEquals(duringCancellation ? 1 : 0, server.cancellations.size());
        assertEquals(PaymentState.REVIEW.name(), state());
        assertTrue(reserved());
        deliver("lateCapture", "succeeded");
        worker.reconcileInbox();
        assertEquals("QUARANTINED", inboxState("lateCapture"));
        assertEquals(0, captures());
    }

    @Test void lostResponseBeyondRetryDeadlineNeverReissuesCreate() {
        server.disconnect = true;
        var purchase = new PaymentProvider.Purchase(payment, order, 4900, "USD", null);
        assertThrows(PaymentProvider.Retry.class,
                () -> stripe.create(purchase, ProviderOperation.CREATE.keyFor(payment)));
        jdbc.sql("""
                UPDATE provider_operations SET first_attempt_at = now() - interval '23 hours',
                    attempts = 1, state = 'IN_PROGRESS', lease_token = gen_random_uuid(), lease_until = now()
                WHERE payment_id = ?
                """).param(payment).update();
        server.disconnect = false;
        worker.run();
        assertEquals(PaymentState.REVIEW.name(), state());
        assertEquals(1, server.creates.size());
        assertEquals(1, server.saved.size());
        assertEquals(0, captures());
    }

    @Test void stopsBeforeStripeIdempotencyWindowExpires() {
        jdbc.sql("UPDATE provider_operations SET first_attempt_at = now() - interval '23 hours' WHERE payment_id = ?")
                .param(payment).update();
        worker.run();
        assertEquals("REVIEW", state());
        assertTrue(server.creates.isEmpty());
    }
}
