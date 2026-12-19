package com.squarebeam.payments.provider;

import com.squarebeam.payments.PaymentsApplication;
import com.squarebeam.payments.order.CheckoutService;
import com.squarebeam.payments.payment.PaymentService;
import com.squarebeam.payments.payment.PaymentState;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.*;

class CheckoutConcurrencyTest {
    private static final int REQUESTS = 100;
    private static final String ACCOUNT = "acct_concurrency";
    private static final UUID BUYER = UUID.randomUUID();
    private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    private static final HttpClient client = HttpClient.newHttpClient();
    private static final JsonMapper json = JsonMapper.builder().build();
    private static final Ledger ledger = new Ledger();
    private static final ConfigurableApplicationContext[] apps = new ConfigurableApplicationContext[2];
    private static final URI[] endpoints = new URI[apps.length];
    private static HttpServer limiter;
    private static JdbcClient jdbc;

    // Both workers share the provider's idempotency namespace, never their connection pools.
    static class Ledger implements PaymentProvider {
        record Entry(Purchase purchase, String intentId) {}
        final ConcurrentHashMap<String, Entry> entries = new ConcurrentHashMap<>();
        final ConcurrentHashMap<UUID, Integer> createCalls = new ConcurrentHashMap<>();
        final Set<UUID> captured = ConcurrentHashMap.newKeySet();

        @Override public Intent create(Purchase purchase, String key) {
            createCalls.merge(purchase.orderId(), 1, Integer::sum);
            var entry = entries.computeIfAbsent(key, ignored ->
                    new Entry(purchase, "pi_" + UUID.randomUUID().toString().replace("-", "")));
            if (!entry.purchase().equals(purchase)) throw new Mismatch();
            return new Intent(entry.intentId(), Status.READY, null);
        }

        @Override public Intent retrieve(Purchase purchase) {
            var entry = entries.get(ProviderOperation.CREATE.keyFor(purchase.paymentId()));
            if (entry == null || !entry.intentId().equals(purchase.externalId())) throw new Mismatch();
            return new Intent(entry.intentId(), captured.contains(purchase.paymentId()) ? Status.CAPTURED : Status.READY, null);
        }

        @Override public Intent cancel(Purchase purchase, String key) { throw new AssertionError("Unexpected cancellation"); }
    }

    // Registered explicitly only in these two application contexts.
    @EnableScheduling
    static class TestBeans {
        @Bean JwtDecoder decoder() {
            return token -> Jwt.withTokenValue(token).header("alg", "test").subject(BUYER.toString()).build();
        }

        @Bean ProviderWorker worker(JdbcClient jdbc, TransactionTemplate tx) {
            return new ProviderWorker(jdbc, tx, ledger, ACCOUNT);
        }
    }

    @BeforeAll static void start() throws Exception {
        postgres.start();
        // Exercise the HTTP filter but allow every request to reach the transactional boundary.
        limiter = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 256);
        limiter.setExecutor(Thread::startVirtualThread);
        limiter.createContext("/ratelimiter.v1.RateLimitService/Check", exchange -> {
            try (exchange) {
                var entries = json.readTree(exchange.getRequestBody()).path("entries");
                String rule = entries.has("user_id") ? "per-user" : entries.has("remote_address") ? "per-ip" : "global";
                byte[] body = ("{\"allowed\":true,\"rule\":\"" + rule + "\"}").getBytes(UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        limiter.start();
        for (int i = 0; i < apps.length; i++) {
            apps[i] = new SpringApplicationBuilder(PaymentsApplication.class, TestBeans.class).run(
                    "--server.address=127.0.0.1", "--server.port=0", "--logging.level.root=WARN",
                    "--payments.delivery.enabled=false", "--payments.stripe.enabled=false",
                    "--payments.sandbox.account=" + ACCOUNT, "--payments.rate-limit.timeout=10s",
                    "--payments.rate-limit.url=http://127.0.0.1:" + limiter.getAddress().getPort(),
                    "--PAYMENTS_JWT_ISSUER_URI=http://127.0.0.1", "--PAYMENTS_JWT_AUDIENCE=payments",
                    "--PAYMENTS_DB_URL=" + postgres.getJdbcUrl(), "--PAYMENTS_DB_USER=" + postgres.getUsername(),
                    "--PAYMENTS_DB_PASSWORD=" + postgres.getPassword());
            int port = ((WebServerApplicationContext) apps[i]).getWebServer().getPort();
            endpoints[i] = URI.create("http://127.0.0.1:" + port + "/v1/payments");
        }
        jdbc = apps[0].getBean(JdbcClient.class);
    }

    @AfterAll static void stop() {
        for (var app : apps) if (app != null) app.close();
        client.close();
        if (limiter != null) limiter.stop(0);
        postgres.stop();
    }

    private UUID order() {
        String product = "limited-" + UUID.randomUUID();
        jdbc.sql("INSERT INTO products(id, description, unit_minor, currency, available_units) VALUES (?, 'Slot', 4900, 'USD', 2)")
                .param(product).update();
        var checkout = apps[0].getBean(CheckoutService.class);
        return checkout.create(BUYER, checkout.start(BUYER, product).checkoutId()).orderId();
    }

    private HttpResponse<String> submit(int replica, UUID order, UUID key) throws Exception {
        var request = HttpRequest.newBuilder(endpoints[replica]).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json").header("Authorization", "Bearer test")
                .header("Idempotency-Key", key.toString())
                .POST(HttpRequest.BodyPublishers.ofString("{\"orderId\":\"" + order + "\"}")).build();
        return client.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private PaymentService.Accepted accepted(HttpResponse<String> response) {
        assertEquals(202, response.statusCode(), response::body);
        var result = json.readValue(response.body(), PaymentService.Accepted.class);
        assertNotNull(result.paymentId());
        assertEquals("/v1/payments/" + result.paymentId(), result.statusUrl());
        return result;
    }

    private PaymentService.Accepted race(UUID order, List<UUID> keys) throws Exception {
        var start = new CyclicBarrier(REQUESTS);
        var replies = new ArrayList<Future<HttpResponse<String>>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < REQUESTS; i++) {
                int replica = i % apps.length;
                UUID key = keys.get(i);
                replies.add(pool.submit(() -> {
                    start.await(10, TimeUnit.SECONDS);
                    return submit(replica, order, key);
                }));
            }
            var expected = accepted(replies.getFirst().get(45, TimeUnit.SECONDS));
            for (var reply : replies) assertEquals(expected, accepted(reply.get(45, TimeUnit.SECONDS)));
            return expected;
        }
    }

    private void awaitState(UUID payment, PaymentState expected) throws InterruptedException {
        var service = apps[1].getBean(PaymentService.class);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        while (service.status(BUYER, payment).status() != expected) {
            if (System.nanoTime() > end) fail("Payment " + payment + " did not reach " + expected);
            Thread.sleep(50);
        }
    }

    private void assertSinglePurchase(UUID order, UUID payment, int claims) {
        assertEquals(1, jdbc.sql("SELECT count(*) FROM payments WHERE order_id = ?").param(order).query(Integer.class).single());
        assertEquals(1, jdbc.sql("""
                SELECT p.available_units FROM product_reservations r JOIN products p ON p.id = r.product_id
                WHERE r.order_id = ?
                """).param(order).query(Integer.class).single());
        assertEquals(1, jdbc.sql("SELECT count(*) FROM provider_operations WHERE payment_id = ? AND operation = ?")
                .params(payment, ProviderOperation.CREATE.name()).query(Integer.class).single());
        assertEquals(claims, jdbc.sql("SELECT count(*) FROM api_requests WHERE payment_id = ? AND http_status = 202")
                .param(payment).query(Integer.class).single());
        assertEquals(1, ledger.createCalls.get(order));
        assertEquals(1, ledger.entries.values().stream().filter(e -> order.equals(e.purchase().orderId())).count());
        var entry = ledger.entries.get(ProviderOperation.CREATE.keyFor(payment));
        assertNotNull(entry);
        assertEquals(new PaymentProvider.Purchase(payment, order, 4900, "USD", null), entry.purchase());
        assertEquals(entry.intentId(), jdbc.sql("SELECT provider_payment_id FROM payments WHERE id = ?")
                .param(payment).query(String.class).single());
    }

    private List<UUID> distinctKeys() {
        return Stream.generate(UUID::randomUUID).limit(REQUESTS).toList();
    }

    @Test void sameKeyThenDistinctKeysReplayAcrossReplicasEvenAfterCapture() throws Exception {
        UUID order = order();
        UUID key = UUID.randomUUID();
        var first = race(order, Collections.nCopies(REQUESTS, key));
        awaitState(first.paymentId(), PaymentState.PENDING);
        assertSinglePurchase(order, first.paymentId(), 1);
        var keys = distinctKeys();
        assertEquals(first, race(order, keys));
        assertSinglePurchase(order, first.paymentId(), REQUESTS + 1);

        ledger.captured.add(first.paymentId());
        awaitState(first.paymentId(), PaymentState.PAID);
        assertEquals(first, accepted(submit(1, order, key)));
        assertEquals(first, accepted(submit(0, order, keys.getLast())));
        assertEquals(409, submit(1, order, UUID.randomUUID()).statusCode());
        assertSinglePurchase(order, first.paymentId(), REQUESTS + 1);
        assertEquals(1, jdbc.sql("SELECT count(*) FROM outbox WHERE aggregate_id = ? AND type = 'PaymentCaptured'")
                .param(order).query(Integer.class).single());
    }

    @Test void oneKeyCannotPayTwoDifferentOrdersOnCompetingReplicas() throws Exception {
        UUID left = order();
        UUID right = order();
        UUID key = UUID.randomUUID();
        var start = new CyclicBarrier(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var a = pool.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                return submit(0, left, key);
            });
            var b = pool.submit(() -> {
                start.await(10, TimeUnit.SECONDS);
                return submit(1, right, key);
            });
            var first = a.get(45, TimeUnit.SECONDS);
            var second = b.get(45, TimeUnit.SECONDS);
            boolean leftWon = first.statusCode() == 202;
            var winner = accepted(leftWon ? first : second);
            var rejected = leftWon ? second : first;
            assertEquals(409, rejected.statusCode());
            assertEquals("IDEMPOTENCY_KEY_REUSED", json.readTree(rejected.body()).path("code").asString());
            awaitState(winner.paymentId(), PaymentState.PENDING);
            assertSinglePurchase(leftWon ? left : right, winner.paymentId(), 1);
            UUID loser = leftWon ? right : left;
            assertEquals(0, jdbc.sql("SELECT count(*) FROM payments WHERE order_id = ?")
                    .param(loser).query(Integer.class).single());
            assertEquals(0, jdbc.sql("SELECT count(*) FROM product_reservations WHERE order_id = ?")
                    .param(loser).query(Integer.class).single());
            assertFalse(ledger.createCalls.containsKey(loser));
        }
    }

    @Test void distinctKeysCompeteToCreateTheFirstPayment() throws Exception {
        UUID order = order();
        var result = race(order, distinctKeys());
        awaitState(result.paymentId(), PaymentState.PENDING);
        assertSinglePurchase(order, result.paymentId(), REQUESTS);
    }
}
