package com.squarebeam.payments.security;

import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jose.jwk.JWKSet;
import com.nimbusds.jose.jwk.RSAKey;
import com.nimbusds.jose.jwk.gen.RSAKeyGenerator;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import com.squarebeam.payments.PaymentsApplication;
import com.sun.net.httpserver.HttpServer;
import tools.jackson.databind.json.JsonMapper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;
import java.util.Date;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

class PaymentSecurityTest {
    private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    private static final HttpClient client = HttpClient.newHttpClient();
    private static final UUID owner = UUID.randomUUID();
    private static final UUID order = UUID.randomUUID();
    private static final UUID payment = UUID.randomUUID();
    private static HttpServer issuer;
    private static RSAKey key;
    private static String issuerUrl;
    private static ConfigurableApplicationContext app;
    private static String base;
    private static final List<String> checks = new CopyOnWriteArrayList<>();
    private static volatile String denyRule;
    private static volatile String failure;

    @BeforeEach
    void resetLimiter() {
        checks.clear();
        denyRule = null;
        failure = null;
    }

    @BeforeAll
    static void start() throws Exception {
        key = new RSAKeyGenerator(2048).keyID("test").generate();
        issuer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        issuerUrl = "http://127.0.0.1:" + issuer.getAddress().getPort();
        json("/.well-known/openid-configuration", """
                {"issuer":"%s","jwks_uri":"%s/keys"}
                """.formatted(issuerUrl, issuerUrl));
        json("/keys", new JWKSet(key.toPublicJWK()).toString());
        issuer.createContext("/ratelimiter.v1.RateLimitService/Check", exchange -> {
            try (exchange) {
                String request = new String(exchange.getRequestBody().readAllBytes(), UTF_8);
                checks.add(request);
                String rule = request.contains("\"user_id\"") ? "per-user"
                        : request.contains("\"remote_address\"") ? "per-ip" : "global";
                if (exchange.getRequestHeaders().containsKey("Authorization")) {
                    exchange.sendResponseHeaders(400, -1);
                    return;
                }
                String result = "{\"rule\":\"" + rule + "\",\"allowed\":true}";
                if (rule.equals(denyRule)) {
                    exchange.getResponseHeaders().set("Retry-After", "7");
                    result = "{\"rule\":\"" + rule + "\"}";
                }
                byte[] body = (failure == null ? result : failure).getBytes(UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders("unavailable".equals(failure) ? 503 : 200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
        issuer.start();
        postgres.start();
        app = new SpringApplicationBuilder(PaymentsApplication.class).run(
                "--server.address=127.0.0.1", "--server.port=0",
                "--PAYMENTS_RATE_LIMIT_URL=" + issuerUrl,
                "--PAYMENTS_JWT_ISSUER_URI=" + issuerUrl, "--PAYMENTS_JWT_AUDIENCE=payments",
                "--PAYMENTS_DB_URL=" + postgres.getJdbcUrl(), "--PAYMENTS_DB_USER=" + postgres.getUsername(),
                "--PAYMENTS_DB_PASSWORD=" + postgres.getPassword());
        base = "http://127.0.0.1:" + ((WebServerApplicationContext) app).getWebServer().getPort();
        JdbcClient jdbc = app.getBean(JdbcClient.class);
        jdbc.sql("""
                INSERT INTO orders (id, user_id, checkout_id, line_items, total_minor, currency, expires_at, status)
                VALUES (?, ?, gen_random_uuid(), '[{"quantity":1}]', 1200, 'USD', now() + interval '1 hour', 'PENDING')
                """).params(order, owner).update();
        jdbc.sql("""
                INSERT INTO payments (id, order_id, amount_minor, currency, provider, account, environment)
                VALUES (?, ?, 1200, 'USD', 'stripe', 'test', 'SANDBOX')
                """).params(payment, order).update();
    }

    private static void json(String path, String content) {
        byte[] body = content.getBytes(UTF_8);
        issuer.createContext(path, exchange -> {
            try (exchange) {
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(200, body.length);
                exchange.getResponseBody().write(body);
            }
        });
    }

    @AfterAll
    static void stop() {
        if (app != null) app.close();
        client.close();
        if (issuer != null) issuer.stop(0);
        postgres.stop();
    }

    private JWTClaimsSet.Builder claims() {
        return new JWTClaimsSet.Builder().issuer(issuerUrl).audience("payments").subject(owner.toString())
                .expirationTime(Date.from(Instant.now().plusSeconds(300)));
    }

    private String sign(JWTClaimsSet.Builder claims, RSAKey signingKey) throws Exception {
        var jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).keyID("test").build(), claims.build());
        jwt.sign(new RSASSASigner(signingKey));
        return jwt.serialize();
    }

    private int send(HttpRequest.Builder request, String token) throws Exception {
        if (token != null) request.header("Authorization", "Bearer " + token);
        return client.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    private HttpRequest.Builder status() {
        return HttpRequest.newBuilder(URI.create(base + "/v1/payments/" + payment));
    }

    private HttpRequest.Builder submit() {
        return HttpRequest.newBuilder(URI.create(base + "/v1/payments"))
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", UUID.randomUUID().toString())
                .POST(HttpRequest.BodyPublishers.ofString("{\"orderId\":\"" + order + "\"}"));
    }

    private HttpRequest.Builder post(String path, String json) {
        return HttpRequest.newBuilder(URI.create(base + "/v1/" + path))
                .header("Content-Type", "application/json").POST(HttpRequest.BodyPublishers.ofString(json));
    }

    private HttpRequest.Builder get(String path) {
        return HttpRequest.newBuilder(URI.create(base + "/v1/" + path));
    }

    @Test
    void createsOneServerPricedOrderAndRestrictsReadsToItsBuyer() throws Exception {
        var json = JsonMapper.builder().build();
        var buyer = sign(claims(), key);
        var other = sign(claims().subject(UUID.randomUUID().toString()), key);
        String product = "{\"productId\":\"studio-hour\"}";
        assertEquals(401, send(post("checkouts", product), null));
        assertEquals(401, send(get("orders/" + order), null));
        assertEquals(400, send(post("checkouts", "{\"productId\":\"studio-hour\",\"totalMinor\":1}"), buyer));
        assertEquals(404, send(post("checkouts", "{\"productId\":\"unknown\"}"), buyer));
        var started = client.send(post("checkouts", product).header("Authorization", "Bearer " + buyer).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(201, started.statusCode());
        var quote = json.readTree(started.body());
        String id = quote.get("checkoutId").asString();
        String body = "{\"checkoutId\":\"" + id + "\"}";
        assertEquals(404, send(get("checkouts/" + id), other));
        assertEquals(404, send(post("orders", body), other));
        assertEquals(400, send(post("orders", body.replace("}", ",\"totalMinor\":1}")), buyer));
        assertEquals(400, send(post("orders", body.replace("}", ",\"checkoutId\":\"" + id + "\"}")), buyer));
        var request = post("orders", body).header("Authorization", "Bearer " + buyer).build();
        var first = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        var second = client.sendAsync(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, first.join().statusCode());
        assertEquals(200, second.join().statusCode());
        assertEquals(first.join().body(), second.join().body());
        String orderId = json.readTree(first.join().body()).get("orderId").asString();
        var summary = client.send(get("orders/" + orderId).header("Authorization", "Bearer " + buyer).build(),
                HttpResponse.BodyHandlers.ofString());
        assertEquals(200, summary.statusCode());
        var result = json.readTree(summary.body());
        assertEquals("Studio session, 1 hour", result.get("description").asString());
        assertEquals(4900, result.get("totalMinor").asInt());
        assertEquals("USD", result.get("currency").asString());
        assertEquals("PAYABLE", result.get("status").asString());
        assertEquals(quote.get("expiresAt"), result.get("expiresAt"));
        assertFalse(result.has("userId"));
        assertEquals(404, send(get("orders/" + orderId), other));
        assertEquals(404, send(get("orders/" + UUID.randomUUID()), buyer));
        var jdbc = app.getBean(JdbcClient.class);
        assertEquals(1, jdbc.sql("SELECT count(*) FROM orders WHERE checkout_id = ? AND user_id = ?")
                .params(UUID.fromString(id), owner).query(Integer.class).single());
    }

    @Test
    void rejectsExpiredQuotesAndAppliesLimitsBeforeWriting() throws Exception {
        var jdbc = app.getBean(JdbcClient.class);
        var id = jdbc.sql("""
                INSERT INTO checkout_quotes (user_id, product_id, description, total_minor, currency, expires_at)
                VALUES (?, 'studio-hour', 'Expired', 4900, 'USD', now() - interval '1 minute') RETURNING id
                """).param(owner).query(UUID.class).single();
        String token = sign(claims(), key);
        String body = "{\"checkoutId\":\"" + id + "\"}";
        assertEquals(409, send(post("orders", body), token));
        denyRule = "per-user";
        assertEquals(429, send(post("orders", body), token));
        assertEquals(429, send(post("checkouts", "{\"productId\":\"studio-hour\"}"), token));
        assertEquals(429, send(get("orders/" + order), token));
        assertEquals(0, jdbc.sql("SELECT count(*) FROM orders WHERE checkout_id = ?").param(id).query(Integer.class).single());
    }

    @Test
    void requiresBearerAuthenticationOnBothRoutes() throws Exception {
        assertEquals(401, send(status(), null));
        assertEquals(401, send(submit(), null));
        assertEquals(401, send(status(), "invalid"));
        assertEquals(200, send(HttpRequest.newBuilder(URI.create(base + "/actuator/health")), null));
        assertEquals(List.of(), checks);
    }

    @Test
    void rejectsUntrustedTokens() throws Exception {
        assertEquals(401, send(status(), sign(claims(), new RSAKeyGenerator(2048).generate())));
        assertEquals(401, send(status(), sign(claims().issuer("https://other.invalid"), key)));
        assertEquals(401, send(status(), sign(claims().audience("other"), key)));
        assertEquals(401, send(status(), sign(claims().claim("aud", null), key)));
        assertEquals(401, send(status(), sign(claims().notBeforeTime(Date.from(Instant.now().plusSeconds(180))), key)));
        assertEquals(401, send(status(), sign(claims().expirationTime(new Date(0)), key)));
        assertEquals(401, send(status(), sign(claims().expirationTime(null), key)));
        assertEquals(401, send(status(), sign(claims().subject("1-1-1-1-1"), key)));
        assertEquals(401, send(status(), sign(claims().subject(null), key)));
    }

    @Test
    void usesSignedSubjectForBothOrderAndPaymentOwnership() throws Exception {
        String valid = sign(claims(), key);
        String foreign = sign(claims().subject(UUID.randomUUID().toString()).claim("user_id", owner.toString()), key);
        assertEquals(200, send(status(), valid));
        assertEquals(202, send(submit(), valid));
        assertEquals(404, send(status(), foreign));
        assertEquals(404, send(submit(), foreign));
    }

    @Test
    void sendsOnlyGenericDescriptorsFromTrustedSources() throws Exception {
        var request = submit().header("X-Forwarded-For", "192.0.2.10").header("X-User-Id", "vip");
        assertEquals(202, send(request, sign(claims(), key)));
        assertEquals(List.of(
                "{\"entries\":{\"user_id\":\"" + owner + "\"}}",
                "{\"entries\":{\"remote_address\":\"127.0.0.1\"}}",
                "{\"entries\":{\"tenant\":\"global\"}}"), checks);
    }

    @Test
    void usesOnlySignedClientAddressesBehindThePaymentsProxy() throws Exception {
        var request = status().header("X-Real-IP", "192.0.2.99");
        assertEquals(200, send(request, sign(claims().claim("client_ip", "192.0.2.1"), key)));
        assertEquals("{\"entries\":{\"remote_address\":\"192.0.2.1\"}}", checks.get(1));
        checks.clear();
        assertEquals(401, send(status(), sign(claims().claim("client_ip", "example.invalid"), key)));
        assertEquals(List.of(), checks);
    }

    @Test
    void stopsOnDenialBeforeCreatingAClaim() throws Exception {
        var jdbc = app.getBean(JdbcClient.class);
        String query = "SELECT count(*) FROM api_requests";
        int before = jdbc.sql(query).query(Integer.class).single();
        int expectedCalls = 0;
        for (String rule : List.of("per-user", "per-ip", "global")) {
            checks.clear();
            denyRule = rule;
            var request = submit().header("Authorization", "Bearer " + sign(claims(), key)).build();
            var response = client.send(request, HttpResponse.BodyHandlers.discarding());
            assertEquals(429, response.statusCode());
            assertEquals("7", response.headers().firstValue("Retry-After").orElseThrow());
            assertEquals(++expectedCalls, checks.size());
        }
        assertEquals(before, jdbc.sql(query).query(Integer.class).single());
        assertEquals(429, send(status(), sign(claims(), key)));
    }

    @Test
    void unavailableMalformedOrUnmatchedChecksFailClosed() throws Exception {
        String token = sign(claims(), key);
        for (String result : List.of("unavailable", "invalid", "{\"allowed\":true}",
                "{\"allowed\":true,\"rule\":\"unexpected\"}")) {
            failure = result;
            assertEquals(503, send(submit(), token));
            assertEquals(503, send(status(), token));
        }
    }
}
