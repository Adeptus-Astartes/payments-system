package com.squarebeam.payments.provider;

import com.squarebeam.payments.PaymentsApplication;
import com.stripe.net.Webhook;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;

class StripeWebhookTest {
    private static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");
    private static final HttpClient client = HttpClient.newHttpClient();
    private static ConfigurableApplicationContext app;
    private static URI endpoint;
    private static JdbcClient jdbc;
    private static final String EVENT = """
            {"id":"evt_example","object":"event","type":"payment_intent.succeeded","livemode":false,
             "data":{"object":{"id":"pi_example","object":"payment_intent","description":"café"}}}
            """;

    @BeforeAll static void start() {
        postgres.start();
        app = new SpringApplicationBuilder(PaymentsApplication.class).run(
                "--server.address=127.0.0.1", "--server.port=0",
                "--payments.stripe.enabled=true", "--payments.stripe.secret=sk_test_stub",
                "--payments.sandbox.account=acct_test", "--payments.stripe.webhook-secrets=whsec_new,whsec_old",
                "--PAYMENTS_JWT_ISSUER_URI=http://127.0.0.1", "--PAYMENTS_JWT_AUDIENCE=payments",
                "--PAYMENTS_DB_URL=" + postgres.getJdbcUrl(), "--PAYMENTS_DB_USER=" + postgres.getUsername(),
                "--PAYMENTS_DB_PASSWORD=" + postgres.getPassword());
        jdbc = app.getBean(JdbcClient.class);
        int port = ((WebServerApplicationContext) app).getWebServer().getPort();
        endpoint = URI.create("http://127.0.0.1:" + port + "/webhooks/stripe");
    }

    @AfterAll static void stop() {
        if (app != null) app.close();
        client.close();
        postgres.stop();
    }

    int post(String body, String signature) throws Exception {
        var request = HttpRequest.newBuilder(endpoint).header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body));
        if (signature != null) request.header("Stripe-Signature", signature);
        return client.send(request.build(), HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    int signed(String body) throws Exception {
        return post(body, Webhook.Signature.generateSignatureHeader(body, "whsec_new"));
    }

    int count() {
        return jdbc.sql("SELECT count(*) FROM webhook_inbox").query(Integer.class).single();
    }

    @Test void rejectSpoofedOrOutOfScopeEvents() throws Exception {
        var failures = app.getBean(MeterRegistry.class).get("payments_webhook_signature_failures").counter();
        double initial = failures.count();
        int before = count();
        long now = Instant.now().getEpochSecond();
        assertEquals(400, post(EVENT, null));
        assertEquals(400, post(EVENT, "t=" + now + ",v1"));
        assertEquals(400, post(EVENT, Webhook.Signature.generateSignatureHeader(EVENT, "whsec_wrong")));
        assertEquals(400, post(EVENT.trim(), Webhook.Signature.generateSignatureHeader(EVENT, "whsec_new")));
        for (long timestamp : new long[]{now - 600, now + 600}) {
            assertEquals(400, post(EVENT, Webhook.Signature.generateSignatureHeader(EVENT, "whsec_new", timestamp)));
        }
        assertEquals(400, signed(EVENT.replace("false", "true")));
        assertEquals(400, signed(EVENT.replace("false", "false,\"account\":\"acct_other\"")));
        assertEquals(400, signed("{"));
        assertEquals(413, post(" ".repeat(262145), null));
        assertEquals(204, signed(EVENT.replace("payment_intent.succeeded", "customer.created")));
        assertEquals(before, count());
        assertEquals(initial + 6, failures.count());
    }

    @Test void rotatingSecretsAndRedeliveryPersistOnlyOneEvent() throws Exception {
        assertEquals(204, post(EVENT, Webhook.Signature.generateSignatureHeader(EVENT, "whsec_old")));
        assertEquals(204, signed(EVENT));
        assertEquals(1, count());
        assertEquals("pi_example", jdbc.sql("""
                SELECT object_id FROM webhook_inbox WHERE provider='stripe' AND environment='SANDBOX'
                  AND account='acct_test' AND event_id='evt_example'
                """).query(String.class).single());
    }
}
